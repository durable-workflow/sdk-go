package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"strings"
	"sync/atomic"
	"time"
)

// staleProxy relays the original worker's traffic to the fixture server and
// holds its first activity report. The driver then stops the worker, waits
// for the Server to retry the attempt, and releases the held report as the
// late, stale report the Server must refuse.
type staleProxy struct {
	target   *url.URL
	selected chan string
	release  chan struct{}
	result   chan staleResult
	held     atomic.Bool
}

type staleResult struct {
	AttemptID string
	Status    int
	Recorded  *bool
	Reason    string
	Err       error
}

func newStaleProxy(endpoint string) (*staleProxy, string, func(), error) {
	target, err := url.Parse(endpoint)
	if err != nil {
		return nil, "", nil, err
	}
	proxy := &staleProxy{
		target: target, selected: make(chan string, 1),
		release: make(chan struct{}), result: make(chan staleResult, 1),
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, "", nil, err
	}
	server := &http.Server{Handler: proxy, ReadHeaderTimeout: 5 * time.Second}
	go func() { _ = server.Serve(listener) }()
	closeProxy := func() {
		shutdown, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = server.Shutdown(shutdown)
	}
	return proxy, "http://" + listener.Addr().String(), closeProxy, nil
}

func (proxy *staleProxy) ServeHTTP(writer http.ResponseWriter, request *http.Request) {
	body, err := io.ReadAll(io.LimitReader(request.Body, 1<<20))
	if err != nil {
		http.Error(writer, "invalid request body", http.StatusBadRequest)
		return
	}
	path := request.URL.Path
	report := request.Method == http.MethodPost && strings.HasPrefix(path, "/api/worker/activity-tasks/") &&
		(strings.HasSuffix(path, "/complete") || strings.HasSuffix(path, "/fail"))
	if report && proxy.held.CompareAndSwap(false, true) {
		var selected struct {
			AttemptID string `json:"activity_attempt_id"`
		}
		_ = json.Unmarshal(body, &selected)
		proxy.selected <- selected.AttemptID
		select {
		case <-proxy.release:
		case <-time.After(30 * time.Second):
			proxy.result <- staleResult{AttemptID: selected.AttemptID, Err: errors.New("held report was never released")}
			return
		}
		// The original worker is gone. Deliver its report on its behalf, as
		// a network path that delayed it would.
		status, reply, err := proxy.forward(context.Background(), request, body)
		result := staleResult{AttemptID: selected.AttemptID, Status: status, Err: err}
		if err == nil {
			var decoded struct {
				Recorded *bool  `json:"recorded"`
				Reason   string `json:"reason"`
			}
			if json.Unmarshal(reply, &decoded) == nil {
				result.Recorded, result.Reason = decoded.Recorded, decoded.Reason
			}
		}
		proxy.result <- result
		return
	}
	status, reply, err := proxy.forward(request.Context(), request, body)
	if err != nil {
		http.Error(writer, "fixture relay failed", http.StatusBadGateway)
		return
	}
	writer.Header().Set("Content-Type", "application/json")
	writer.WriteHeader(status)
	_, _ = writer.Write(reply)
}

func (proxy *staleProxy) forward(ctx context.Context, request *http.Request, body []byte) (int, []byte, error) {
	ctx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	target := *proxy.target
	target.Path = request.URL.Path
	target.RawQuery = request.URL.RawQuery
	outbound, err := http.NewRequestWithContext(ctx, request.Method, target.String(), bytes.NewReader(body))
	if err != nil {
		return 0, nil, err
	}
	for name, values := range request.Header {
		switch strings.ToLower(name) {
		case "host", "connection", "content-length", "accept-encoding":
			continue
		}
		outbound.Header[name] = values
	}
	response, err := http.DefaultTransport.RoundTrip(outbound)
	if err != nil {
		return 0, nil, err
	}
	defer response.Body.Close()
	reply, err := io.ReadAll(io.LimitReader(response.Body, 1<<20))
	return response.StatusCode, reply, err
}

// observeStale runs the original worker through the holding proxy. Its
// callback returns at once, the proxy holds the selected completion, and the
// worker process is killed so it can neither renew nor deregister.
func observeStale(ctx context.Context, queue, proxyURL string) (claim heldClaim, stop func() error, err error) {
	path, err := os.Executable()
	if err != nil {
		return claim, nil, err
	}
	command := exec.CommandContext(ctx, path, "stale-worker", queue)
	command.Env = append(os.Environ(), "DW_ENDPOINT="+proxyURL)
	command.Stderr = os.Stderr
	output, err := command.StdoutPipe()
	if err != nil {
		return claim, nil, err
	}
	if err := command.Start(); err != nil {
		return claim, nil, err
	}
	stop = func() error {
		if command.ProcessState != nil {
			return nil
		}
		if err := command.Process.Kill(); err != nil {
			return err
		}
		_ = command.Wait()
		return nil
	}
	defer func() {
		if err != nil {
			_ = stop()
		}
	}()
	decoder := json.NewDecoder(output)
	read := func(expected string) (workerEvent, error) {
		var observed workerEvent
		if err := decoder.Decode(&observed); err != nil {
			return observed, fmt.Errorf("observe %s: %w", expected, err)
		}
		if observed.Kind != expected {
			return observed, fmt.Errorf("expected %s, observed %s", expected, observed.Kind)
		}
		return observed, nil
	}
	selected, err := read("claim")
	if err != nil {
		return claim, nil, err
	}
	claim = selected.Claim
	if _, err = read("callback_started"); err != nil {
		return claim, nil, err
	}
	return claim, stop, nil
}

func (proxy *staleProxy) awaitSelected(ctx context.Context, claim heldClaim) error {
	select {
	case attemptID := <-proxy.selected:
		if attemptID != claim.AttemptID {
			return errors.New("the held report names another attempt")
		}
		return nil
	case <-ctx.Done():
		return fmt.Errorf("wait for the original report: %w", ctx.Err())
	}
}

func (proxy *staleProxy) deliverStale(ctx context.Context) (staleResult, error) {
	close(proxy.release)
	select {
	case result := <-proxy.result:
		if result.Err != nil {
			return result, result.Err
		}
		return result, nil
	case <-ctx.Done():
		return staleResult{}, fmt.Errorf("wait for the stale report reply: %w", ctx.Err())
	}
}
