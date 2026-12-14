package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/worker"
)

type heldClaim struct {
	TaskID     string    `json:"task_id"`
	AttemptID  string    `json:"activity_attempt_id"`
	ActivityID string    `json:"activity_execution_id"`
	Owner      string    `json:"lease_owner"`
	RunID      string    `json:"workflow_run_id"`
	Expires    time.Time `json:"lease_expires_at"`
	Number     int       `json:"attempt_number"`
	// AdmissionRequired marks a provisional delivery.
	AdmissionRequired bool `json:"admission_required"`
}

type workerEvent struct {
	Kind      string    `json:"kind"`
	Claim     heldClaim `json:"claim,omitempty"`
	Callbacks int64     `json:"callbacks,omitempty"`
	Recorded  bool      `json:"recorded,omitempty"`
	// Release is the Server's acknowledgement of a provisional release.
	Release *provisionalRelease `json:"release,omitempty"`
}

type pollHolder struct {
	emit    func(workerEvent) error
	release <-chan error
	held    atomic.Bool
}

func (holder *pollHolder) RoundTrip(req *http.Request) (*http.Response, error) {
	path := req.URL.Path
	response, err := http.DefaultTransport.RoundTrip(req)
	if err != nil || response.StatusCode != http.StatusOK {
		return response, err
	}
	if req.Method == http.MethodPost && strings.HasPrefix(path, "/api/worker/registrations/") && strings.HasSuffix(path, "/deregister") {
		if err := holder.emit(workerEvent{Kind: "deregistered"}); err != nil {
			response.Body.Close()
			return nil, err
		}
	}
	if req.Method == http.MethodPost && strings.HasPrefix(path, "/api/worker/activity-tasks/") && strings.HasSuffix(path, "/release") {
		body, err := io.ReadAll(io.LimitReader(response.Body, 1<<20))
		closeErr := response.Body.Close()
		if err != nil || closeErr != nil {
			return nil, errors.Join(err, closeErr)
		}
		response.Body = io.NopCloser(bytes.NewReader(body))
		var receipt struct {
			AttemptID string `json:"activity_attempt_id"`
			Owner     string `json:"lease_owner"`
			Outcome   string `json:"outcome"`
		}
		if err := json.Unmarshal(body, &receipt); err != nil {
			return nil, err
		}
		release := provisionalRelease{AttemptID: receipt.AttemptID, Owner: receipt.Owner, Outcome: receipt.Outcome}
		if err := holder.emit(workerEvent{Kind: "release_acknowledged", Release: &release}); err != nil {
			return nil, err
		}
		return response, nil
	}
	activityPoll := path == "/api/worker/activity-tasks/poll"
	failureReport := holder.release == nil && strings.HasPrefix(path, "/api/worker/activity-tasks/") && strings.HasSuffix(path, "/fail")
	if !activityPoll && !failureReport {
		return response, nil
	}
	body, err := io.ReadAll(io.LimitReader(response.Body, (1<<20)+1))
	closeErr := response.Body.Close()
	if err != nil || closeErr != nil || len(body) > 1<<20 {
		return nil, errors.Join(err, closeErr, errors.New("invalid activity poll body"))
	}
	response.Body = io.NopCloser(bytes.NewReader(body))
	if failureReport {
		var report struct {
			AttemptID string `json:"activity_attempt_id"`
			Recorded  bool   `json:"recorded"`
		}
		if err := json.Unmarshal(body, &report); err != nil {
			return nil, err
		}
		if err := holder.emit(workerEvent{Kind: "retry_reported", Claim: heldClaim{AttemptID: report.AttemptID}, Recorded: report.Recorded}); err != nil {
			return nil, err
		}
		return response, nil
	}
	var poll struct {
		Task *heldClaim `json:"task"`
	}
	if err := json.Unmarshal(body, &poll); err != nil {
		return nil, err
	}
	if poll.Task == nil {
		return response, nil
	}
	if !holder.held.CompareAndSwap(false, true) {
		return nil, errors.New("original worker received more than one activity")
	}
	if err := holder.emit(workerEvent{Kind: "claim", Claim: *poll.Task}); err != nil {
		return nil, err
	}
	if holder.release == nil {
		return response, nil
	}
	if err := <-holder.release; err != nil {
		return nil, err
	}
	if err := holder.emit(workerEvent{Kind: "reply_released"}); err != nil {
		return nil, err
	}
	return response, nil
}

func runOriginal(endpoint, token, queue, mode string) error {
	releaseWorker := mode == "release-worker"
	staleWorker := mode == "stale-worker"
	signalCtx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var lock sync.Mutex
	output := json.NewEncoder(os.Stdout)
	emit := func(event workerEvent) error {
		lock.Lock()
		defer lock.Unlock()
		return output.Encode(event)
	}
	go func() {
		<-signalCtx.Done()
		_ = emit(workerEvent{Kind: "drain_started"})
		cancel()
	}()
	var release chan error
	if !releaseWorker && !staleWorker {
		release = make(chan error, 1)
		go func() {
			var input [1]byte
			_, err := io.ReadFull(os.Stdin, input[:])
			release <- err
		}()
	}
	var activities worker.Registry
	var calls atomic.Int64
	if err := worker.RegisterActivity(&activities, activityRef, func(activityCtx context.Context, _ dw.Unit) (string, error) {
		calls.Add(1)
		if err := emit(workerEvent{Kind: "callback_started"}); err != nil {
			return "", err
		}
		if releaseWorker {
			<-activityCtx.Done()
			return "", activityCtx.Err()
		}
		if staleWorker {
			return "original stale result", nil
		}
		return "original callback should not run", nil
	}); err != nil {
		return err
	}
	runner := worker.New(&activities, pollImmediately(workerConfig{
		Endpoint: endpoint, Token: token, WorkerID: queue + "-original", TaskQueue: queue,
		HTTPClient:      &http.Client{Transport: &pollHolder{emit: emit, release: release}},
		ShutdownTimeout: 100 * time.Millisecond,
	}))
	if err := runner.Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
		return err
	}
	if err := runner.Stop(context.Background()); err != nil {
		return err
	}
	return emit(workerEvent{Kind: "worker_stopped", Callbacks: calls.Load()})
}

func observeShutdown(ctx context.Context, queue, mode string, elapsed func() int64) (heldClaim, map[string]int64, error) {
	timeline := make(map[string]int64)
	var claim heldClaim
	path, err := os.Executable()
	if err != nil {
		return claim, timeline, err
	}
	workerMode := "worker"
	if mode == releaseCase {
		workerMode = "release-worker"
	}
	command := exec.CommandContext(ctx, path, workerMode, queue)
	command.Stderr = os.Stderr
	input, err := command.StdinPipe()
	if err != nil {
		return claim, timeline, err
	}
	defer input.Close()
	output, err := command.StdoutPipe()
	if err != nil {
		return claim, timeline, err
	}
	defer output.Close()
	if err := command.Start(); err != nil {
		return claim, timeline, err
	}
	defer func() {
		if command.ProcessState == nil {
			_ = command.Process.Kill()
			_ = command.Wait()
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
		timeline[expected] = elapsed()
		return observed, nil
	}
	selected, err := read("claim")
	if err != nil {
		return claim, timeline, err
	}
	claim = selected.Claim
	if mode == expiryCase {
		if err := command.Process.Kill(); err != nil {
			return claim, timeline, err
		}
		var next workerEvent
		if err := decoder.Decode(&next); !errors.Is(err, io.EOF) {
			return claim, timeline, fmt.Errorf("unexpected worker observation after exit: %s (%v)", next.Kind, err)
		}
		_ = command.Wait()
		status, ok := command.ProcessState.Sys().(syscall.WaitStatus)
		if !ok || !status.Signaled() || status.Signal() != syscall.SIGKILL {
			return claim, timeline, errors.New("original worker stopped without the selected fixture signal")
		}
		timeline["process_stopped"] = elapsed()
		return claim, timeline, nil
	}
	if mode == releaseCase {
		if _, err := read("callback_started"); err != nil {
			return claim, timeline, err
		}
	}
	timeline["sigterm"] = elapsed()
	if err := command.Process.Signal(syscall.SIGTERM); err != nil {
		return claim, timeline, err
	}
	if _, err := read("drain_started"); err != nil {
		return claim, timeline, err
	}
	var expectedCallbacks int64
	if mode == releaseCase {
		accepted, err := read("retry_reported")
		if err != nil {
			return claim, timeline, err
		}
		if !accepted.Recorded || accepted.Claim.AttemptID != claim.AttemptID {
			return claim, timeline, errors.New("the server did not record the original worker's release")
		}
		expectedCallbacks = 1
	} else {
		if _, err := input.Write([]byte{1}); err != nil {
			return claim, timeline, err
		}
		if _, err := read("reply_released"); err != nil {
			return claim, timeline, err
		}
	}
	if _, err := read("deregistered"); err != nil {
		return claim, timeline, err
	}
	stopped, err := read("worker_stopped")
	if err != nil {
		return claim, timeline, err
	}
	if stopped.Callbacks != expectedCallbacks {
		return claim, timeline, errors.New("the original worker ran an unexpected number of callbacks")
	}
	delete(timeline, "worker_stopped")
	delete(timeline, "drain_started")
	return claim, timeline, command.Wait()
}
