package worker_test

import (
	"context"
	"crypto/rand"
	"errors"
	"io"
	"log"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/client"
	"go.durable-workflow.com/sdk/worker"
	"go.durable-workflow.com/sdk/workflow"
)

// TestPublishedServerSignalsACleanupWithoutItsWorker loses the worker during
// the cleanup's local activity. A signal arrives before another worker goes on,
// and the cleanup waits for it after the activity.
func TestPublishedServerSignalsACleanupWithoutItsWorker(t *testing.T) {
	endpoint, token := os.Getenv("DW_TEST_SERVER_URL"), os.Getenv("DW_TEST_SERVER_TOKEN")
	if endpoint == "" {
		t.Skip("set DW_TEST_SERVER_URL and DW_TEST_SERVER_TOKEN to run against a published Server image")
	}
	target, err := url.Parse(endpoint)
	if err != nil {
		t.Fatal(err)
	}
	type input struct {
		Text string `json:"text"`
	}
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	queue := "lost-" + strings.ToLower(rand.Text())
	flow, release, echo := dw.Workflow[input, string](queue), dw.Signal[input]("release"), dw.Activity[input, string]("echo")
	var attempts atomic.Int32
	started, lost := make(chan struct{}), make(chan struct{})
	var registry worker.Registry
	if err := errors.Join(
		worker.RegisterWorkflow(&registry, flow, func(ctx workflow.Context, _ input) (string, error) {
			cancelled := workflow.Sleep(ctx, time.Hour)
			if _, err := workflow.CallLocalActivity(ctx, echo, input{Text: "tidy"}); err != nil {
				return "", err
			}
			if got, err := workflow.AwaitSignal(ctx, release); err != nil || got.Text != "released" {
				return "", errors.Join(err, errors.New("the signal said "+got.Text))
			}
			if err := workflow.Sleep(ctx, time.Second); err != nil {
				return "", err
			}
			return "", cancelled
		}),
		worker.RegisterSignal(&registry, flow, release, func(workflow.Context, input) error { return nil }),
		worker.RegisterActivity(&registry, echo, func(_ context.Context, in input) (string, error) {
			if attempts.Add(1) == 1 {
				close(started)
				<-lost
			}
			return in.Text, nil
		}),
	); err != nil {
		t.Fatal(err)
	}
	proxy := httputil.NewSingleHostReverseProxy(target)
	proxy.ErrorLog = log.New(io.Discard, "", 0)
	var cut atomic.Bool
	wire := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		if cut.Load() {
			http.Error(w, "the worker is gone", http.StatusBadGateway)
			return
		}
		proxy.ServeHTTP(w, request)
	}))
	defer wire.Close()
	var logged lockedBuffer
	start := func(address string) func() {
		running := worker.New(&registry, worker.Config{Endpoint: address, Token: token, TaskQueue: queue, WorkerID: queue + "-" + rand.Text(),
			Logger: slog.New(slog.NewTextHandler(&logged, nil))})
		workerCtx, stop := context.WithCancel(context.Background())
		go func() { _ = running.Run(workerCtx) }()
		return stop
	}
	sdk, err := client.New(client.Config{Endpoint: endpoint, Token: token})
	if err != nil {
		t.Fatal(err)
	}
	run, err := client.Start(ctx, sdk, flow, client.StartOptions{WorkflowID: queue, TaskQueue: queue}, input{})
	if err != nil {
		t.Fatal(err)
	}
	stop := start(wire.URL)
	defer stop()
	for waiting := false; !waiting; time.Sleep(50 * time.Millisecond) {
		for event, failed := range run.HistoryEvents(ctx, client.HistoryOptions{}) {
			if failed != nil {
				t.Fatal(failed)
			}
			waiting = waiting || event.EventType == "TimerScheduled"
		}
	}
	if _, err := run.Cancel(ctx, client.CancelOptions{}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatalf("the cleanup's activity never started\n%s", logged.String())
	}
	cut.Store(true)
	close(lost)
	stop()
	if err := client.Signal(ctx, run, release, input{Text: "released"}); err != nil {
		t.Fatal(err)
	}
	defer start(endpoint)()
	_, err = run.Result(ctx)
	var closed *client.Error
	if !errors.As(err, &closed) || closed.Code != "cancelled" {
		t.Fatalf("the run ended with %v\n%s", err, logged.String())
	}
	var kinds []string
	for event, failed := range run.HistoryEvents(ctx, client.HistoryOptions{}) {
		if failed != nil {
			t.Fatal(failed)
		}
		kinds = append(kinds, event.EventType)
	}
	t.Log(strings.Join(kinds, " "))
	if !strings.Contains(strings.Join(kinds, " "), "TimerFired") || attempts.Load() != 2 {
		t.Fatalf("the activity ran %d times\n%s", attempts.Load(), logged.String())
	}
	history, err := run.ExportPortableHistory(ctx, client.PortableHistoryOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if err := worker.ReplayExport(ctx, &registry, history); err != nil {
		t.Fatalf("the replay failed: %v", err)
	}
}
