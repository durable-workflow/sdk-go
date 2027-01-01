package worker_test

import (
	"context"
	"crypto/rand"
	"errors"
	"log/slog"
	"os"
	"strings"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/client"
	"go.durable-workflow.com/sdk/worker"
	"go.durable-workflow.com/sdk/workflow"
)

// TestPublishedServerCancelsBeforeATrueCondition cancels a run just before a
// task that finds a condition true, once with a worker that keeps the run and
// once with one that replays it.
func TestPublishedServerCancelsBeforeATrueCondition(t *testing.T) {
	endpoint, token := os.Getenv("DW_TEST_SERVER_URL"), os.Getenv("DW_TEST_SERVER_TOKEN")
	if endpoint == "" {
		t.Skip("set DW_TEST_SERVER_URL and DW_TEST_SERVER_TOKEN to run against a published Server image")
	}
	type input struct {
		Text string `json:"text"`
	}
	sdk, err := client.New(client.Config{Endpoint: endpoint, Token: token})
	if err != nil {
		t.Fatal(err)
	}
	proceed, echo := dw.Signal[input]("proceed"), dw.Activity[input, string]("echo")
	already := func(key string) func(workflow.Context) (bool, error) {
		return func(ctx workflow.Context) (bool, error) {
			return true, workflow.AwaitCondition(ctx, workflow.ConditionOptions{Key: key, Revision: "v1"}, func() bool { return true })
		}
	}
	call := func(ctx workflow.Context, text string) error {
		_, err := workflow.CallActivity(ctx, echo, input{Text: text})
		return err
	}
	// What the workflow does after the signal, or in place of it.
	shapes := map[string]func(workflow.Context) error{
		"group with a true condition": func(ctx workflow.Context) error {
			if _, err := workflow.AwaitSignal(ctx, proceed); err != nil {
				return err
			}
			_, err := workflow.Parallel(ctx, already("first"), func(ctx workflow.Context) (bool, error) { return true, workflow.Sleep(ctx, time.Hour) })
			return err
		},
		"group of true conditions": func(ctx workflow.Context) error {
			if _, err := workflow.AwaitSignal(ctx, proceed); err != nil {
				return err
			}
			_, err := workflow.Parallel(ctx, already("first"), already("second"))
			return err
		},
		"a scope that the workflow cancels itself": func(ctx workflow.Context) error {
			var scoped *workflow.CancellationError
			stopped := workflow.WithCancellationScope(ctx, workflow.CancellationScopeOptions{}, func(ctx workflow.Context, _ *workflow.CancellationScope) error {
				return workflow.Sleep(ctx, time.Hour)
			})
			if !errors.As(stopped, &scoped) || !scoped.RunCancelled {
				return stopped
			}
			err := workflow.WithCancellationScope(ctx, workflow.CancellationScopeOptions{}, func(ctx workflow.Context, scope *workflow.CancellationScope) error {
				if _, err := already("inside")(ctx); err != nil {
					return err
				}
				if err := scope.Cancel(ctx, workflow.ScopeCancelOptions{Reason: "enough"}); err != nil {
					return err
				}
				return workflow.Sleep(ctx, time.Minute)
			})
			if errors.As(err, &scoped) && scoped.ScopeID != "" {
				err = nil
			}
			if failed := errors.Join(err, call(ctx, "after")); failed != nil {
				return failed
			}
			return stopped
		},
	}
	for name, shape := range shapes {
		for _, sticky := range []bool{false, true} {
			t.Run(name+map[bool]string{false: ", replayed", true: ", kept"}[sticky], func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 40*time.Second)
				defer cancel()
				queue := "shapes-" + strings.ToLower(rand.Text())
				flow := dw.Workflow[input, string](queue)
				var registry worker.Registry
				if err := errors.Join(
					worker.RegisterWorkflow(&registry, flow, func(ctx workflow.Context, _ input) (string, error) {
						if err := call(ctx, "begin"); err != nil {
							return "", err
						}
						err := shape(ctx)
						var cancelled *workflow.CancellationError
						if !errors.As(err, &cancelled) {
							return "", err
						}
						_, second := workflow.Parallel(ctx, already("left"), already("right"))
						_, first := already("cleanup")(ctx)
						if failed := errors.Join(second, first, workflow.Sleep(ctx, time.Second), call(ctx, "cleanup")); failed != nil {
							return "", failed
						}
						return "", err
					}),
					worker.RegisterSignal(&registry, flow, proceed, func(workflow.Context, input) error { return nil }),
					worker.RegisterActivity(&registry, echo, func(_ context.Context, in input) (string, error) { return in.Text, nil }),
				); err != nil {
					t.Fatal(err)
				}
				run, err := client.Start(ctx, sdk, flow, client.StartOptions{WorkflowID: queue, TaskQueue: queue}, input{})
				if err != nil {
					t.Fatal(err)
				}
				var logged lockedBuffer
				start := func() func() {
					running := worker.New(&registry, worker.Config{Endpoint: endpoint, Token: token, TaskQueue: queue, WorkerID: queue + "-" + rand.Text(),
						StickyExecution: sticky, Logger: slog.New(slog.NewTextHandler(&logged, nil))})
					workerCtx, stop := context.WithCancel(context.Background())
					stopped := make(chan struct{})
					go func() { defer close(stopped); _ = running.Run(workerCtx) }()
					return func() { stop(); <-stopped }
				}
				stop := start()
				opened := ""
				for ; opened == ""; time.Sleep(50 * time.Millisecond) {
					for event, failed := range run.HistoryEvents(ctx, client.HistoryOptions{}) {
						if failed != nil {
							t.Fatalf("%v\n%s", failed, logged.String())
						}
						if event.EventType == "SignalWaitOpened" || event.EventType == "TimerScheduled" {
							opened = event.EventType
						}
					}
				}
				if opened == "SignalWaitOpened" {
					// The signal and the cancellation arrive with the same task.
					stop()
					if err := client.Signal(ctx, run, proceed, input{}); err != nil {
						t.Fatal(err)
					}
				}
				if _, err := run.Cancel(ctx, client.CancelOptions{}); err != nil {
					t.Fatal(err)
				}
				if opened == "SignalWaitOpened" {
					stop = start()
				}
				defer func() { stop() }()
				_, err = run.Result(ctx)
				var closed *client.Error
				if !errors.As(err, &closed) || closed.Code != "cancelled" {
					t.Fatalf("the run ended with %v\n%s", err, logged.String())
				}
				cleaned := 0
				for event, failed := range run.HistoryEvents(ctx, client.HistoryOptions{}) {
					if failed != nil {
						t.Fatal(failed)
					}
					if event.EventType == "TimerFired" {
						cleaned++
					}
				}
				if cleaned != 1 || strings.Contains(logged.String(), "task failed") {
					t.Fatalf("the cleanup's timer fired %d times\n%s", cleaned, logged.String())
				}
				history, err := run.ExportPortableHistory(ctx, client.PortableHistoryOptions{})
				if err != nil {
					t.Fatal(err)
				}
				if err := worker.ReplayExport(ctx, &registry, history); err != nil {
					t.Fatalf("the replay failed: %v", err)
				}
			})
		}
	}
}
