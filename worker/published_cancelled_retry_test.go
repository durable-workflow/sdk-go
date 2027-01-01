package worker_test

import (
	"context"
	"crypto/rand"
	"errors"
	"log/slog"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/client"
	"go.durable-workflow.com/sdk/worker"
	"go.durable-workflow.com/sdk/workflow"
)

// TestPublishedServerCancelsAnActivityThatNobodyRuns cancels a run or a scope
// while its activity waits for its next try, or for a first worker. No worker
// can then confirm that the activity stopped.
func TestPublishedServerCancelsAnActivityThatNobodyRuns(t *testing.T) {
	endpoint, token := os.Getenv("DW_TEST_SERVER_URL"), os.Getenv("DW_TEST_SERVER_TOKEN")
	if endpoint == "" {
		t.Skip("set DW_TEST_SERVER_URL and DW_TEST_SERVER_TOKEN to run against a published Server image")
	}
	type input struct {
		Text string `json:"text"`
	}
	type state struct{ scope *workflow.CancellationScope }
	type stateKey struct{}
	sdk, err := client.New(client.Config{Endpoint: endpoint, Token: token})
	if err != nil {
		t.Fatal(err)
	}
	fails, cleanup := dw.Activity[input, string]("fails"), dw.Activity[input, string]("cleanup")
	stop := dw.Update[input, string]("stop")
	for _, cancelled := range []string{"run", "scope"} {
		for _, waits := range []string{"for its next try", "for a worker", "for a worker again"} {
			for _, policy := range []workflow.ActivityCancellationPolicy{workflow.ActivityCancellationWaitForStop, workflow.ActivityCancellationTryCancel} {
				t.Run(strings.Join([]string{cancelled, waits, string(policy)}, ", "), func(t *testing.T) {
					t.Parallel()
					ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
					defer cancel()
					queue := "nobody-runs-" + rand.Text()
					flow := dw.Workflow[input, string](queue)
					options := workflow.ActivityOptions{
						CancellationPolicy: policy, TaskQueue: queue + "-activities",
						RetryPolicy: &workflow.ActivityRetryPolicy{MaxAttempts: 3, Backoff: []time.Duration{time.Hour}},
					}
					if waits == "for a worker again" {
						options.RetryPolicy.Backoff = []time.Duration{time.Second}
					}
					body := func(ctx workflow.Context) error {
						_, err := workflow.CallActivityWithOptions(ctx, fails, input{}, options)
						return err
					}
					var registry, activities worker.Registry
					if err := errors.Join(
						worker.RegisterWorkflow(&registry, flow, func(ctx workflow.Context, _ input) (string, error) {
							held := &state{}
							ctx = workflow.WithValue(ctx, stateKey{}, held)
							var err error
							if cancelled == "run" {
								err = body(ctx)
							} else {
								err = workflow.WithCancellationScope(ctx, workflow.CancellationScopeOptions{}, func(ctx workflow.Context, scope *workflow.CancellationScope) error {
									held.scope = scope
									return body(ctx)
								})
							}
							var stopped *workflow.CancellationError
							if !errors.As(err, &stopped) {
								return "not cancelled", err
							}
							if _, err := workflow.CallActivity(ctx, cleanup, input{}); err != nil {
								return "", err
							}
							if cancelled == "run" {
								return "", err
							}
							return "cleaned up", nil
						}),
						worker.RegisterUpdate(&registry, flow, stop, func(ctx workflow.Context, _ input) (string, error) {
							return "", ctx.Value(stateKey{}).(*state).scope.Cancel(ctx, workflow.ScopeCancelOptions{Reason: "enough"})
						}),
						worker.RegisterActivity(&registry, cleanup, func(context.Context, input) (string, error) { return "", nil }),
						worker.RegisterActivity(&activities, fails, func(context.Context, input) (string, error) { return "", errors.New("not yet") }),
					); err != nil {
						t.Fatal(err)
					}
					run, err := client.Start(ctx, sdk, flow, client.StartOptions{WorkflowID: queue, TaskQueue: queue}, input{})
					if err != nil {
						t.Fatal(err)
					}
					var logged lockedBuffer
					start := func(registry *worker.Registry, queue string) func() {
						running := worker.New(registry, worker.Config{Endpoint: endpoint, Token: token, TaskQueue: queue, WorkerID: queue + "-" + rand.Text(),
							Logger: slog.New(slog.NewTextHandler(&logged, nil))})
						workerCtx, stop := context.WithCancel(context.Background())
						stopped := make(chan struct{})
						go func() { defer close(stopped); _ = running.Run(workerCtx) }()
						return func() { stop(); <-stopped }
					}
					var kinds []string
					reach := func(kind string) {
						t.Helper()
						for ; ; time.Sleep(50 * time.Millisecond) {
							kinds = nil
							for event, failed := range run.HistoryEvents(ctx, client.HistoryOptions{}) {
								if failed != nil {
									t.Fatalf("no %s after %v: %v\n%s", kind, kinds, failed, logged.String())
								}
								kinds = append(kinds, event.EventType)
							}
							if slices.Contains(kinds, kind) {
								return
							}
						}
					}
					defer start(&registry, queue)()
					reach("ActivityScheduled")
					if waits != "for a worker" {
						end := start(&activities, queue+"-activities")
						reach("ActivityRetryScheduled")
						end()
						if waits == "for a worker again" {
							time.Sleep(1500 * time.Millisecond)
						}
					}
					want := "cleaned up"
					if cancelled == "run" {
						want = ""
						_, err = run.Cancel(ctx, client.CancelOptions{})
					} else {
						_, err = client.StartUpdate(ctx, run, stop, input{}, client.UpdateOptions{})
					}
					if err != nil {
						t.Fatal(err)
					}
					result, err := run.Result(ctx)
					var closed *client.Error
					if ended := errors.As(err, &closed) && closed.Code == "cancelled"; result != want || ended != (cancelled == "run") || !ended && err != nil {
						t.Fatalf("the run ended with %q, %v\n%s", result, err, logged.String())
					}
					reach("ActivityCompleted")
					if strings.Contains(logged.String(), "task failed") {
						t.Fatalf("a task failed\n%s", logged.String())
					}
					history, err := run.ExportPortableHistory(ctx, client.PortableHistoryOptions{})
					if err != nil {
						t.Fatal(err)
					}
					if err := worker.ReplayExport(ctx, &registry, history); err != nil {
						t.Fatalf("the replay of %v failed: %v", kinds, err)
					}
				})
			}
		}
	}
}
