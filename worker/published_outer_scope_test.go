package worker_test

import (
	"context"
	"crypto/rand"
	"errors"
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

// TestPublishedServerCancelsAnOuterScope cancels a scope from an update. The
// workflow then opens an inner scope whose condition already holds, and starts
// an activity there. The Server hands out no further task for a cancelled
// scope, so the worker has to deliver the cancellation in the task it has.
func TestPublishedServerCancelsAnOuterScope(t *testing.T) {
	endpoint, token := os.Getenv("DW_TEST_SERVER_URL"), os.Getenv("DW_TEST_SERVER_TOKEN")
	if endpoint == "" {
		t.Skip("set DW_TEST_SERVER_URL and DW_TEST_SERVER_TOKEN to run against a published Server image")
	}
	type input struct {
		Case string `json:"case"`
	}
	type state struct{ outer *workflow.CancellationScope }
	type stateKey struct{}
	stop := dw.Update[input, string]("stop")
	step, cleanup := dw.Activity[input, string]("step"), dw.Activity[input, string]("cleanup")
	sdk, err := client.New(client.Config{Endpoint: endpoint, Token: token})
	if err != nil {
		t.Fatal(err)
	}
	for _, inside := range []string{"true condition", "true condition with a time limit", "nothing before the activity", "no inner scope"} {
		for _, moment := range []string{"between two tasks", "while the task runs"} {
			t.Run(inside+", "+moment, func(t *testing.T) {
				t.Parallel()
				ctx, cancel := context.WithTimeout(t.Context(), 40*time.Second)
				defer cancel()
				queue := "outer-scope-" + rand.Text()
				flow := dw.Workflow[input, string](queue)
				var (
					run *client.Handle[string]
					err error
				)
				started := make(chan struct{})
				ask := func() error {
					<-started
					_, err := client.StartUpdate(ctx, run, stop, input{}, client.UpdateOptions{})
					return err
				}
				var registry worker.Registry
				if err := errors.Join(
					worker.RegisterWorkflow(&registry, flow, func(ctx workflow.Context, in input) (string, error) {
						held := &state{}
						ctx = workflow.WithValue(ctx, stateKey{}, held)
						err := workflow.WithCancellationScope(ctx, workflow.CancellationScopeOptions{}, func(ctx workflow.Context, scope *workflow.CancellationScope) error {
							held.outer = scope
							if err := workflow.Sleep(ctx, 3*time.Second); err != nil {
								return err
							}
							if _, err := workflow.SideEffect(ctx, func() (string, error) {
								if moment == "while the task runs" {
									return "asked", ask()
								}
								return "", nil
							}); err != nil {
								return err
							}
							body := func(ctx workflow.Context, _ *workflow.CancellationScope) error {
								if strings.HasPrefix(inside, "true condition") {
									options := workflow.ConditionOptions{Key: "already", Revision: "v1"}
									if inside == "true condition" {
										if err := workflow.AwaitCondition(ctx, options, func() bool { return true }); err != nil {
											return err
										}
									} else if _, err := workflow.AwaitConditionFor(ctx, time.Hour, options, func() bool { return true }); err != nil {
										return err
									}
								}
								_, err := workflow.CallActivity(ctx, step, in)
								return err
							}
							if inside == "no inner scope" {
								return body(ctx, scope)
							}
							return workflow.WithCancellationScope(ctx, workflow.CancellationScopeOptions{}, body)
						})
						var cancelled *workflow.CancellationError
						if !errors.As(err, &cancelled) {
							return "not cancelled", err
						}
						if _, err := workflow.CallActivity(ctx, cleanup, in); err != nil {
							return "", err
						}
						return "cleaned up", nil
					}),
					worker.RegisterUpdate(&registry, flow, stop, func(ctx workflow.Context, _ input) (string, error) {
						return "stopped", ctx.Value(stateKey{}).(*state).outer.Cancel(ctx, workflow.ScopeCancelOptions{Reason: "enough"})
					}),
					worker.RegisterActivity(&registry, step, func(ctx context.Context, _ input) (string, error) {
						// An outcome recorded before the cancellation would stand.
						select {
						case <-ctx.Done():
						case <-time.After(10 * time.Second):
						}
						return "ran", nil
					}),
					worker.RegisterActivity(&registry, cleanup, func(context.Context, input) (string, error) { return "clean", nil }),
				); err != nil {
					t.Fatal(err)
				}
				run, err = client.Start(ctx, sdk, flow, client.StartOptions{WorkflowID: queue, TaskQueue: queue}, input{Case: inside})
				if err != nil {
					t.Fatal(err)
				}
				close(started)
				var kinds []string
				reach := func(wanted ...string) {
					t.Helper()
					for {
						kinds = nil
						for event, err := range run.HistoryEvents(ctx, client.HistoryOptions{}) {
							if err != nil {
								t.Fatalf("waiting for %v after %v: %v", wanted, strings.Join(kinds, " "), err)
							}
							kinds = append(kinds, event.EventType)
						}
						if slices.ContainsFunc(wanted, func(kind string) bool { return slices.Contains(kinds, kind) }) {
							return
						}
						time.Sleep(100 * time.Millisecond)
					}
				}
				work := func(name string) func() {
					running := worker.New(&registry, worker.Config{Endpoint: endpoint, Token: token, TaskQueue: queue, WorkerID: queue + name})
					workerCtx, stop := context.WithCancel(context.Background())
					stopped := make(chan struct{})
					go func() { defer close(stopped); _ = running.Run(workerCtx) }()
					return func() { stop(); <-stopped }
				}
				end := work("-first")
				if moment == "between two tasks" {
					reach("TimerScheduled")
					end()
					reach("TimerFired")
					if err := ask(); err != nil {
						t.Fatal(err)
					}
					end = work("-second")
				}
				reach("WorkflowCompleted", "WorkflowFailed", "WorkflowTimedOut")
				end()
				result, err := run.Result(ctx)
				t.Log(strings.Join(kinds, " "))
				if err != nil || result != "cleaned up" {
					t.Errorf("the run ended with %q, %v", result, err)
				}
			})
		}
	}
}
