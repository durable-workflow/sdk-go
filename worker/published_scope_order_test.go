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

// TestPublishedServerReplaysAScopeBehindAMessage replaces the worker of a run
// that opened a scope directly after a signal or an update had arrived.
// Server 3.76.0 records that scope before the message.
func TestPublishedServerReplaysAScopeBehindAMessage(t *testing.T) {
	endpoint, token := os.Getenv("DW_TEST_SERVER_URL"), os.Getenv("DW_TEST_SERVER_TOKEN")
	if endpoint == "" {
		t.Skip("set DW_TEST_SERVER_URL and DW_TEST_SERVER_TOKEN to run against a published Server image")
	}
	type input struct {
		Case string `json:"case"`
	}
	type state struct{ told bool }
	type stateKey struct{}
	tell, noted := dw.Signal[input]("tell"), dw.Signal[input]("noted")
	change := dw.Update[input, string]("change")
	cleanup := dw.Activity[input, string]("cleanup")
	sdk, err := client.New(client.Config{Endpoint: endpoint, Token: token})
	if err != nil {
		t.Fatal(err)
	}
	for _, wait := range []string{"signal", "condition by signal", "condition by update", "race with a signal", "race with a condition", "group of conditions"} {
		for _, inside := range []string{"timer", "timer, cancelled", "nothing", "side effect first", "scope cancelled by the code"} {
			t.Run(wait+", then "+inside, func(t *testing.T) {
				t.Parallel()
				ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
				defer cancel()
				queue := "scope-order-" + rand.Text()
				flow := dw.Workflow[input, string](queue)
				var registry worker.Registry
				note := func(ctx workflow.Context) { ctx.Value(stateKey{}).(*state).told = true }
				if err := errors.Join(
					worker.RegisterWorkflow(&registry, flow, func(ctx workflow.Context, in input) (string, error) {
						ctx = workflow.WithValue(ctx, stateKey{}, &state{})
						var err error
						told := func() bool { return ctx.Value(stateKey{}).(*state).told }
						options := func(key string) workflow.ConditionOptions {
							return workflow.ConditionOptions{Key: key, Revision: "v1"}
						}
						switch wait {
						case "signal":
							_, err = workflow.AwaitSignal(ctx, noted)
						case "race with a signal":
							first, _ := workflow.PrepareSignal(noted)
							second, _ := workflow.PrepareSignal(tell)
							_, err = workflow.Select(ctx, first, second)
						case "race with a condition":
							condition, _ := workflow.PrepareCondition(options("told"), told)
							_, err = workflow.Select(ctx, workflow.PrepareTimer(time.Hour), condition)
						case "group of conditions":
							one := func(ctx workflow.Context) (bool, error) { return workflow.AwaitCondition(ctx, options("one"), told) }
							two := func(ctx workflow.Context) (bool, error) { return workflow.AwaitCondition(ctx, options("two"), told) }
							_, err = workflow.Parallel(ctx, one, two)
						default:
							_, err = workflow.AwaitCondition(ctx, options("told"), told)
						}
						if err != nil {
							return "", err
						}
						if inside == "side effect first" {
							if _, err := workflow.SideEffect(ctx, func() (string, error) { return "noted", nil }); err != nil {
								return "", err
							}
						}
						err = workflow.WithCancellationScope(ctx, workflow.CancellationScopeOptions{}, func(ctx workflow.Context, scope *workflow.CancellationScope) error {
							switch inside {
							case "nothing":
								return nil
							case "scope cancelled by the code":
								if err := scope.Cancel(ctx, workflow.ScopeCancelOptions{}); err != nil {
									return err
								}
								return nil
							}
							return workflow.Sleep(ctx, time.Second)
						})
						// The run's own cancellation reaches the first wait outside the scope.
						if failed := workflow.Sleep(ctx, time.Second); err == nil {
							err = failed
						}
						if _, failed := workflow.CallActivity(ctx, cleanup, in); failed != nil {
							return "", failed
						}
						return "end", err
					}),
					worker.RegisterSignal(&registry, flow, tell, func(ctx workflow.Context, _ input) error { note(ctx); return nil }),
					worker.RegisterSignal(&registry, flow, noted, func(workflow.Context, input) error { return nil }),
					worker.RegisterActivity(&registry, cleanup, func(context.Context, input) (string, error) { return "clean", nil }),
				); err != nil {
					t.Fatal(err)
				}
				if wait == "condition by update" {
					// Races and groups of conditions take no update handlers.
					if err := worker.RegisterUpdate(&registry, flow, change, func(ctx workflow.Context, _ input) (string, error) { note(ctx); return "ok", nil }); err != nil {
						t.Fatal(err)
					}
				}
				run, err := client.Start(ctx, sdk, flow, client.StartOptions{WorkflowID: queue, TaskQueue: queue}, input{Case: wait})
				if err != nil {
					t.Fatal(err)
				}
				var kinds []string
				reach := func(wanted ...string) {
					t.Helper()
					for {
						var seen []string
						for event, err := range run.HistoryEvents(ctx, client.HistoryOptions{}) {
							if err != nil {
								t.Fatalf("waiting for %v after %v: %v", wanted, strings.Join(kinds, " "), err)
							}
							seen = append(seen, event.EventType)
						}
						kinds = seen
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
				stop := work("-first")
				switch wait {
				case "signal", "race with a signal":
					reach("SignalWaitOpened")
					err = client.Signal(ctx, run, noted, input{})
				case "condition by signal", "race with a condition", "group of conditions":
					reach("ConditionWaitOpened")
					err = client.Signal(ctx, run, tell, input{})
				default:
					reach("ConditionWaitOpened")
					_, err = client.StartUpdate(ctx, run, change, input{}, client.UpdateOptions{})
				}
				if err == nil {
					reach("CancellationScopeOpened")
					for kinds[len(kinds)-1] != "TimerScheduled" {
						reach("CancellationScopeOpened")
					}
				}
				stop()
				if err == nil && inside == "timer, cancelled" {
					_, err = run.RequestCancellation(ctx, client.CancellationOptions{Reason: "enough"})
				}
				if err != nil {
					t.Fatal(err)
				}
				t.Log(strings.Join(kinds, " "))
				defer work("-second")()
				reach("WorkflowCompleted", "WorkflowCancelled", "WorkflowFailed")
				if !slices.Contains(kinds, "ActivityCompleted") {
					t.Errorf("the run closed without its cleanup: %v", kinds)
				}
			})
		}
	}
}
