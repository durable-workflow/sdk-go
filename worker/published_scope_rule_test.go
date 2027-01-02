package worker_test

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/client"
	"go.durable-workflow.com/sdk/worker"
	"go.durable-workflow.com/sdk/workflow"
)

// TestPublishedServerStepsAroundACancellation puts each kind of call at each place around the
// cancellation of a scope. A call that came first keeps its recorded step. One without a shield
// that comes after it runs nothing and leaves nothing in history, although the next recorded
// step is from a call of the same kind.
func TestPublishedServerStepsAroundACancellation(t *testing.T) {
	endpoint, token := os.Getenv("DW_TEST_SERVER_URL"), os.Getenv("DW_TEST_SERVER_TOKEN")
	if endpoint == "" {
		t.Skip("set DW_TEST_SERVER_URL and DW_TEST_SERVER_TOKEN to run against a published Server image")
	}
	sdk, err := client.New(client.Config{Endpoint: endpoint, Token: token})
	if err != nil {
		t.Fatal(err)
	}
	type input struct {
		Name string `json:"name"`
	}
	work, proceed, other := dw.Activity[input, string]("work"), dw.Signal[input]("proceed"), dw.Signal[input]("other")
	do := func(ctx workflow.Context, name string) error {
		_, err := workflow.CallActivity(ctx, work, input{name})
		return err
	}
	// "open" is a call that is still open when the cancellation comes, "later" one that comes
	// last. A call named "never" must not run.
	wait := func(name string) time.Duration {
		if name == "open" {
			return time.Hour
		}
		return 50 * time.Millisecond
	}
	kinds := map[string]func(ctx workflow.Context, name string, signal func(string)) error{
		"activity": func(ctx workflow.Context, name string, _ func(string)) error { return do(ctx, name) },
		"local activity": func(ctx workflow.Context, name string, _ func(string)) error {
			_, err := workflow.CallLocalActivity(ctx, work, input{name})
			return err
		},
		"child": func(ctx workflow.Context, name string, _ func(string)) error {
			_, err := workflow.CallChildWorkflow(ctx, dw.Workflow[input, string]("child"), input{name})
			return err
		},
		"timer": func(ctx workflow.Context, name string, _ func(string)) error { return workflow.Sleep(ctx, wait(name)) },
		"signal": func(ctx workflow.Context, name string, signal func(string)) error {
			signal(name)
			_, err := workflow.AwaitSignal(ctx, proceed)
			return err
		},
		// It comes while an activity runs that the workflow calls before it waits.
		"early signal": func(ctx workflow.Context, name string, signal func(string)) error {
			if name != "never" && name != "open" {
				signal(name)
				if err := do(ctx, "told "+name); err != nil {
					return err
				}
			}
			_, err := workflow.AwaitSignal(ctx, proceed)
			return err
		},
		"condition": func(ctx workflow.Context, name string, _ func(string)) error {
			_, err := workflow.AwaitConditionFor(ctx, wait(name), workflow.ConditionOptions{Key: "ready", Revision: "v1"}, func() bool { return false })
			return err
		},
		"group": func(ctx workflow.Context, name string, _ func(string)) error {
			member := func(ctx workflow.Context) (string, error) { return name, do(ctx, name) }
			var options workflow.ParallelOptions
			if name == "later" {
				options.FailurePolicy = workflow.ParallelCancelRemaining
			}
			_, err := workflow.ParallelWithOptions(ctx, options, member, member)
			return err
		},
		"race": func(ctx workflow.Context, name string, _ func(string)) error {
			_, err := workflow.Select(ctx, workflow.PrepareActivity(work, input{name}), workflow.PrepareTimer(time.Hour))
			return err
		},
		"race with a signal": func(ctx workflow.Context, name string, signal func(string)) error {
			signal(name)
			_, err := workflow.Select(ctx, workflow.PrepareSignal(proceed), workflow.PrepareSignal(other))
			return err
		},
		"race with a condition": func(ctx workflow.Context, name string, _ func(string)) error {
			ready := func() bool { return name != "open" }
			_, err := workflow.Select(ctx, workflow.PrepareTimer(time.Hour), workflow.PrepareCondition(workflow.ConditionOptions{Key: "ready", Revision: "v1"}, ready))
			return err
		},
		"scope": func(ctx workflow.Context, name string, _ func(string)) error {
			return workflow.WithCancellationScope(ctx, workflow.CancellationScopeOptions{Shielded: name == "later"}, func(ctx workflow.Context, _ *workflow.CancellationScope) error {
				return do(ctx, name)
			})
		},
	}
	cancelled := func(at string, err error) error {
		if _, found := errors.AsType[*workflow.CancellationError](err); !found {
			return fmt.Errorf("%s gave %v, not the cancellation", at, err)
		}
		return nil
	}
	for kind, call := range kinds {
		for _, place := range []string{"before", "open", "after", "shield"} {
			if place != "after" && !slices.Contains([]string{"activity", "local activity", "child", "timer", "signal", "early signal", "condition", "scope"}, kind) {
				continue // A group or a race doesn't run in a scope.
			}
			for _, sticky := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/%s/sticky=%t", kind, place, sticky), func(t *testing.T) {
					t.Parallel()
					ctx, cancel := context.WithTimeout(t.Context(), 40*time.Second)
					defer cancel()
					queue := "scope-rule-" + rand.Text()
					flow := dw.Workflow[dw.Unit, string](queue)
					var lock sync.Mutex
					ran := map[string]int{}
					reached := make(chan string, 1000)
					signal := func(name string) { reached <- name }
					step := func(ctx workflow.Context, name string) error { return call(ctx, name, signal) }
					var registry worker.Registry
					if err := errors.Join(
						worker.RegisterWorkflow(&registry, flow, func(ctx workflow.Context, _ dw.Unit) (string, error) {
							err := workflow.WithCancellationScope(ctx, workflow.CancellationScopeOptions{}, func(ctx workflow.Context, scope *workflow.CancellationScope) error {
								if place == "before" {
									if err := step(ctx, "first"); err != nil {
										return err
									}
								}
								if place == "open" {
									err := step(ctx, "open")
									if kind == "local activity" && err == nil {
										// It ended by itself before the cancellation arrived.
										err = do(ctx, "never")
									}
									return err
								}
								if err := scope.Cancel(ctx, workflow.ScopeCancelOptions{}); err != nil {
									return err
								}
								if err := cancelled("the next timer", workflow.Sleep(ctx, time.Hour)); err != nil {
									return err
								}
								switch place {
								case "after":
									for range 2 {
										if err := cancelled("the call in the cancelled scope", step(ctx, "never")); err != nil {
											return err
										}
									}
								case "shield":
									return workflow.WithCancellationScope(ctx, workflow.CancellationScopeOptions{Shielded: true}, func(ctx workflow.Context, _ *workflow.CancellationScope) error {
										return step(ctx, "shielded")
									})
								}
								return nil
							})
							if place == "open" {
								if wrong := cancelled("the open call", err); wrong != nil {
									return "", wrong
								}
							} else if err != nil {
								return "", err
							}
							if failed := errors.Join(step(ctx, "later"), do(ctx, "last 1"), do(ctx, "last 2")); failed != nil {
								return "", failed
							}
							return "done", err
						}),
						worker.RegisterWorkflow(&registry, dw.Workflow[input, string]("child"), func(ctx workflow.Context, in input) (string, error) {
							return in.Name, do(ctx, in.Name)
						}),
						worker.RegisterSignal(&registry, flow, proceed, func(workflow.Context, input) error { return nil }),
						worker.RegisterSignal(&registry, flow, other, func(workflow.Context, input) error { return nil }),
						worker.RegisterActivity(&registry, work, func(ctx context.Context, in input) (string, error) {
							lock.Lock()
							ran[in.Name]++
							lock.Unlock()
							if strings.HasPrefix(in.Name, "told") {
								time.Sleep(time.Second)
							}
							if in.Name == "open" {
								select {
								case <-time.After(3 * time.Second):
								case <-ctx.Done():
								}
							}
							return in.Name, nil
						}),
					); err != nil {
						t.Fatal(err)
					}
					running := worker.New(&registry, worker.Config{Endpoint: endpoint, Token: token, TaskQueue: queue, WorkerID: queue, StickyExecution: sticky})
					workerCtx, stop := context.WithCancel(context.Background())
					stopped := make(chan struct{})
					go func() {
						defer close(stopped)
						if err := running.Run(workerCtx); err != nil && workerCtx.Err() == nil {
							t.Errorf("the worker ended: %v", err)
						}
					}()
					defer func() { stop(); <-stopped }()
					handle, err := client.Start(ctx, sdk, flow, client.StartOptions{TaskQueue: queue, WorkflowID: queue}, dw.Unit{})
					if err != nil {
						t.Fatal(err)
					}
					if place == "open" {
						time.Sleep(1500 * time.Millisecond)
						if _, err := handle.Cancel(ctx, client.CancelOptions{}); err != nil {
							t.Fatal(err)
						}
					}
					go func() {
						sent := map[string]bool{"open": true, "never": true}
						for {
							select {
							case name := <-reached:
								if !sent[name] {
									sent[name] = true
									time.Sleep(200 * time.Millisecond)
									if err := client.Signal(ctx, handle, proceed, input{name}); err != nil {
										t.Errorf("signal: %v", err)
									}
								}
							case <-ctx.Done():
								return
							}
						}
					}()
					result, err := handle.Result(ctx)
					if place == "open" {
						// The run was cancelled, and ends so after its last steps.
						if failed, found := errors.AsType[*client.Error](err); !found || failed.Code != "cancelled" {
							t.Errorf("the cancelled run gave %q, %v", result, err)
						}
					} else if err != nil || result != "done" {
						t.Errorf("the run gave %q, %v", result, err)
					}
					lock.Lock()
					defer lock.Unlock()
					times := 1
					if kind == "group" {
						times = 2
					}
					for name, count := range ran {
						if name == "never" || count > times || count > 1 && name[:4] == "last" {
							t.Errorf("activity %q ran %d times", name, count)
						}
					}
					if ran["last 1"] != 1 || ran["last 2"] != 1 {
						t.Errorf("the run's last activities didn't both run: %v", ran)
					}
				})
			}
		}
	}
}
