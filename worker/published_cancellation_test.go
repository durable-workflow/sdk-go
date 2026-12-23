package worker_test

import (
	"context"
	"crypto/rand"
	"errors"
	"os"
	"slices"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/client"
	"go.durable-workflow.com/sdk/worker"
	"go.durable-workflow.com/sdk/workflow"
)

// TestPublishedServerCancelsAroundRaces cancels a run after it has left its
// races and groups, and one that hasn't reached them yet. Both run their
// cleanup.
func TestPublishedServerCancelsAroundRaces(t *testing.T) {
	endpoint, token := os.Getenv("DW_TEST_SERVER_URL"), os.Getenv("DW_TEST_SERVER_TOKEN")
	if endpoint == "" {
		t.Skip("set DW_TEST_SERVER_URL and DW_TEST_SERVER_TOKEN to run against a published Server image")
	}
	type input struct {
		Case string `json:"case"`
	}
	type count struct{ told int }
	type countKey struct{}
	child := dw.Workflow[input, string]("cancel-around-child")
	tell, noted := dw.Signal[input]("tell"), dw.Signal[input]("noted")
	cleanup := dw.Activity[input, string]("cleanup")
	cases := map[string]func(workflow.Context) error{
		"race with a condition": func(ctx workflow.Context) error {
			condition, err := workflow.PrepareCondition(workflow.ConditionOptions{Key: "one", Revision: "v1"}, func() bool { return ctx.Value(countKey{}).(*count).told > 0 })
			if err == nil {
				_, err = workflow.Select(ctx, workflow.PrepareTimer(time.Hour), condition)
			}
			return err
		},
		"race with a signal": func(ctx workflow.Context) error {
			first, err := workflow.PrepareSignal(noted)
			if err != nil {
				return err
			}
			second, err := workflow.PrepareSignal(tell)
			if err == nil {
				_, err = workflow.Select(ctx, first, second)
			}
			return err
		},
		"race with a child": func(ctx workflow.Context) error {
			other, err := workflow.PrepareChildWorkflow(child, input{})
			if err == nil {
				_, err = workflow.Select(ctx, workflow.PrepareTimer(time.Hour), other)
			}
			return err
		},
		"group of children": func(ctx workflow.Context) error {
			call := func(ctx workflow.Context) (string, error) { return workflow.CallChildWorkflow(ctx, child, input{}) }
			_, err := workflow.Parallel(ctx, call, call)
			return err
		},
		"group of conditions": func(ctx workflow.Context) error {
			wait := func(key string) func(workflow.Context) (bool, error) {
				return func(ctx workflow.Context) (bool, error) {
					return workflow.AwaitCondition(ctx, workflow.ConditionOptions{Key: key, Revision: "v1"}, func() bool { return ctx.Value(countKey{}).(*count).told > 0 })
				}
			}
			_, err := workflow.Parallel(ctx, wait("left"), wait("right"))
			return err
		},
	}
	sdk, err := client.New(client.Config{Endpoint: endpoint, Token: token})
	if err != nil {
		t.Fatal(err)
	}
	for name, race := range cases {
		for _, early := range []bool{false, true} {
			title := name + ", after it"
			if early {
				title = name + ", before it"
			}
			t.Run(title, func(t *testing.T) {
				t.Parallel()
				ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
				defer cancel()
				queue := "cancel-around-" + rand.Text()
				flow := dw.Workflow[input, string](queue)
				var registry worker.Registry
				if err := errors.Join(
					worker.RegisterWorkflow(&registry, flow, func(ctx workflow.Context, in input) (string, error) {
						ctx = workflow.WithValue(ctx, countKey{}, &count{})
						err := race(ctx)
						if err == nil {
							err = workflow.Sleep(ctx, 2*time.Hour)
						}
						if _, failed := workflow.CallActivity(ctx, cleanup, in); failed != nil {
							return "", failed
						}
						return "", err
					}),
					worker.RegisterWorkflow(&registry, child, func(workflow.Context, input) (string, error) { return "done", nil }),
					worker.RegisterSignal(&registry, flow, tell, func(ctx workflow.Context, _ input) error {
						ctx.Value(countKey{}).(*count).told++
						return nil
					}),
					worker.RegisterSignal(&registry, flow, noted, func(workflow.Context, input) error { return nil }),
					worker.RegisterActivity(&registry, cleanup, func(context.Context, input) (string, error) { return "clean", nil }),
				); err != nil {
					t.Fatal(err)
				}
				run, err := client.Start(ctx, sdk, flow, client.StartOptions{WorkflowID: queue, TaskQueue: queue}, input{Case: name})
				if err != nil {
					t.Fatal(err)
				}
				var kinds []string
				reach := func(kind string, times int) {
					t.Helper()
					for {
						kinds = nil
						for event, err := range run.HistoryEvents(ctx, client.HistoryOptions{}) {
							if err != nil {
								t.Fatalf("waiting for %s after %v: %v", kind, kinds, err)
							}
							kinds = append(kinds, event.EventType)
						}
						if seen := slices.DeleteFunc(slices.Clone(kinds), func(other string) bool { return other != kind }); len(seen) >= times {
							return
						}
						time.Sleep(100 * time.Millisecond)
					}
				}
				if early {
					if _, err := run.RequestCancellation(ctx, client.CancellationOptions{Reason: "enough"}); err != nil {
						t.Fatal(err)
					}
				}
				running := worker.New(&registry, worker.Config{Endpoint: endpoint, Token: token, TaskQueue: queue, WorkerID: queue})
				workerCtx, stop := context.WithCancel(context.Background())
				stopped := make(chan struct{})
				go func() { defer close(stopped); _ = running.Run(workerCtx) }()
				defer func() { stop(); <-stopped }()
				if !early {
					timers := 2
					switch name {
					case "race with a condition":
						reach("ConditionWaitOpened", 1)
						err = client.Signal(ctx, run, tell, input{})
					case "race with a signal":
						timers = 1
						reach("SignalWaitOpened", 1)
						err = client.Signal(ctx, run, noted, input{})
					case "group of children":
						timers = 1
					case "group of conditions":
						timers = 1
						reach("ConditionWaitOpened", 2)
						err = client.Signal(ctx, run, tell, input{})
					}
					if err != nil {
						t.Fatal(err)
					}
					reach("TimerScheduled", timers)
					if _, err := run.RequestCancellation(ctx, client.CancellationOptions{Reason: "enough"}); err != nil {
						t.Fatal(err)
					}
				}
				reach("WorkflowCancelled", 1)
				if !slices.Contains(kinds, "ActivityCompleted") {
					t.Errorf("the run closed without its cleanup: %v", kinds)
				}
			})
		}
	}
}
