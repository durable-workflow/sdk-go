package worker_test

import (
	"context"
	"crypto/rand"
	"errors"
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

// TestPublishedServerCancelsAroundRaces cancels a run before it reaches a wait,
// while it waits, while the worker holds the task that ends the wait, and
// after it has left the wait. Each time, the run does its cleanup.
func TestPublishedServerCancelsAroundRaces(t *testing.T) {
	endpoint, token := os.Getenv("DW_TEST_SERVER_URL"), os.Getenv("DW_TEST_SERVER_TOKEN")
	if endpoint == "" {
		t.Skip("set DW_TEST_SERVER_URL and DW_TEST_SERVER_TOKEN to run against a published Server image")
	}
	type input struct {
		Case string `json:"case"`
		// Children is the queue of the child workflows.
		Children string `json:"children"`
	}
	type count struct{ told int }
	type countKey struct{}
	child := dw.Workflow[input, string]("cancel-around-child")
	tell, noted := dw.Signal[input]("tell"), dw.Signal[input]("noted")
	cleanup := dw.Activity[input, string]("cleanup")
	told := func(ctx workflow.Context) func() bool {
		return func() bool { return ctx.Value(countKey{}).(*count).told > 0 }
	}
	cases := map[string]func(workflow.Context, input) error{
		"condition": func(ctx workflow.Context, _ input) error {
			_, err := workflow.AwaitCondition(ctx, workflow.ConditionOptions{Key: "one", Revision: "v1"}, told(ctx))
			return err
		},
		"condition in a scope": func(ctx workflow.Context, _ input) error {
			return workflow.WithCancellationScope(ctx, workflow.CancellationScopeOptions{}, func(ctx workflow.Context, _ *workflow.CancellationScope) error {
				_, err := workflow.AwaitCondition(ctx, workflow.ConditionOptions{Key: "one", Revision: "v1"}, told(ctx))
				return err
			})
		},
		"race with a condition, then a scope": func(ctx workflow.Context, _ input) error {
			condition, err := workflow.PrepareCondition(workflow.ConditionOptions{Key: "one", Revision: "v1"}, told(ctx))
			if err == nil {
				_, err = workflow.Select(ctx, workflow.PrepareTimer(time.Hour), condition)
			}
			if err == nil {
				err = workflow.WithCancellationScope(ctx, workflow.CancellationScopeOptions{}, func(ctx workflow.Context, _ *workflow.CancellationScope) error {
					return workflow.Sleep(ctx, time.Hour)
				})
				if err != nil {
					err = workflow.Sleep(ctx, time.Hour)
				}
			}
			return err
		},
		"race with a condition": func(ctx workflow.Context, _ input) error {
			condition, err := workflow.PrepareCondition(workflow.ConditionOptions{Key: "one", Revision: "v1"}, told(ctx))
			if err == nil {
				_, err = workflow.Select(ctx, workflow.PrepareTimer(time.Hour), condition)
			}
			return err
		},
		"race with a signal": func(ctx workflow.Context, _ input) error {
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
		"race with a child": func(ctx workflow.Context, in input) error {
			other, err := workflow.PrepareChildWorkflowWithOptions(child, input{}, workflow.ChildWorkflowOptions{TaskQueue: in.Children})
			if err == nil {
				_, err = workflow.Select(ctx, workflow.PrepareTimer(time.Hour), other)
			}
			return err
		},
		"group of children": func(ctx workflow.Context, in input) error {
			call := func(ctx workflow.Context) (string, error) {
				return workflow.CallChildWorkflowWithOptions(ctx, child, input{}, workflow.ChildWorkflowOptions{TaskQueue: in.Children})
			}
			_, err := workflow.Parallel(ctx, call, call)
			return err
		},
		"group of conditions": func(ctx workflow.Context, _ input) error {
			wait := func(key string) func(workflow.Context) (bool, error) {
				return func(ctx workflow.Context) (bool, error) {
					return workflow.AwaitCondition(ctx, workflow.ConditionOptions{Key: key, Revision: "v1"}, told(ctx))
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
		for _, moment := range []string{"before", "inside", "with the end of", "after"} {
			if moment == "with the end of" && !strings.Contains(name, "condition") {
				continue // no code of the workflow runs in that task
			}
			t.Run(moment+" a "+name, func(t *testing.T) {
				t.Parallel()
				ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
				defer cancel()
				queue := "cancel-around-" + rand.Text()
				flow := dw.Workflow[input, string](queue)
				in := input{Case: name, Children: queue}
				if moment == "inside" {
					in.Children = queue + "-nobody"
				}
				var run *client.Handle[string]
				var requested sync.Once
				request := func() (first bool) {
					requested.Do(func() {
						first = true
						if _, err := run.Cancel(ctx, client.CancelOptions{Reason: "enough"}); err != nil {
							t.Error(err)
						}
					})
					return first
				}
				var registry worker.Registry
				if err := errors.Join(
					worker.RegisterWorkflow(&registry, flow, func(ctx workflow.Context, in input) (string, error) {
						// The next task brings the cancellation before the first step. A run that no
						// worker has taken yet would close at once.
						if moment == "before" && request() {
							panic("the first task ends without a step")
						}
						ctx = workflow.WithValue(ctx, countKey{}, &count{})
						err := race(ctx, in)
						if err != nil && strings.HasSuffix(name, "in a scope") {
							// The run's own cancellation reaches the first wait outside the scope.
							err = workflow.Sleep(ctx, time.Hour)
						}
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
						if moment == "with the end of" {
							request()
						}
						return nil
					}),
					worker.RegisterSignal(&registry, flow, noted, func(workflow.Context, input) error { return nil }),
					worker.RegisterActivity(&registry, cleanup, func(context.Context, input) (string, error) { return "clean", nil }),
				); err != nil {
					t.Fatal(err)
				}
				run, err = client.Start(ctx, sdk, flow, client.StartOptions{WorkflowID: queue, TaskQueue: queue}, in)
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
				running := worker.New(&registry, worker.Config{Endpoint: endpoint, Token: token, TaskQueue: queue, WorkerID: queue})
				workerCtx, stop := context.WithCancel(context.Background())
				stopped := make(chan struct{})
				go func() { defer close(stopped); _ = running.Run(workerCtx) }()
				defer func() { stop(); <-stopped }()
				opened, before, message := "", 0, tell
				switch {
				case strings.Contains(name, "child"):
					opened = "ChildWorkflowScheduled"
				case strings.Contains(name, "signal"):
					opened, message = "SignalWaitOpened", noted
				default:
					opened = "ConditionWaitOpened"
				}
				if strings.HasPrefix(name, "race") && !strings.Contains(name, "signal") {
					before = 1 // the race's own timer
				}
				if moment != "before" {
					reach(opened, 1)
					if moment != "inside" && opened != "ChildWorkflowScheduled" {
						if err := client.Signal(ctx, run, message, input{}); err != nil {
							t.Fatal(err)
						}
					}
					if moment == "after" {
						reach("TimerScheduled", before+1)
					}
					if moment != "with the end of" {
						request()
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
