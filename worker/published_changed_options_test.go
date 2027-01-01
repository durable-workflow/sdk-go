package worker_test

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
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

// TestPublishedServerKeepsRecordedOptions changes the options of a step that
// the Server has already recorded, once while the step is open and once after
// it has ended, and replaces the worker. The step keeps its recorded options,
// so that the run goes on (sdk-go#575).
func TestPublishedServerKeepsRecordedOptions(t *testing.T) {
	endpoint, token := os.Getenv("DW_TEST_SERVER_URL"), os.Getenv("DW_TEST_SERVER_TOKEN")
	if endpoint == "" {
		t.Skip("set DW_TEST_SERVER_URL and DW_TEST_SERVER_TOKEN to run against a published Server image")
	}
	type input struct {
		Late string `json:"late"` // a queue that only the second worker serves
	}
	answer := dw.Activity[input, string]("answer")
	child := dw.Workflow[input, string]("child")
	proceed := dw.Signal[input]("proceed")
	sdk, err := client.New(client.Config{Endpoint: endpoint, Token: token})
	if err != nil {
		t.Fatal(err)
	}
	never := func() bool { return false }
	named := func(key string) workflow.ConditionOptions { return workflow.ConditionOptions{Key: key, Revision: "v1"} }
	// Each step runs with changed false in the first worker and true in the
	// second. An open timer or time limit ends after wait.
	steps := map[string]func(ctx workflow.Context, in input, queue string, wait time.Duration, changed bool) error{
		"activity": func(ctx workflow.Context, in input, queue string, _ time.Duration, changed bool) error {
			options := workflow.ActivityOptions{
				TaskQueue: queue, StartToCloseTimeout: 30 * time.Second, ScheduleToCloseTimeout: time.Minute,
				RetryPolicy: &workflow.ActivityRetryPolicy{MaxAttempts: 2}, CancellationPolicy: workflow.ActivityCancellationWaitForStop,
			}
			if changed {
				options = workflow.ActivityOptions{TaskQueue: "nobody", StartToCloseTimeout: 31 * time.Second}
			}
			_, err := workflow.CallActivityWithOptions(ctx, answer, in, options)
			return err
		},
		"child": func(ctx workflow.Context, in input, queue string, _ time.Duration, changed bool) error {
			options := workflow.ChildWorkflowOptions{
				TaskQueue: queue, ParentClosePolicy: workflow.ParentCloseTerminate, CancellationPolicy: workflow.ChildCancellationTryCancel,
			}
			if changed {
				options = workflow.ChildWorkflowOptions{TaskQueue: "nobody"}
			}
			_, err := workflow.CallChildWorkflowWithOptions(ctx, child, in, options)
			return err
		},
		"timer": func(ctx workflow.Context, _ input, _ string, wait time.Duration, changed bool) error {
			if changed {
				wait = time.Hour
			}
			return workflow.Sleep(ctx, wait)
		},
		"condition": func(ctx workflow.Context, _ input, _ string, wait time.Duration, changed bool) error {
			if changed {
				return workflow.AwaitCondition(ctx, named("never"), never)
			}
			_, err := workflow.AwaitConditionFor(ctx, wait, named("never"), never)
			return err
		},
		"race": func(ctx workflow.Context, _ input, _ string, wait time.Duration, changed bool) error {
			if changed {
				wait = time.Hour
			}
			condition, err := workflow.PrepareCondition(named("never"), never)
			if err == nil {
				_, err = workflow.Select(ctx, workflow.PrepareTimer(wait), condition)
			}
			return err
		},
		"group": func(ctx workflow.Context, in input, queue string, wait time.Duration, changed bool) error {
			options := workflow.ActivityOptions{TaskQueue: queue, StartToCloseTimeout: 30 * time.Second}
			if changed {
				options, wait = workflow.ActivityOptions{TaskQueue: "nobody"}, time.Hour
			}
			_, err := workflow.Parallel(ctx,
				func(ctx workflow.Context) (string, error) {
					return workflow.CallActivityWithOptions(ctx, answer, in, options)
				},
				func(ctx workflow.Context) (string, error) { return "", workflow.Sleep(ctx, wait) })
			return err
		},
		"group of conditions": func(ctx workflow.Context, _ input, _ string, wait time.Duration, changed bool) error {
			if changed {
				wait = time.Hour
			}
			one := func(ctx workflow.Context) (bool, error) {
				return workflow.AwaitConditionFor(ctx, wait, named("one"), never)
			}
			two := func(ctx workflow.Context) (bool, error) {
				return workflow.AwaitConditionFor(ctx, wait, named("two"), never)
			}
			_, err := workflow.Parallel(ctx, one, two)
			return err
		},
		"scope": func(ctx workflow.Context, _ input, _ string, wait time.Duration, changed bool) error {
			return workflow.WithCancellationScope(ctx, workflow.CancellationScopeOptions{Shielded: !changed},
				func(ctx workflow.Context, _ *workflow.CancellationScope) error { return workflow.Sleep(ctx, wait) })
		},
	}
	for name, step := range steps {
		for _, open := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s, open %t", name, open), func(t *testing.T) {
				t.Parallel()
				ctx, cancel := context.WithTimeout(t.Context(), 40*time.Second)
				defer cancel()
				queue := "changed-options-" + rand.Text()
				flow := dw.Workflow[input, string](queue)
				work := func(name string, changed bool, queues ...string) func() {
					t.Helper()
					workerCtx, stop := context.WithCancel(context.Background())
					var stopped []chan struct{}
					for _, served := range queues {
						var registry worker.Registry
						if err := errors.Join(
							worker.RegisterWorkflow(&registry, flow, func(ctx workflow.Context, in input) (string, error) {
								stepQueue, wait := queue, time.Second
								if open {
									stepQueue, wait = in.Late, 6*time.Second
								}
								if err := step(ctx, in, stepQueue, wait, changed); err != nil {
									return "", err
								}
								_, err := workflow.AwaitSignal(ctx, proceed)
								return "end", err
							}),
							worker.RegisterWorkflow(&registry, child, func(workflow.Context, input) (string, error) { return "child", nil }),
							worker.RegisterActivity(&registry, answer, func(context.Context, input) (string, error) { return "answered", nil }),
							worker.RegisterSignal(&registry, flow, proceed, func(workflow.Context, input) error { return nil }),
						); err != nil {
							t.Fatal(err)
						}
						running := worker.New(&registry, worker.Config{Endpoint: endpoint, Token: token, TaskQueue: served, WorkerID: served + name})
						done := make(chan struct{})
						stopped = append(stopped, done)
						go func() { defer close(done); _ = running.Run(workerCtx) }()
					}
					return func() {
						stop()
						for _, done := range stopped {
							<-done
						}
					}
				}
				run, err := client.Start(ctx, sdk, flow, client.StartOptions{WorkflowID: queue, TaskQueue: queue}, input{Late: queue + "-late"})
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
				stop := work("-first", false, queue)
				if open {
					reach("ActivityScheduled", "ChildWorkflowScheduled", "TimerScheduled")
				} else {
					reach("SignalWaitOpened")
				}
				stop()
				t.Log(strings.Join(kinds, " "))
				defer work("-second", true, queue, queue+"-late")()
				reach("SignalWaitOpened", "WorkflowFailed")
				if err := client.Signal(ctx, run, proceed, input{}); err != nil {
					t.Fatal(err)
				}
				reach("WorkflowCompleted", "WorkflowFailed")
				if slices.Contains(kinds, "WorkflowFailed") {
					t.Errorf("the run failed: %v", kinds)
				}
			})
		}
	}
}
