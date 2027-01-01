package worker_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/worker"
	"go.durable-workflow.com/sdk/workflow"
)

type (
	number struct{ N int }
	word   struct{ Text string }
)

var (
	stepStart    = time.Date(2026, 12, 23, 9, 0, 0, 0, time.UTC)
	stepFlow     = dw.Workflow[number, string]("test.steps")
	stepChild    = dw.Workflow[number, int]("test.double")
	stepActivity = dw.Activity[number, int]("test.add-one")
	stepUndo     = dw.Activity[word, bool]("test.undo")
	stepSlow     = dw.Activity[number, int]("test.slow")
	stepFlaky    = dw.Activity[number, int]("test.flaky")
	stepSleeper  = dw.Workflow[number, int]("test.sleeper")
	stepUnsure   = dw.Workflow[number, int]("test.unsure")
	stepLast     = dw.Signal[number]("last")
	stepDecision = dw.Signal[word]("decision")
	stepOther    = dw.Signal[number]("other")
)

// kinds lists a history's events for a failed test.
func kinds(history []byte) string {
	var bundle struct {
		Events []struct {
			Type    string `json:"type"`
			Payload struct {
				Sequence int `json:"sequence"`
			} `json:"payload"`
		} `json:"history_events"`
	}
	if err := json.Unmarshal(history, &bundle); err != nil {
		return err.Error()
	}
	var lines []string
	for _, event := range bundle.Events {
		lines = append(lines, fmt.Sprintf("%s[%d]", event.Type, event.Payload.Sequence))
	}
	return strings.Join(lines, " ")
}

func double(_ context.Context, input number) (int, error) { return 2 * input.N, nil }

// runSteps runs the workflow, replays the run's history offline and returns
// the result.
func runSteps(t *testing.T, code func(workflow.Context, number) (string, error), options ...worker.InProcessOption) (worker.InProcessRun[string], error) {
	t.Helper()
	run, registry, err := runStepsWith(t, code, func(registry *worker.Registry) error {
		return errors.Join(declareSignal(registry, stepDecision), declareSignal(registry, stepOther))
	}, options...)
	if err != nil {
		return run, err
	}
	if err := worker.ReplayExport(t.Context(), registry, run.History); err != nil {
		t.Errorf("replay the history of the test: %v\n%s", err, kinds(run.History))
	}
	return run, nil
}

func declareSignal[In any](registry *worker.Registry, signal dw.SignalRef[In]) error {
	return worker.RegisterSignal(registry, stepFlow, signal, func(workflow.Context, In) error { return nil })
}

func runStepsWith(t *testing.T, code func(workflow.Context, number) (string, error), register func(*worker.Registry) error, options ...worker.InProcessOption) (worker.InProcessRun[string], *worker.Registry, error) {
	t.Helper()
	registry := &worker.Registry{}
	err := errors.Join(
		worker.RegisterWorkflow(registry, stepFlow, code),
		worker.RegisterActivity(registry, stepActivity, func(_ context.Context, input number) (int, error) {
			if input.N < 0 {
				return 0, &dw.ApplicationError{Type: "negative", Message: "a negative value", NonRetryable: true}
			}
			return input.N + 1, nil
		}),
		worker.RegisterActivity(registry, stepUndo, func(context.Context, word) (bool, error) { return true, nil }),
		worker.RegisterActivity(registry, stepSlow, func(context.Context, number) (int, error) { return 0, errors.New("the slow fake ran") }),
	)
	if register != nil {
		err = errors.Join(err, register(registry))
	}
	if err != nil {
		t.Fatal(err)
	}
	run, err := worker.RunWorkflowInProcess(t.Context(), registry, stepFlow, number{1}, stepStart, options...)
	return run, registry, err
}

func wantResult(t *testing.T, run worker.InProcessRun[string], err error, want string) {
	t.Helper()
	if err != nil || run.Result != want {
		t.Fatalf("got %q, %v; want %q\n%s", run.Result, err, want, kinds(run.History))
	}
}

func TestInProcessChildWorkflow(t *testing.T) {
	run, err := runSteps(t, func(ctx workflow.Context, input number) (string, error) {
		own, err := workflow.CallChildWorkflowWithOptions(ctx, stepChild, input, workflow.ChildWorkflowOptions{WorkflowID: "double-1"})
		if err != nil {
			return "", err
		}
		doubled, err := workflow.CallChildWorkflow(ctx, stepChild, number{own})
		return fmt.Sprint(own, " ", doubled), err
	}, worker.InProcessChild(stepChild, double))
	wantResult(t, run, err, "2 4")

	run, err = runSteps(t, func(ctx workflow.Context, input number) (string, error) {
		_, err := workflow.CallChildWorkflow(ctx, stepChild, input)
		var failed *dw.ChildWorkflowError
		if !errors.As(err, &failed) {
			return "", fmt.Errorf("got %w", err)
		}
		return failed.Cause.Error(), nil
	}, worker.InProcessChild(stepChild, func(context.Context, number) (int, error) {
		return 0, &dw.ApplicationError{Type: "too-large", Message: "no"}
	}))
	if err != nil || !strings.Contains(run.Result, "no") {
		t.Fatalf("got %q, %v", run.Result, err)
	}

	_, err = runSteps(t, func(ctx workflow.Context, input number) (string, error) {
		_, err := workflow.CallChildWorkflow(ctx, stepChild, input)
		return "", err
	})
	if err == nil || !strings.Contains(err.Error(), `child workflow "test.double"`) || !strings.Contains(err.Error(), "InProcessChild") {
		t.Fatalf("a missing fake returned %v", err)
	}
}

func TestInProcessSignals(t *testing.T) {
	run, err := runSteps(t, func(ctx workflow.Context, _ number) (string, error) {
		decision, err := workflow.AwaitSignal(ctx, stepDecision)
		if err != nil {
			return "", err
		}
		passed := ctx.Now().Sub(stepStart)
		if err := workflow.Sleep(ctx, time.Hour); err != nil {
			return "", err
		}
		// This signal arrived while the workflow slept.
		other, err := workflow.AwaitSignal(ctx, stepOther)
		return fmt.Sprint(decision.Text, " ", passed, " ", other.N), err
	}, worker.InProcessSignal(stepOther, number{7}, 90*time.Minute), worker.InProcessSignal(stepDecision, word{"approved"}, time.Hour))
	wantResult(t, run, err, "approved 1h0m0s 7")

	_, err = runSteps(t, func(ctx workflow.Context, _ number) (string, error) {
		decision, err := workflow.AwaitSignal(ctx, stepDecision)
		return decision.Text, err
	}, worker.InProcessSignal(stepOther, number{7}, 0))
	if err == nil || !strings.Contains(err.Error(), `waits for signal "decision"`) {
		t.Fatalf("a wait that nothing ends returned %v", err)
	}
}

func TestInProcessSignalHandlerAndCondition(t *testing.T) {
	type state struct{ got []string }
	for _, test := range []struct {
		name    string
		options []worker.InProcessOption
		want    string
		passed  time.Duration
	}{
		{"met", []worker.InProcessOption{worker.InProcessSignal(stepDecision, word{"a"}, 0), worker.InProcessSignal(stepDecision, word{"b"}, time.Minute)}, "true [a b]", 0},
		{"timed out", []worker.InProcessOption{worker.InProcessSignal(stepDecision, word{"a"}, time.Minute)}, "false [a]", time.Hour},
		{"both before the wait", []worker.InProcessOption{worker.InProcessSignal(stepDecision, word{"a"}, 0), worker.InProcessSignal(stepDecision, word{"b"}, 0)}, "true [a b]", 0},
	} {
		t.Run(test.name, func(t *testing.T) {
			run, registry, err := runStepsWith(t, func(ctx workflow.Context, _ number) (string, error) {
				current := &state{}
				ctx = workflow.WithValue(ctx, "state", current)
				met, err := workflow.AwaitConditionFor(ctx, time.Hour, workflow.ConditionOptions{Key: "two", Revision: "1"}, func() bool { return len(current.got) == 2 })
				if err != nil {
					return "", err
				}
				return fmt.Sprint(met, " ", current.got), nil
			}, func(registry *worker.Registry) error {
				return worker.RegisterSignal(registry, stepFlow, stepDecision, func(ctx workflow.Context, value word) error {
					current := ctx.Value("state").(*state)
					current.got = append(current.got, value.Text)
					return nil
				})
			}, test.options...)
			wantResult(t, run, err, test.want)
			if err := worker.ReplayExport(t.Context(), registry, run.History); err != nil {
				t.Fatalf("replay: %v\n%s", err, kinds(run.History))
			}
		})
	}
}

func TestInProcessParallel(t *testing.T) {
	branch := func(value int) func(workflow.Context) (int, error) {
		return func(ctx workflow.Context) (int, error) {
			return workflow.CallActivity(ctx, stepActivity, number{value})
		}
	}
	run, err := runSteps(t, func(ctx workflow.Context, _ number) (string, error) {
		values, err := workflow.Parallel(ctx, branch(1), func(ctx workflow.Context) (int, error) {
			return workflow.CallChildWorkflow(ctx, stepChild, number{5})
		}, func(ctx workflow.Context) (int, error) { return 30, workflow.Sleep(ctx, time.Hour) })
		return fmt.Sprint(values, ctx.Now().Sub(stepStart)), err
	}, worker.InProcessChild(stepChild, double))
	wantResult(t, run, err, "[2 10 30] 1h0m0s")

	for _, policy := range []workflow.ParallelOptions{{}, {FailurePolicy: workflow.ParallelPropagate}, {FailurePolicy: workflow.ParallelCancelRemaining}} {
		run, err = runSteps(t, func(ctx workflow.Context, _ number) (string, error) {
			_, err := workflow.ParallelWithOptions(ctx, policy, branch(1), branch(-1), func(ctx workflow.Context) (int, error) {
				return 0, workflow.Sleep(ctx, time.Hour)
			})
			var failed *dw.ActivityError
			if !errors.As(err, &failed) {
				return "", fmt.Errorf("got %w", err)
			}
			if err := workflow.Sleep(ctx, time.Minute); err != nil {
				return "", err
			}
			return failed.Cause.Error(), nil
		})
		if err != nil || !strings.Contains(run.Result, "negative") {
			t.Errorf("%+v: got %q, %v\n%s", policy, run.Result, err, kinds(run.History))
		}
	}
}

// The first failure cancels the other children, except one that goes on.
func TestInProcessGroupCancelsItsChildren(t *testing.T) {
	for policy, stops := range map[workflow.ChildCancellationPolicy]int{"": 1, workflow.ChildCancellationTryCancel: 1, workflow.ChildCancellationAbandon: 0} {
		run, err := runSteps(t, func(ctx workflow.Context, _ number) (string, error) {
			_, err := workflow.ParallelWithOptions(ctx, workflow.ParallelOptions{FailurePolicy: workflow.ParallelCancelRemaining},
				func(ctx workflow.Context) (int, error) { return workflow.CallActivity(ctx, stepActivity, number{-1}) },
				func(ctx workflow.Context) (int, error) {
					return workflow.CallChildWorkflowWithOptions(ctx, stepChild, number{1}, workflow.ChildWorkflowOptions{CancellationPolicy: policy})
				})
			var failed *dw.ActivityError
			if !errors.As(err, &failed) {
				return "", fmt.Errorf("got %w", err)
			}
			return "went on", workflow.Sleep(ctx, time.Minute)
		}, worker.InProcessNeverFinishes(stepChild))
		wantResult(t, run, err, "went on")
		if got := strings.Count(fmt.Sprint(kinds(run.History)), "ChildCancellationRequested"); got != stops {
			t.Errorf("%q: %d children were cancelled, not %d", policy, got, stops)
		}
	}
}

func TestInProcessSelect(t *testing.T) {
	race := func(first func() workflow.Awaitable, wait time.Duration) func(workflow.Context, number) (string, error) {
		return func(ctx workflow.Context, _ number) (string, error) {
			timer := workflow.PrepareTimer(wait)
			member := first()
			selection, err := workflow.Select(ctx, member, timer)
			if err != nil {
				return "", err
			}
			if err := workflow.Sleep(ctx, time.Minute); err != nil {
				return "", err
			}
			return fmt.Sprint(selection.Index(), " ", ctx.Now().Sub(stepStart)), nil
		}
	}
	must := func(future workflow.Awaitable, err error) workflow.Awaitable {
		if err != nil {
			t.Fatal(err)
		}
		return future
	}
	slow := func() workflow.Awaitable { return must(workflow.PrepareActivity(stepSlow, number{1})) }
	quick := func() workflow.Awaitable { return must(workflow.PrepareActivity(stepActivity, number{1})) }
	child := func() workflow.Awaitable { return must(workflow.PrepareChildWorkflow(stepChild, number{1})) }

	run, err := runSteps(t, race(quick, time.Hour))
	wantResult(t, run, err, "0 1m0s")
	run, err = runSteps(t, race(slow, time.Hour), worker.InProcessNeverFinishes(stepSlow))
	wantResult(t, run, err, "1 1h1m0s")
	run, err = runSteps(t, race(child, time.Hour), worker.InProcessNeverFinishes(stepChild))
	wantResult(t, run, err, "1 1h1m0s")
	run, err = runSteps(t, race(child, time.Hour), worker.InProcessChild(stepChild, double))
	wantResult(t, run, err, "0 1m0s")

	signals := func(ctx workflow.Context, _ number) (string, error) {
		decision, err := workflow.PrepareSignal(stepDecision)
		if err != nil {
			return "", err
		}
		task, err := workflow.PrepareChildWorkflow(stepChild, number{1})
		if err != nil {
			return "", err
		}
		selection, err := workflow.Select(ctx, decision, task)
		if err != nil {
			return "", err
		}
		return fmt.Sprint(selection.Index()), workflow.Sleep(ctx, time.Minute)
	}
	run, err = runSteps(t, signals, worker.InProcessNeverFinishes(stepChild), worker.InProcessSignal(stepDecision, word{"yes"}, time.Hour))
	wantResult(t, run, err, "0")
	run, err = runSteps(t, signals, worker.InProcessChild(stepChild, double), worker.InProcessSignal(stepDecision, word{"yes"}, time.Hour))
	wantResult(t, run, err, "1")
}

func TestInProcessContinueAsNew(t *testing.T) {
	run, err := runSteps(t, func(ctx workflow.Context, input number) (string, error) {
		if input.N < 3 {
			if err := workflow.Sleep(ctx, time.Hour); err != nil {
				return "", err
			}
			return "", workflow.ContinueAsNew(ctx, number{input.N + 1})
		}
		decision, err := workflow.AwaitSignal(ctx, stepDecision)
		return fmt.Sprint(input.N, " ", decision.Text, " ", ctx.Now().Sub(stepStart)), err
	}, worker.InProcessSignal(stepDecision, word{"yes"}, 5*time.Hour))
	wantResult(t, run, err, "3 yes 5h0m0s")
}

func TestInProcessExternalSignals(t *testing.T) {
	send := func(ctx workflow.Context, _ number) (string, error) {
		first := workflow.SignalExternalWorkflow(ctx, "order-1", "", stepOther, number{7})
		second := workflow.SignalExternalWorkflow(ctx, "order-2", "", stepOther, number{8})
		var refused *workflow.ExternalSignalError
		if first != nil || !errors.As(second, &refused) {
			return "", fmt.Errorf("got %v, %v", first, second)
		}
		return refused.Reason, nil
	}
	run, err := runSteps(t, send, worker.InProcessExternalSignal("order-2", workflow.ExternalSignalTargetNotFound, "instance_not_found"))
	wantResult(t, run, err, "instance_not_found")
	want := []worker.InProcessSentSignal{{WorkflowID: "order-1", SignalName: "other", Input: map[string]any{"N": int64(7)}}, {WorkflowID: "order-2", SignalName: "other", Input: map[string]any{"N": int64(8)}}}
	if fmt.Sprint(run.SentSignals) != fmt.Sprint(want) {
		t.Fatalf("sent %+v, want %+v", run.SentSignals, want)
	}
}

func TestInProcessCancellation(t *testing.T) {
	waits := map[string]func(workflow.Context) error{
		"timer":  func(ctx workflow.Context) error { return workflow.Sleep(ctx, 24*time.Hour) },
		"signal": func(ctx workflow.Context) error { _, err := workflow.AwaitSignal(ctx, stepDecision); return err },
		"activity": func(ctx workflow.Context) error {
			_, err := workflow.CallActivity(ctx, stepSlow, number{1})
			return err
		},
		"child": func(ctx workflow.Context) error {
			_, err := workflow.CallChildWorkflow(ctx, stepChild, number{1})
			return err
		},
		"condition": func(ctx workflow.Context) error {
			_, err := workflow.AwaitConditionFor(ctx, 24*time.Hour, workflow.ConditionOptions{Key: "never", Revision: "1"}, func() bool { return false })
			return err
		},
		"wait for the child to stop": func(ctx workflow.Context) error {
			_, err := workflow.CallChildWorkflowWithOptions(ctx, stepChild, number{1}, workflow.ChildWorkflowOptions{CancellationPolicy: workflow.ChildCancellationWaitForCompletion})
			return err
		},
		"an activity that goes on": func(ctx workflow.Context) error {
			_, err := workflow.CallActivityWithOptions(ctx, stepSlow, number{1}, workflow.ActivityOptions{CancellationPolicy: workflow.ActivityCancellationAbandon, ScheduleToCloseTimeout: 48 * time.Hour})
			return err
		},
		"between two attempts": func(ctx workflow.Context) error {
			_, err := workflow.CallActivityWithOptions(ctx, stepFlaky, number{1}, workflow.ActivityOptions{
				RetryPolicy: &workflow.ActivityRetryPolicy{MaxAttempts: 5, Backoff: []time.Duration{50 * time.Minute}},
			})
			return err
		},
		"parallel": func(ctx workflow.Context) error {
			_, err := workflow.Parallel(ctx, func(ctx workflow.Context) (int, error) { return workflow.CallActivity(ctx, stepSlow, number{1}) },
				func(ctx workflow.Context) (int, error) { return 0, workflow.Sleep(ctx, 24*time.Hour) })
			return err
		},
		"children in a group": func(ctx workflow.Context) error {
			child := func(ctx workflow.Context) (int, error) { return workflow.CallChildWorkflow(ctx, stepChild, number{1}) }
			_, err := workflow.Parallel(ctx, child, child)
			return err
		},
		"a child in a race": func(ctx workflow.Context) error {
			child, err := workflow.PrepareChildWorkflow(stepChild, number{1})
			if err != nil {
				return err
			}
			_, err = workflow.Select(ctx, child, workflow.PrepareTimer(24*time.Hour))
			return err
		},
		"select": func(ctx workflow.Context) error {
			slow, err := workflow.PrepareActivity(stepSlow, number{1})
			if err != nil {
				return err
			}
			_, err = workflow.Select(ctx, slow, workflow.PrepareTimer(24*time.Hour))
			return err
		},
	}
	for name, wait := range waits {
		t.Run(name, func(t *testing.T) {
			var cause error
			run, registry, err := runStepsWith(t, func(ctx workflow.Context, _ number) (string, error) {
				cause = wait(ctx)
				if _, err := workflow.CallActivity(ctx, stepUndo, word{"all"}); err != nil {
					return "", err
				}
				return "", cause
			}, func(registry *worker.Registry) error {
				return errors.Join(declareSignal(registry, stepDecision),
					worker.RegisterActivity(registry, stepFlaky, func(context.Context, number) (int, error) { return 0, errors.New("not yet") }))
			}, worker.InProcessNeverFinishes(stepSlow), worker.InProcessNeverFinishes(stepChild), worker.InProcessCancellation("withdrawn", time.Hour))
			var cancelled *workflow.CancellationError
			if !errors.As(err, &cancelled) || cancelled.Reason != "withdrawn" {
				t.Fatalf("got %v\n%s", err, kinds(run.History))
			}
			if !strings.Contains(string(run.History), `"WorkflowCancelled"`) || strings.Count(string(run.History), `"activity_type":"test.undo"`) == 0 {
				t.Fatalf("the run didn't clean up: %s", kinds(run.History))
			}
			if err := worker.ReplayExport(t.Context(), registry, run.History); err != nil {
				t.Fatalf("replay: %v\n%s", err, kinds(run.History))
			}
		})
	}
}

// TestInProcessShapes runs combinations of steps, and replays each history.
func TestInProcessShapes(t *testing.T) {
	type inbox struct{ got []string }
	const arriveLimit = 5 * time.Hour
	arrived := func(count int) func(ctx workflow.Context) (workflow.ConditionOptions, func() bool) {
		return func(ctx workflow.Context) (workflow.ConditionOptions, func() bool) {
			box := ctx.Value("inbox").(*inbox)
			return workflow.ConditionOptions{Key: fmt.Sprint("arrived-", count), Revision: "1"}, func() bool { return len(box.got) >= count }
		}
	}
	add := func(value int) func(workflow.Context) (int, error) {
		return func(ctx workflow.Context) (int, error) {
			return workflow.CallActivity(ctx, stepActivity, number{value})
		}
	}
	wait := func(duration time.Duration) func(workflow.Context) (int, error) {
		return func(ctx workflow.Context) (int, error) { return 0, workflow.Sleep(ctx, duration) }
	}
	passed := func(ctx workflow.Context) string { return ctx.Now().Sub(stepStart).String() }
	retry := workflow.ActivityOptions{RetryPolicy: &workflow.ActivityRetryPolicy{MaxAttempts: 3, Backoff: []time.Duration{time.Minute}}}
	choose := func(ctx workflow.Context, members ...workflow.Awaitable) (string, error) {
		selection, err := workflow.Select(ctx, members...)
		if err != nil {
			return "", err
		}
		at := passed(ctx)
		// Later steps show that the history around the race is complete.
		if err := workflow.Sleep(ctx, time.Minute); err != nil {
			return "", err
		}
		value, err := workflow.CallActivity(ctx, stepActivity, number{1})
		return fmt.Sprint(selection.Index(), " ", at, " ", value), err
	}

	for _, test := range []struct {
		name    string
		code    func(workflow.Context, number) (string, error)
		options []worker.InProcessOption
		want    string
	}{
		{"nested groups", func(ctx workflow.Context, _ number) (string, error) {
			values, err := workflow.Parallel(ctx, func(ctx workflow.Context) ([]int, error) {
				return workflow.Parallel(ctx, add(1), wait(time.Hour))
			}, func(ctx workflow.Context) ([]int, error) {
				return workflow.Parallel(ctx, add(2), add(3), add(4))
			})
			return fmt.Sprint(values, " ", passed(ctx)), err
		}, nil, "[[2 0] [3 4 5]] 1h0m0s"},
		{"settled group", func(ctx workflow.Context, _ number) (string, error) {
			outcomes, err := workflow.ParallelSettled(ctx, add(-1), add(2), wait(time.Hour))
			if err != nil {
				return "", err
			}
			return fmt.Sprint(outcomes[0].Err != nil, outcomes[1].Value, " ", passed(ctx)), nil
		}, nil, "true 3 1h0m0s"},
		{"a member retries while a signal arrives", func(ctx workflow.Context, _ number) (string, error) {
			calls, err := workflow.Parallel(ctx, func(ctx workflow.Context) (int, error) {
				return workflow.CallActivityWithOptions(ctx, stepFlaky, number{3}, retry)
			}, wait(time.Second))
			if err != nil {
				return "", err
			}
			at := passed(ctx)
			options, met := arrived(1)(ctx)
			if _, err := workflow.AwaitConditionFor(ctx, arriveLimit, options, met); err != nil {
				return "", err
			}
			return fmt.Sprint(calls, " ", at, " ", ctx.Value("inbox").(*inbox).got), nil
		}, []worker.InProcessOption{worker.InProcessSignal(stepDecision, word{"a"}, 30*time.Second)}, "[3 0] 2m0s [a]"},
		{"conditions in a group", func(ctx workflow.Context, _ number) (string, error) {
			branch := func(count int) func(workflow.Context) (bool, error) {
				return func(ctx workflow.Context) (bool, error) {
					options, met := arrived(count)(ctx)
					return workflow.AwaitConditionFor(ctx, arriveLimit, options, met)
				}
			}
			met, err := workflow.Parallel(ctx, branch(1), branch(3))
			return fmt.Sprint(met, " ", passed(ctx)), err
		}, []worker.InProcessOption{
			worker.InProcessSignal(stepDecision, word{"a"}, time.Minute), worker.InProcessSignal(stepDecision, word{"b"}, 2*time.Minute),
		}, "[true false] 5h0m0s"},
		{"a condition wins against a timer", func(ctx workflow.Context, _ number) (string, error) {
			options, met := arrived(2)(ctx)
			condition, err := workflow.PrepareConditionFor(arriveLimit, options, met)
			if err != nil {
				return "", err
			}
			return choose(ctx, condition, workflow.PrepareTimer(time.Hour))
		}, []worker.InProcessOption{
			worker.InProcessSignal(stepDecision, word{"a"}, time.Minute), worker.InProcessSignal(stepDecision, word{"b"}, 2*time.Minute),
		}, "0 2m0s 2"},
		{"a timer wins against a condition", func(ctx workflow.Context, _ number) (string, error) {
			options, met := arrived(2)(ctx)
			condition, err := workflow.PrepareConditionFor(arriveLimit, options, met)
			if err != nil {
				return "", err
			}
			return choose(ctx, condition, workflow.PrepareTimer(time.Hour))
		}, []worker.InProcessOption{worker.InProcessSignal(stepDecision, word{"a"}, time.Minute)}, "1 1h0m0s 2"},
		{"a condition's timeout ends a race", func(ctx workflow.Context, _ number) (string, error) {
			options, met := arrived(2)(ctx)
			condition, err := workflow.PrepareConditionFor(arriveLimit, options, met)
			if err != nil {
				return "", err
			}
			child, err := workflow.PrepareChildWorkflow(stepSleeper, number{1})
			if err != nil {
				return "", err
			}
			return choose(ctx, condition, child)
		}, nil, "0 5h0m0s 2"},
		{"a condition that lost stays open", func(ctx workflow.Context, _ number) (string, error) {
			options, met := arrived(4)(ctx)
			condition, err := workflow.PrepareConditionFor(arriveLimit, options, met)
			if err != nil {
				return "", err
			}
			result, err := choose(ctx, condition, workflow.PrepareTimer(time.Hour))
			if err != nil {
				return "", err
			}
			options, met = arrived(3)(ctx)
			reached, err := workflow.AwaitConditionFor(ctx, arriveLimit, options, met)
			if err != nil {
				return "", err
			}
			return fmt.Sprint(result, " ", reached), workflow.Sleep(ctx, 10*time.Hour)
		}, []worker.InProcessOption{
			worker.InProcessSignal(stepDecision, word{"a"}, time.Minute), worker.InProcessSignal(stepDecision, word{"b"}, 90*time.Minute),
			worker.InProcessSignal(stepDecision, word{"c"}, 2*time.Hour), worker.InProcessSignal(stepDecision, word{"d"}, 3*time.Hour),
		}, "1 1h0m0s 2 true"},
		{"a group of children wins against a timer", func(ctx workflow.Context, _ number) (string, error) {
			first, err := workflow.PrepareChildWorkflow(stepChild, number{1})
			if err != nil {
				return "", err
			}
			second, err := workflow.PrepareChildWorkflow(stepChild, number{2})
			if err != nil {
				return "", err
			}
			group, err := workflow.PrepareChildGroup(first, second)
			if err != nil {
				return "", err
			}
			return choose(ctx, group, workflow.PrepareTimer(time.Hour))
		}, nil, "0 0s 2"},
		{"a failed activity wins a race", func(ctx workflow.Context, _ number) (string, error) {
			activity, err := workflow.PrepareActivity(stepActivity, number{-1})
			if err != nil {
				return "", err
			}
			return choose(ctx, activity, workflow.PrepareTimer(time.Hour))
		}, nil, "0 0s 2"},
		{"losers are cancelled", func(ctx workflow.Context, _ number) (string, error) {
			activity, err := workflow.PrepareActivity(stepSlow, number{1})
			if err != nil {
				return "", err
			}
			selection, err := workflow.Select(ctx, activity, workflow.PrepareTimer(time.Hour))
			if err != nil {
				return "", err
			}
			if err := selection.CancelLosers(); err != nil {
				return "", err
			}
			value, err := workflow.CallActivity(ctx, stepActivity, number{1})
			return fmt.Sprint(selection.Index(), value), err
		}, nil, "1 2"},
		{"two signals", func(ctx workflow.Context, _ number) (string, error) {
			first, err := workflow.PrepareSignal(stepOther)
			if err != nil {
				return "", err
			}
			second, err := workflow.PrepareSignal(stepLast)
			if err != nil {
				return "", err
			}
			return choose(ctx, first, second)
		}, []worker.InProcessOption{worker.InProcessSignal(stepLast, number{1}, time.Hour)}, "1 1h0m0s 2"},
		{"a signal wins against a group", func(ctx workflow.Context, _ number) (string, error) {
			first, err := workflow.PrepareChildWorkflow(stepSleeper, number{1})
			if err != nil {
				return "", err
			}
			second, err := workflow.PrepareChildWorkflow(stepChild, number{2})
			if err != nil {
				return "", err
			}
			group, err := workflow.PrepareChildGroup(first, second)
			if err != nil {
				return "", err
			}
			signal, err := workflow.PrepareSignal(stepOther)
			if err != nil {
				return "", err
			}
			return choose(ctx, group, signal)
		}, []worker.InProcessOption{worker.InProcessSignal(stepOther, number{1}, time.Hour)}, "1 1h0m0s 2"},
		{"a child that is tried again", func(ctx workflow.Context, _ number) (string, error) {
			value, err := workflow.CallChildWorkflowWithOptions(ctx, stepUnsure, number{3}, workflow.ChildWorkflowOptions{
				RetryPolicy: &workflow.ChildWorkflowRetryPolicy{MaxAttempts: 3, Backoff: []time.Duration{time.Minute}},
			})
			return fmt.Sprint(value, " ", passed(ctx)), err
		}, nil, "3 2m0s"},
		{"a local activity in a group and in a scope", func(ctx workflow.Context, _ number) (string, error) {
			local := func(ctx workflow.Context) (int, error) {
				return workflow.CallLocalActivityWithOptions(ctx, stepFlaky, number{2}, workflow.LocalActivityOptions{RetryPolicy: retry.RetryPolicy})
			}
			values, err := workflow.Parallel(ctx, local, local, wait(time.Second), add(6))
			if err != nil {
				return "", err
			}
			err = workflow.WithCancellationScope(ctx, workflow.CancellationScopeOptions{}, func(ctx workflow.Context, _ *workflow.CancellationScope) error {
				_, err := local(ctx)
				return err
			})
			return fmt.Sprint(values, " ", passed(ctx)), err
		}, nil, "[3 2 0 7] 1m0s"},
		{"a scope", func(ctx workflow.Context, _ number) (string, error) {
			var value int
			err := workflow.WithCancellationScope(ctx, workflow.CancellationScopeOptions{}, func(ctx workflow.Context, _ *workflow.CancellationScope) (err error) {
				value, err = workflow.CallActivity(ctx, stepActivity, number{1})
				return err
			})
			if err != nil {
				return "", err
			}
			next, err := workflow.CallActivity(ctx, stepActivity, number{value})
			return fmt.Sprint(next, " ", passed(ctx)), err
		}, nil, "3 0s"},
	} {
		t.Run(test.name, func(t *testing.T) {
			tries := 0
			options := append([]worker.InProcessOption{
				worker.InProcessChild(stepUnsure, func(_ context.Context, input number) (int, error) {
					if tries++; tries < input.N {
						return 0, errors.New("not yet")
					}
					return tries, nil
				}),
				worker.InProcessChild(stepChild, double), worker.InProcessNeverFinishes(stepSlow), worker.InProcessNeverFinishes(stepSleeper),
			}, test.options...)
			calls := 0
			run, registry, err := runStepsWith(t, func(ctx workflow.Context, input number) (string, error) {
				return test.code(workflow.WithValue(ctx, "inbox", &inbox{}), input)
			}, func(registry *worker.Registry) error {
				return errors.Join(declareSignal(registry, stepOther), declareSignal(registry, stepLast), worker.RegisterSignal(registry, stepFlow, stepDecision, func(ctx workflow.Context, value word) error {
					box := ctx.Value("inbox").(*inbox)
					box.got = append(box.got, value.Text)
					return nil
				}), worker.RegisterActivity(registry, stepFlaky, func(_ context.Context, input number) (int, error) {
					if calls++; calls < input.N {
						return 0, errors.New("not yet")
					}
					return calls, nil
				}))
			}, options...)
			wantResult(t, run, err, test.want)
			if err := worker.ReplayExport(t.Context(), registry, run.History); err != nil {
				t.Fatalf("replay: %v\n%s", err, kinds(run.History))
			}
		})
	}
}

func TestInProcessScopeCancellationNeedsAServer(t *testing.T) {
	run, _, err := runStepsWith(t, func(ctx workflow.Context, _ number) (string, error) {
		return "", workflow.WithCancellationScope(ctx, workflow.CancellationScopeOptions{}, func(ctx workflow.Context, _ *workflow.CancellationScope) error {
			return workflow.Sleep(ctx, 24*time.Hour)
		})
	}, nil, worker.InProcessCancellation("withdrawn", time.Hour))
	if err == nil || !strings.Contains(err.Error(), "workflowtest") {
		t.Fatalf("got %v\n%s", err, kinds(run.History))
	}
}

func TestInProcessCancelledRunKeepsItsResult(t *testing.T) {
	run, registry, err := runStepsWith(t, func(ctx workflow.Context, _ number) (string, error) {
		if err := workflow.Sleep(ctx, 24*time.Hour); err == nil {
			return "", errors.New("the wait ended")
		}
		return "stopped", nil
	}, nil, worker.InProcessCancellation("withdrawn", time.Hour))
	wantResult(t, run, err, "stopped")
	if !strings.Contains(kinds(run.History), "WorkflowCancelled") {
		t.Fatal(kinds(run.History))
	}
	if err := worker.ReplayExport(t.Context(), registry, run.History); err != nil {
		t.Fatal(err)
	}
}

// A cleanup that fails is recorded with its error, also when the workflow joins
// it with the cancellation. A replay also accepts how later Servers may call the
// end of a cancelled run.
func TestInProcessCleanupThatFails(t *testing.T) {
	refused := &dw.ApplicationError{Type: "RefundRefused", Message: "the card is closed", NonRetryable: true}
	for name, test := range map[string]struct {
		end     func(cancelled error) error
		outcome string
	}{
		"returns the failure": {func(error) error { return refused }, "failed"},
		"joins both":          {func(cancelled error) error { return errors.Join(cancelled, refused) }, "failed"},
		"fails to compensate": {func(cancelled error) error {
			return &workflow.SagaCompensationError{Cause: cancelled, Failures: []workflow.SagaCompensationFailure{{Name: "payment", RegistrationOrder: 1, Err: refused}}}
		}, "failed"},
		"wraps the cancellation":   {func(cancelled error) error { return fmt.Errorf("order 42: %w", cancelled) }, "completed"},
		"returns the cancellation": {func(cancelled error) error { return cancelled }, "completed"},
	} {
		t.Run(name, func(t *testing.T) {
			run, registry, err := runStepsWith(t, func(ctx workflow.Context, _ number) (string, error) {
				return "", test.end(workflow.Sleep(ctx, 24*time.Hour))
			}, nil, worker.InProcessCancellation("withdrawn", time.Hour))
			if failed := errors.Is(err, refused) || strings.Contains(fmt.Sprint(err), refused.Message); failed != (test.outcome == "failed") {
				t.Fatalf("got %v", err)
			}
			outcome := `"outcome":"` + test.outcome + `"`
			if strings.Count(string(run.History), outcome) != 1 || strings.Contains(string(run.History), "RefundRefused: the card is closed") != (test.outcome == "failed") {
				t.Fatalf("the run ended with %v\n%s", err, run.History)
			}
			for _, recorded := range []string{test.outcome, "deadline_expired", "something_new"} {
				if err := worker.ReplayExport(t.Context(), registry, []byte(strings.Replace(string(run.History), outcome, `"outcome":"`+recorded+`"`, 1))); err != nil {
					t.Errorf("the replay of the outcome %s failed: %v", recorded, err)
				}
			}
			other := map[string]string{"completed": "failed", "failed": "completed"}[test.outcome]
			err = worker.ReplayExport(t.Context(), registry, []byte(strings.Replace(string(run.History), outcome, `"outcome":"`+other+`"`, 1)))
			if err == nil {
				t.Errorf("the replay accepted the outcome %s", other)
			}
		})
	}
}

// A shielded scope ends before the run's cancellation reaches the workflow.
func TestInProcessShieldedScope(t *testing.T) {
	var charged int
	run, registry, err := runStepsWith(t, func(ctx workflow.Context, _ number) (string, error) {
		err := workflow.WithCancellationScope(ctx, workflow.CancellationScopeOptions{Shielded: true}, func(ctx workflow.Context, _ *workflow.CancellationScope) (err error) {
			if err := workflow.Sleep(ctx, 65*time.Minute); err != nil {
				return err
			}
			charged, err = workflow.CallActivity(ctx, stepActivity, number{1})
			return err
		})
		if err != nil {
			return "", err
		}
		return "", workflow.Sleep(ctx, time.Hour)
	}, nil, worker.InProcessCancellation("withdrawn", time.Hour))
	var cancelled *workflow.CancellationError
	if !errors.As(err, &cancelled) || charged != 2 {
		t.Fatalf("got %v and %d\n%s", err, charged, kinds(run.History))
	}
	if err := worker.ReplayExport(t.Context(), registry, run.History); err != nil {
		t.Fatalf("replay: %v\n%s", err, kinds(run.History))
	}
}

func TestInProcessCleanupThatTakesTooLong(t *testing.T) {
	_, _, err := runStepsWith(t, func(ctx workflow.Context, _ number) (string, error) {
		_ = workflow.Sleep(ctx, 24*time.Hour)
		return "", workflow.Sleep(ctx, time.Hour)
	}, nil, worker.InProcessCancellation("withdrawn", time.Minute))
	if err == nil || !strings.Contains(err.Error(), "cleanup didn't end") {
		t.Fatalf("got %v", err)
	}
}
