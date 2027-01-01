package worker_test

import (
	"fmt"
	"testing"
	"time"

	"go.durable-workflow.com/sdk/worker"
	"go.durable-workflow.com/sdk/workflow"
)

// The clock after a condition is the start of the workflow task that found it
// true (.github#957).
func TestConditionMovesTheClock(t *testing.T) {
	type state struct{ got int }
	const key = "state"
	signals := func(after ...time.Duration) (options []worker.InProcessOption) {
		for _, at := range after {
			options = append(options, worker.InProcessSignal(stepDecision, word{"yes"}, at))
		}
		return options
	}
	reached := func(ctx workflow.Context, count int) func() bool {
		return func() bool { return ctx.Value(key).(*state).got >= count }
	}
	options := workflow.ConditionOptions{Key: "ready", Revision: "1"}
	wait := func(count int) func(workflow.Context) error {
		return func(ctx workflow.Context) error {
			_, err := workflow.AwaitConditionFor(ctx, 24*time.Hour, options, reached(ctx, count))
			return err
		}
	}
	race := func(count int) func(workflow.Context) error {
		return func(ctx workflow.Context) error {
			ready, err := workflow.PrepareConditionFor(24*time.Hour, options, reached(ctx, count))
			if err != nil {
				return err
			}
			child, err := workflow.PrepareChildWorkflow(stepChild, number{1})
			if err != nil {
				return err
			}
			selection, err := workflow.Select(ctx, ready, child)
			if err == nil && selection.Index() != 0 {
				err = fmt.Errorf("member %d won", selection.Index())
			}
			return err
		}
	}
	group := func(counts ...int) func(workflow.Context) error {
		return func(ctx workflow.Context) error {
			var branches []func(workflow.Context) (bool, error)
			for index, count := range counts {
				branches = append(branches, func(branch workflow.Context) (bool, error) {
					return true, workflow.AwaitCondition(branch, workflow.ConditionOptions{Key: fmt.Sprint("ready-", index), Revision: "1"}, reached(ctx, count))
				})
			}
			_, err := workflow.Parallel(ctx, branches...)
			return err
		}
	}
	for _, test := range []struct {
		name    string
		wait    func(workflow.Context) error
		signals []worker.InProcessOption
		want    time.Duration
	}{
		{"one signal", wait(1), signals(3 * time.Hour), 3 * time.Hour},
		{"the third signal", wait(3), signals(2*time.Hour, 3*time.Hour, 4*time.Hour), 4 * time.Hour},
		{"a signal before the wait", wait(1), signals(time.Minute), time.Hour},
		{"one before and one after", wait(2), signals(time.Minute, 5*time.Hour), 5 * time.Hour},
		{"the timeout", wait(1), nil, 25 * time.Hour},
		{"a race", race(1), signals(3 * time.Hour), 3 * time.Hour},
		{"a race, the second signal", race(2), signals(2*time.Hour, 6*time.Hour), 6 * time.Hour},
		{"a race that is decided", race(1), signals(time.Minute), time.Hour},
		{"a group", group(1, 1), signals(3 * time.Hour), 3 * time.Hour},
		{"a group, the last signal", group(2, 1), signals(2*time.Hour, 7*time.Hour), 7 * time.Hour},
	} {
		t.Run(test.name, func(t *testing.T) {
			code := func(ctx workflow.Context, _ number) (string, error) {
				ctx = workflow.WithValue(ctx, key, &state{})
				if err := workflow.Sleep(ctx, time.Hour); err != nil {
					return "", err
				}
				if err := test.wait(ctx); err != nil {
					return "", err
				}
				after := ctx.Now().Sub(stepStart)
				// A replay that sees another time asks for another timer, and fails.
				if err := workflow.Sleep(ctx, after); err != nil {
					return "", err
				}
				if ctx.Now().Sub(stepStart) < after {
					return "", fmt.Errorf("the clock went back from %s to %s", after, ctx.Now().Sub(stepStart))
				}
				return after.String(), nil
			}
			register := func(registry *worker.Registry) error {
				return worker.RegisterSignal(registry, stepFlow, stepDecision, func(ctx workflow.Context, _ word) error {
					ctx.Value(key).(*state).got++
					return nil
				})
			}
			options := append([]worker.InProcessOption{worker.InProcessNeverFinishes(stepChild)}, test.signals...)
			run, registry, err := runStepsWith(t, code, register, options...)
			wantResult(t, run, err, test.want.String())
			if err := worker.ReplayExport(t.Context(), registry, run.History); err != nil {
				t.Errorf("replay: %v\n%s", err, kinds(run.History))
			}
		})
	}
}
