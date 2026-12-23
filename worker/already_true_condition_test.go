package worker

import (
	"errors"
	"os"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/workflow"
)

// A worker before Server 3.77.0 recorded nothing for a condition that was
// already true, alone, in a selection or in a group. The recorded
// cancellation then belongs to the step after it.
func TestACancellationAfterAnAlreadyTrueConditionReplays(t *testing.T) {
	t.Parallel()
	bundle, err := os.ReadFile("../testdata/replay-regressions/cooperative-cancellation.json")
	if err != nil {
		t.Fatal(err)
	}
	options := func(key string) workflow.ConditionOptions { return workflow.ConditionOptions{Key: key, Revision: "v1"} }
	holds := func() bool { return true }
	wait := func(key string) func(workflow.Context) (bool, error) {
		return func(ctx workflow.Context) (bool, error) { return workflow.AwaitCondition(ctx, options(key), holds) }
	}
	for name, passes := range map[string]func(workflow.Context) error{
		"alone": func(ctx workflow.Context) error {
			_, err := wait("alone")(ctx)
			return err
		},
		"selection": func(ctx workflow.Context) error {
			condition, err := workflow.PrepareCondition(options("race"), holds)
			if err != nil {
				return err
			}
			_, err = workflow.Select(ctx, condition, workflow.PrepareTimer(time.Minute))
			return err
		},
		"group": func(ctx workflow.Context) error {
			_, err := workflow.Parallel(ctx, wait("left"), wait("right"))
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			var registry Registry
			if err := RegisterWorkflow(&registry, dw.Workflow[dw.Unit, dw.Unit]("echo"), func(ctx workflow.Context, _ dw.Unit) (dw.Unit, error) {
				if err := passes(ctx); err != nil {
					return dw.Unit{}, err
				}
				var cancelled *workflow.CancellationError
				if _, err := workflow.AwaitSignal(ctx, dw.Signal[struct{ Value int }]("finish")); !errors.As(err, &cancelled) {
					return dw.Unit{}, errors.New("the signal wait missed the cancellation")
				}
				_, err := workflow.SideEffect(ctx, func() (int, error) { return 0, errors.New("the cleanup ran again") })
				return dw.Unit{}, err
			}); err != nil {
				t.Fatal(err)
			}
			if err := ReplayExport(t.Context(), &registry, bundle); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// A condition that is already true in a cancelled scope answers so in the
// first run, where no step can follow it. A replay with later steps gives the
// same answer.
func TestAnAlreadyTrueConditionInACancelledScopeReplays(t *testing.T) {
	t.Parallel()
	registry := scopeWaitRegistry(t, func(ctx workflow.Context, _ scopeWaitInput) (string, error) {
		err := workflow.WithCancellationScope(ctx, workflow.CancellationScopeOptions{}, func(ctx workflow.Context, scope *workflow.CancellationScope) error {
			if err := scope.Cancel(ctx, workflow.ScopeCancelOptions{Reason: "self"}); err != nil {
				return err
			}
			_, cancelled := workflow.AwaitSignal(ctx, scopeWaitApprove)
			ready, err := workflow.AwaitCondition(ctx, workflow.ConditionOptions{Key: "ready", Revision: "v1"}, func() bool { return true })
			if err != nil || !ready {
				return errors.New("the condition didn't hold in the cancelled scope")
			}
			return cancelled
		})
		return scopeWaitAfter(ctx, "self", err)
	})
	if err := ReplayExport(t.Context(), registry, scopeWaitExport(t, "self")); err != nil {
		t.Fatal(err)
	}
}
