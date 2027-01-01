package worker

import (
	"errors"
	"testing"

	"go.durable-workflow.com/sdk/workflow"
)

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
