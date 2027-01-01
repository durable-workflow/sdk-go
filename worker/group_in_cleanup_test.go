package worker

import (
	"context"
	"errors"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/client"
	"go.durable-workflow.com/sdk/workflow"
)

// The run's cancellation arrives before a group starts, and the cleanup runs a
// group of its own. One member fails, the workflow goes on, and the run ends
// while the other member still runs. The cleanup's group has the places that
// the first one would have had.
var (
	groupCleanupFlow = dw.Workflow[dw.Unit, string]("group-in-cleanup")
	groupCleanupStep = dw.Activity[aroundStep, string]("member")
)

func groupCleanupWorkflow(ctx workflow.Context, _ dw.Unit) (string, error) {
	group := func(ctx workflow.Context, first, second string) error {
		member := func(what string) func(workflow.Context) (string, error) {
			return func(ctx workflow.Context) (string, error) {
				return workflow.CallActivityWithOptions(ctx, groupCleanupStep, aroundStep{what},
					workflow.ActivityOptions{RetryPolicy: &workflow.ActivityRetryPolicy{MaxAttempts: 1}})
			}
		}
		_, err := workflow.Parallel(ctx, member(first), member(second))
		return err
	}
	if err := aroundScope(ctx, true, func(ctx workflow.Context, _ *workflow.CancellationScope) error {
		return workflow.Sleep(ctx, 2*time.Second)
	}); err != nil {
		return "", err
	}
	cancelled := group(ctx, "never", "never")
	if _, found := errors.AsType[*workflow.CancellationError](cancelled); !found {
		return "", errors.New("the group took no cancellation")
	}
	if err := group(ctx, "runs", "fails"); err == nil {
		return "", errors.New("the cleanup's group didn't fail")
	}
	return "", cancelled
}

func groupCleanupRegistry(t *testing.T) *Registry {
	t.Helper()
	var registry Registry
	if err := errors.Join(
		RegisterWorkflow(&registry, groupCleanupFlow, groupCleanupWorkflow),
		RegisterActivity(&registry, groupCleanupStep, func(ctx context.Context, in aroundStep) (string, error) {
			if in.What == "fails" {
				time.Sleep(300 * time.Millisecond) // the other one has started by then
				return "", errors.New("it failed")
			}
			select {
			case <-ctx.Done():
			case <-time.After(20 * time.Second):
			}
			return "", ctx.Err()
		}),
	); err != nil {
		t.Fatal(err)
	}
	return &registry
}

func groupCleanupStories(add func(name string, start, drive func(*recording), ends string)) {
	add("group-in-cleanup", recordStart(groupCleanupFlow, dw.Unit{}), func(r *recording) {
		r.until("TimerScheduled")
		if _, err := r.handle.Cancel(r.ctx, client.CancelOptions{Reason: "stop"}); err != nil {
			r.t.Fatal(err)
		}
	}, "ActivityCancellationAcknowledged")
}

func TestARunEndsWhileAGroupOfItsCleanupStillRuns(t *testing.T) {
	if err := ReplayExport(t.Context(), groupCleanupRegistry(t), recordedExport(t, "group-in-cleanup")); err != nil {
		t.Fatal(err)
	}
}
