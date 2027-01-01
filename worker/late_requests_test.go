package worker

import (
	"errors"
	"slices"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/client"
	"go.durable-workflow.com/sdk/workflow"
)

// TestRecordHistories records two runs that end by themselves. One has an update
// without an answer, and gets another one after its end. For the other, a
// cancellation is requested in a shielded scope, and the workflow never gets it.
var (
	lateUpdateFlow = dw.Workflow[aroundStep, string]("late-update")
	lateUpdateNote = dw.Update[aroundStep, string]("note")
)

func lateUpdateRegistry(t *testing.T) *Registry {
	t.Helper()
	var registry Registry
	if err := errors.Join(
		RegisterWorkflow(&registry, lateUpdateFlow, func(ctx workflow.Context, in aroundStep) (string, error) {
			if in.What != "shielded" {
				return "done", workflow.Sleep(ctx, 2*time.Second)
			}
			return "done", workflow.WithCancellationScope(ctx, workflow.CancellationScopeOptions{Shielded: true}, func(ctx workflow.Context, _ *workflow.CancellationScope) error {
				if err := workflow.Sleep(ctx, 2*time.Second); err != nil {
					return err
				}
				return workflow.Sleep(ctx, time.Second)
			})
		}),
		RegisterUpdate(&registry, lateUpdateFlow, lateUpdateNote, func(_ workflow.Context, in aroundStep) (string, error) { return in.What, nil }),
	); err != nil {
		t.Fatal(err)
	}
	return &registry
}

func lateUpdates(r *recording) {
	r.until("TimerScheduled")
	r.gate.close("/complete")
	r.until("TimerFired")
	recordUpdate(r, lateUpdateNote, aroundStep{"before the end"})
	r.until("UpdateAccepted")
	r.gate.release()
	r.until("WorkflowCompleted")
	if _, err := client.StartUpdate(r.ctx, r.handle, lateUpdateNote, aroundStep{"after the end"}, client.UpdateOptions{}); err == nil {
		r.t.Fatal("a closed run took an update")
	}
}

func lateCancellation(r *recording) {
	r.until("TimerScheduled")
	if _, err := r.handle.Cancel(r.ctx, client.CancelOptions{Reason: "stop"}); err != nil {
		r.t.Fatal(err)
	}
}

func TestReplayEndsBeforeTheAnswersOfLateUpdates(t *testing.T) {
	export := recordedExport(t, "late-update")
	kinds := exportKinds(t, export)
	if end := kinds[slices.Index(kinds, "WorkflowCompleted"):]; !slices.Contains(end, "UpdateCompleted") || end[len(end)-1] != "UpdateRejected" {
		t.Fatalf("the run ended with %v", end)
	}
	if err := ReplayExport(t.Context(), lateUpdateRegistry(t), export); err != nil {
		t.Error(err)
	}
}

func TestARunThatEndedBeforeItsCancellationReplays(t *testing.T) {
	export := recordedExport(t, "late-cancellation")
	kinds := exportKinds(t, export)
	if request := slices.Index(kinds, "CooperativeCancellationRequested"); request < 0 || slices.Contains(kinds, "CooperativeCancellationDelivered") ||
		!slices.Contains(kinds[request:], "TimerScheduled") || kinds[len(kinds)-1] != "WorkflowCompleted" {
		t.Fatalf("history = %v", kinds)
	}
	if err := ReplayExport(t.Context(), lateUpdateRegistry(t), export); err != nil {
		t.Error(err)
	}
}
