package worker

import (
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/workflow"
)

// A worker stops between the two calls that deliver a scope's cancellation, and
// an update cancels the scope around it before the next worker takes over.
// TestRecordHistories records the histories, at a step that isn't scheduled yet
// and at one that is.
var (
	begunFlow   = dw.Workflow[aroundInput, string]("begun")
	begunGo     = dw.Signal[aroundStep]("go")
	begunCancel = dw.Update[aroundStep, string]("cancel")
)

type begunKey struct{}

type begunState struct{ inner, outer *workflow.CancellationScope }

func begunWorkflow(ctx workflow.Context, input aroundInput) (string, error) {
	state := &begunState{}
	ctx = workflow.WithValue(ctx, begunKey{}, state)
	var seen [2]string
	see := func(at int, err error) error {
		if _, cancelled := errors.AsType[*workflow.CancellationError](err); !cancelled {
			return fmt.Errorf("scope %d wasn't cancelled: %w", at, err)
		}
		seen[at] = "cancelled"
		return nil
	}
	err := aroundScope(ctx, false, func(ctx workflow.Context, outer *workflow.CancellationScope) error {
		state.outer = outer
		err := aroundScope(ctx, false, func(ctx workflow.Context, inner *workflow.CancellationScope) error {
			state.inner = inner
			if input.Form == "scheduled" {
				return workflow.Sleep(ctx, aroundLong)
			}
			if _, err := workflow.AwaitSignal(ctx, begunGo); err != nil {
				return err
			}
			if err := inner.Cancel(ctx, workflow.ScopeCancelOptions{Reason: "the workflow"}); err != nil {
				return err
			}
			return workflow.Sleep(ctx, aroundLong)
		})
		if failed := see(0, err); failed != nil {
			return failed
		}
		return workflow.Sleep(ctx, aroundLong)
	})
	if failed := see(1, err); failed != nil {
		return "", failed
	}
	return fmt.Sprint(seen), workflow.Sleep(ctx, time.Second)
}

func begunRegistry(t *testing.T) *Registry {
	t.Helper()
	var registry Registry
	if err := errors.Join(
		RegisterWorkflow(&registry, begunFlow, begunWorkflow),
		RegisterSignal(&registry, begunFlow, begunGo, nil),
		RegisterUpdate(&registry, begunFlow, begunCancel, func(ctx workflow.Context, in aroundStep) (string, error) {
			state := ctx.Value(begunKey{}).(*begunState)
			scope := state.outer
			if in.What == "inner" {
				scope = state.inner
			}
			return in.What, scope.Cancel(ctx, workflow.ScopeCancelOptions{Reason: "an update"})
		}),
	); err != nil {
		t.Fatal(err)
	}
	return &registry
}

func begunStories(add func(name string, start, drive func(*recording), ends string)) {
	for form, begin := range map[string]func(*recording){
		"unscheduled": func(r *recording) {
			r.until("SignalWaitOpened")
			r.gate.refuse("/deliver")
			recordSignal(r, begunGo, aroundStep{"go"})
		},
		"scheduled": func(r *recording) {
			r.until("TimerScheduled")
			r.gate.refuse("/deliver")
			recordUpdate(r, begunCancel, aroundStep{"inner"})
		},
	} {
		add("begun-"+form, recordStart(begunFlow, aroundInput{Form: form}), func(r *recording) {
			begin(r)
			r.until("CancellationScopeDeliveryPrepared")
			recordUpdate(r, begunCancel, aroundStep{"outer"})
			r.until("UpdateAccepted")
			r.gate.release()
		}, "WorkflowCompleted")
	}
}

func TestABegunDeliveryGoesBeforeAnUpdateThatCancelsAnotherScope(t *testing.T) {
	for _, form := range []string{"unscheduled", "scheduled"} {
		t.Run(form, func(t *testing.T) {
			export := recordedExport(t, "begun-"+form)
			if err := ReplayExport(t.Context(), begunRegistry(t), export); err != nil {
				t.Fatal(err)
			}
			kinds := exportKinds(t, export)
			prepared, delivered := slices.Index(kinds, scopePreparedEvent), slices.Index(kinds, scopeDeliveredEvent)
			if applied := slices.Index(kinds[prepared:], "UpdateApplied"); applied < 0 || prepared+applied > delivered {
				t.Errorf("the update didn't come between the two calls: %v", kinds)
			}
		})
	}
}

// At that point, the worker asks for the delivery and sends nothing else. The
// update's answer comes after it.
func TestABegunDeliveryIsFinishedBeforeAnUpdateIsAnswered(t *testing.T) {
	export := recordedExport(t, "begun-unscheduled")
	kinds := exportKinds(t, export)
	history, start := exportedStreamHistory(t, export, slices.Index(kinds, scopeDeliveredEvent))
	input, err := avro.Marshal(aroundInput{Form: "unscheduled"})
	if err != nil {
		t.Fatal(err)
	}
	flow := begunRegistry(t).workflows[begunFlow.Name()]
	result, _ := runWorkflowReplay(t.Context(), history, start, input, flow.main, replayOptions{updateHandlers: flow.updates})
	intent := result.scopeIntent
	if result.err != nil || intent == nil || intent.route != "deliver" || intent.boundary.Operation != 5 || len(intent.checkpoint) != 0 {
		t.Fatalf("intent = %+v, err = %v", intent, result.err)
	}
}
