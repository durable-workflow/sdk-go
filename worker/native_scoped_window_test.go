package worker

import (
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/workflow"
)

// The workflow that recorded the Native 3.67.0 scoped outcome window
// exports in testdata (#426). See testdata/README.md.

type windowInput struct {
	Case string
	Wait int
}

var (
	windowWorkflow = dw.Workflow[windowInput, string]("window426.scoped")
	windowChild    = dw.Workflow[windowInput, string]("window426.child")
	windowEcho     = dw.Activity[windowInput, string]("window426.echo")
	windowCancel   = dw.Update[windowInput, string]("cancel-scope")
	windowGo       = dw.Signal[windowInput]("go")
)

type windowState struct{ ready bool }

type windowStateKey struct{}

// windowChildPolicies are the child cases of windowScoped and their
// cancellation policies.
var windowChildPolicies = map[string]workflow.ChildCancellationPolicy{
	"child":         workflow.ChildCancellationTryCancel,
	"child-abandon": workflow.ChildCancellationAbandon,
	"child-wait":    workflow.ChildCancellationWaitForCompletion,
}

// windowCases are the recorded runs of windowScoped, with the event that
// records the scoped member's outcome inside the window.
var windowCases = map[string]string{
	"timer":             "TimerFired",
	"condition-timeout": "TimerFired",
	"child":             "ChildRunCompleted",
	"child-abandon":     "ChildRunCompleted",
	"child-wait":        "ChildRunCompleted",
	"signal":            "SignalReceived",
	"condition-signal":  "SignalReceived",
}

// windowScoped awaits one member in a cancellation scope, which the
// cancel-scope update cancels while the member is open: a three-second
// timer, a condition wait with a three-second timeout, a child that sleeps
// four seconds under each child cancellation policy, a go signal wait, or a
// condition wait that a go signal satisfies. The recorder held the worker's
// deliver call until the member's outcome was recorded, so the outcome lands
// between the update's scope cancellation request and the scope's delivery.
// An echo activity follows outside the scope.
func windowScoped(ctx workflow.Context, in windowInput) (string, error) {
	state := &windowState{}
	ctx = workflow.WithValue(ctx, windowStateKey{}, state)
	var got string
	err := workflow.WithCancellationScope(ctx, workflow.CancellationScopeOptions{}, func(ctx workflow.Context, _ *workflow.CancellationScope) error {
		switch in.Case {
		case "timer":
			if err := workflow.Sleep(ctx, 3*time.Second); err != nil {
				return err
			}
			got = "fired"
			return nil
		case "condition-timeout":
			satisfied, err := workflow.AwaitCondition(ctx, workflow.ConditionOptions{Key: "never", Revision: "v1", Timeout: 3 * time.Second},
				func() bool { return false })
			got = fmt.Sprintf("satisfied=%t", satisfied)
			return err
		case "signal":
			signal, err := workflow.AwaitSignal(ctx, windowGo)
			got = "signal " + signal.Case
			return err
		case "condition-signal":
			satisfied, err := workflow.AwaitCondition(ctx, workflow.ConditionOptions{Key: "ready", Revision: "v1"},
				func() bool { return state.ready })
			got = fmt.Sprintf("satisfied=%t", satisfied)
			return err
		}
		policy, ok := windowChildPolicies[in.Case]
		if !ok {
			return fmt.Errorf("unknown case %q", in.Case)
		}
		var err error
		got, err = workflow.CallChildWorkflowWithOptions(ctx, windowChild, windowInput{Case: in.Case, Wait: 4},
			workflow.ChildWorkflowOptions{CancellationPolicy: policy})
		return err
	})
	outcome := "got=" + got
	var cancelled *workflow.CancellationError
	if errors.As(err, &cancelled) {
		outcome = "cancelled reason=" + cancelled.Reason
	} else if err != nil {
		return "", err
	}
	after, err := workflow.CallActivity(ctx, windowEcho, windowInput{Case: "after"})
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%s %s after=%s", in.Case, outcome, after), nil
}

func windowChildBody(ctx workflow.Context, in windowInput) (string, error) {
	if err := workflow.Sleep(ctx, time.Duration(in.Wait)*time.Second); err != nil {
		return "", err
	}
	return "child " + in.Case, nil
}

func windowRegistry(t *testing.T, body func(workflow.Context, windowInput) (string, error)) *Registry {
	t.Helper()
	var registry Registry
	if err := RegisterWorkflow(&registry, windowWorkflow, body); err != nil {
		t.Fatal(err)
	}
	if err := RegisterWorkflow(&registry, windowChild, windowChildBody); err != nil {
		t.Fatal(err)
	}
	if err := RegisterSignal(&registry, windowWorkflow, windowGo, func(ctx workflow.Context, _ windowInput) error {
		ctx.Value(windowStateKey{}).(*windowState).ready = true
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := RegisterUpdate(&registry, windowWorkflow, windowCancel, func(ctx workflow.Context, in windowInput) (string, error) {
		scope := workflow.CurrentCancellationScope(ctx)
		if scope == nil {
			return "", errors.New("no scope is waiting")
		}
		return "requested", scope.Cancel(ctx, workflow.ScopeCancelOptions{Reason: in.Case})
	}); err != nil {
		t.Fatal(err)
	}
	return &registry
}

// windowSequence is the sequence of the first event of a kind in an export.
func windowSequence(t *testing.T, events []map[string]any, kind string) int {
	t.Helper()
	matched := exportEventsOf(events, kind)
	if len(matched) == 0 {
		t.Fatalf("the export records no %s", kind)
	}
	return int(exportNumber(matched[0]["sequence"]))
}

// Native 3.67.0 records a scoped member's outcome after an update handler's
// scope cancellation request and before the scope's delivery (#426). Each
// await returns the scope's cancellation, which the recorded result
// confirms, and the workflow continues outside the scope.
func TestNative367ScopedOutcomeWindowExportsReplay(t *testing.T) {
	for name, outcome := range windowCases {
		t.Run(name, func(t *testing.T) {
			export := native367Export(t, "scope-window-"+name)
			if err := ReplayExport(t.Context(), windowRegistry(t, windowScoped), export); err != nil {
				t.Fatalf("replay: %v", err)
			}
			events := exportEvents(t, export)
			requested := windowSequence(t, events, "ScopeCancellationRequested")
			recorded := windowSequence(t, events, outcome)
			delivered := windowSequence(t, events, "CancellationScopeDelivered")
			if requested >= recorded || recorded >= delivered {
				t.Fatalf("request at %d, %s at %d, delivery at %d", requested, outcome, recorded, delivered)
			}
			completed := exportEventsOf(events, "WorkflowCompleted")
			if len(completed) != 1 {
				t.Fatal("the run did not complete")
			}
		})
	}
}

// The delivering task of each window export, replayed as a live claim. It
// reads the outcome recorded in the window and still asks to deliver at the
// member. After the delivery it schedules the echo activity.
func TestNative367ScopedOutcomeWindowClaims(t *testing.T) {
	capability := scopeCapability()
	capability.MemberKinds = append(capability.MemberKinds, signalWaitMember, conditionWaitMember)
	for name, outcome := range windowCases {
		t.Run(name, func(t *testing.T) {
			fixture := loadClaimFixture(t, "testdata/native-3.67.0-scope-window-"+name+"-export.json", windowRegistry(t, windowScoped))
			fixture.options.cooperativeCancellation, fixture.options.cancellationScopes = true, capability
			fixture.options.scopeDelivery = true
			events := exportEvents(t, native367Export(t, "scope-window-"+name))
			delivered := windowSequence(t, events, "CancellationScopeDelivered")
			for end := windowSequence(t, events, outcome); end < delivered; end++ {
				delivering := fixture.replay(t, end, nil)
				if intent := delivering.scopeIntent; delivering.err != nil || intent == nil || intent.route != "deliver" ||
					intent.boundary.Operation != 2 {
					t.Fatalf("through %s at %d: %+v (%v)", fixture.history[end-1].Kind, end, delivering, delivering.err)
				}
			}
			after := fixture.replay(t, delivered, nil)
			if after.err != nil || after.command == nil || after.command.Type != "schedule_activity" ||
				after.command.ActivityType != windowEcho.Name() || after.command.Sequence != 4 {
				t.Fatalf("after the delivery: %+v (%v)", after, after.err)
			}
		})
	}
}

// An outcome in the window must name the open member. Replay refuses one
// moved to the scope's opening or to the update's request step.
func TestNative367ScopedOutcomeWindowRefusesAnotherSequence(t *testing.T) {
	for name, outcome := range windowCases {
		if outcome == "SignalReceived" {
			continue // a receipt names its wait, not a sequence
		}
		for _, sequence := range []string{"1", "3"} {
			t.Run(name+" at "+sequence, func(t *testing.T) {
				changed := editScopeExport(t, native367Export(t, "scope-window-"+name), func(body map[string]any) {
					editEvent(body, outcome, func(payload map[string]any) { payload["sequence"] = json.Number(sequence) })
				})
				err := ReplayExport(t.Context(), windowRegistry(t, windowScoped), changed)
				if err == nil {
					t.Fatal("replay accepted the moved outcome")
				}
				t.Log(err)
			})
		}
	}
}
