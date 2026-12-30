package worker

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/client"
	"go.durable-workflow.com/sdk/workflow"
)

// The run is cancelled in a scope, and the code around the scope cleans up
// without a shield (.github#904). TestRecordHistories records the histories.
type aroundInput struct {
	Form string `json:"form"`
}

type aroundStep struct {
	What string `json:"what"`
}

// aroundForm says how a run goes: the call kind of the run's delivery, what the
// workflow sees before its cleanup, and the event after which it is cancelled.
type aroundForm struct {
	call, seen, event string
	count             int
}

const aroundLong = 10 * time.Minute

var (
	aroundFlow  = dw.Workflow[aroundInput, string]("around")
	aroundAfter = dw.Activity[aroundStep, string]("after")
	aroundNever = dw.Activity[aroundStep, string]("never")
	aroundChild = dw.Workflow[aroundStep, string]("waits")
	aroundGo    = dw.Signal[aroundStep]("never")

	aroundForms = map[string]aroundForm{
		"timer":                       {scopeExitKind, "scope, run cancelled", "TimerScheduled", 1},
		"activity":                    {scopeExitKind, "scope, run cancelled", "ActivityScheduled", 1},
		"child":                       {scopeExitKind, "scope, run cancelled", "ChildWorkflowScheduled", 1},
		"condition":                   {scopeExitKind, "scope, run cancelled", "ConditionWaitOpened", 1},
		"signal":                      {scopeExitKind, "scope, run cancelled", "SignalWaitOpened", 1},
		"nested":                      {scopeExitKind, "scope, run cancelled", "TimerScheduled", 1},
		"wrapped":                     {scopeExitKind, "scope, run cancelled", "TimerScheduled", 1},
		"joined":                      {scopeExitKind, "scope, run cancelled", "TimerScheduled", 1},
		"side-effect-before-the-exit": {scopeExitKind, "scope, run cancelled", "TimerScheduled", 1},
		"cleanup-in-both-scopes":      {scopeExitKind, "inner; outer; scope, run cancelled", "TimerScheduled", 1},
		"a-shield-in-the-scope":       {scopeExitKind, "shielded step; scope, run cancelled", "TimerScheduled", 1},
		"a-step-of-an-ended-scope":    {scopeExitKind, "scope, run cancelled", "TimerScheduled", 1},
		"handled-inside":              {"activity", "handled; run, run cancelled", "TimerScheduled", 1},
		"replaced-inside":             {"activity", "another error; run, run cancelled", "TimerScheduled", 1},
		"a-shield-around-the-scope":   {"activity", "whole scope; run, run cancelled", "TimerScheduled", 1},
		"cancelled-by-the-workflow-first": {"activity", "inside; scope, run not cancelled; run, run cancelled",
			"TimerScheduled", 1},
	}
)

func aroundScope(ctx workflow.Context, shielded bool, body func(workflow.Context, *workflow.CancellationScope) error) error {
	return workflow.WithCancellationScope(ctx, workflow.CancellationScopeOptions{Shielded: shielded}, body)
}

func aroundDo(ctx workflow.Context, what string) error {
	_, err := workflow.CallActivity(ctx, aroundAfter, aroundStep{what})
	return err
}

// aroundBody waits in a scope in one of the forms.
func aroundBody(ctx workflow.Context, form string, see func(string)) error {
	shielded := func(ctx workflow.Context, what string) error {
		return aroundScope(ctx, true, func(ctx workflow.Context, _ *workflow.CancellationScope) error {
			defer see(what)
			return aroundDo(ctx, what)
		})
	}
	short := func(ctx workflow.Context, _ *workflow.CancellationScope) error {
		return workflow.Sleep(ctx, 4*time.Second)
	}
	switch form {
	case "a-step-of-an-ended-scope":
		var ended workflow.Context
		if err := aroundScope(ctx, false, func(ctx workflow.Context, _ *workflow.CancellationScope) error { ended = ctx; return nil }); err != nil {
			return err
		}
		return workflow.Sleep(ended, aroundLong)
	case "a-shield-around-the-scope":
		err := aroundScope(ctx, true, func(ctx workflow.Context, _ *workflow.CancellationScope) error { return aroundScope(ctx, false, short) })
		if err == nil {
			see("whole scope")
		}
		return err
	}
	err := aroundScope(ctx, false, func(ctx workflow.Context, scope *workflow.CancellationScope) error {
		switch form {
		case "activity":
			_, err := workflow.CallActivityWithOptions(ctx, aroundNever, aroundStep{}, workflow.ActivityOptions{TaskQueue: "nobody"})
			return err
		case "child":
			_, err := workflow.CallChildWorkflowWithOptions(ctx, aroundChild, aroundStep{}, workflow.ChildWorkflowOptions{TaskQueue: "nobody"})
			return err
		case "condition":
			_, err := workflow.AwaitCondition(ctx, workflow.ConditionOptions{Key: "never", Revision: "v1"}, func() bool { return false })
			return err
		case "signal":
			_, err := workflow.AwaitSignal(ctx, aroundGo)
			return err
		case "nested", "cleanup-in-both-scopes":
			clean := form != "nested"
			err := aroundScope(ctx, false, func(ctx workflow.Context, _ *workflow.CancellationScope) error {
				err := workflow.Sleep(ctx, aroundLong)
				if _, cancelled := errors.AsType[*workflow.CancellationError](err); cancelled && clean {
					if failed := shielded(ctx, "inner"); failed != nil {
						return failed
					}
				}
				return err
			})
			if _, cancelled := errors.AsType[*workflow.CancellationError](err); cancelled && clean {
				if failed := shielded(ctx, "outer"); failed != nil {
					return failed
				}
			}
			return err
		case "a-shield-in-the-scope":
			if err := aroundScope(ctx, true, short); err != nil {
				return err
			}
			if err := shielded(ctx, "shielded step"); err != nil {
				return err
			}
		case "cancelled-by-the-workflow-first":
			if err := scope.Cancel(ctx, workflow.ScopeCancelOptions{Reason: "enough"}); err != nil {
				return err
			}
			err := workflow.Sleep(ctx, aroundLong)
			if _, cancelled := errors.AsType[*workflow.CancellationError](err); !cancelled {
				return err
			}
			// The run is cancelled meanwhile.
			if failed := aroundScope(ctx, true, short); failed != nil {
				return failed
			}
			see("inside")
			return err
		}
		err := workflow.Sleep(ctx, aroundLong)
		if _, cancelled := errors.AsType[*workflow.CancellationError](err); !cancelled {
			return err
		}
		switch form {
		case "wrapped":
			return fmt.Errorf("the order stopped: %w", err)
		case "joined":
			return errors.Join(errors.New("the order stopped"), err)
		case "replaced-inside":
			return errors.New("the order stopped")
		case "handled-inside":
			see("handled")
			return nil
		case "side-effect-before-the-exit":
			if _, failed := workflow.SideEffect(ctx, func() (int, error) { return 1, nil }); failed != nil {
				return failed
			}
		}
		return err
	})
	if err != nil && form == "replaced-inside" && err.Error() == "the order stopped" {
		see("another error")
		return nil
	}
	return err
}

func aroundWorkflow(ctx workflow.Context, input aroundInput, report func(string)) (string, error) {
	var seen []string
	see := func(what string) { seen = append(seen, what) }
	tell := func(cancelled *workflow.CancellationError) {
		kind, not := "run", "not "
		if cancelled.ScopeID != "" {
			kind = "scope"
		}
		if cancelled.RunCancelled {
			not = ""
		}
		see(kind + ", run " + not + "cancelled")
	}
	err := aroundBody(ctx, input.Form, see)
	if err == nil {
		err = aroundDo(ctx, "next")
	}
	cancelled, found := errors.AsType[*workflow.CancellationError](err)
	if !found {
		return "", err
	}
	tell(cancelled)
	if !cancelled.RunCancelled {
		// Only the scope was cancelled. The run's cancellation comes at this step.
		next := aroundDo(ctx, "next")
		cancelled, found := errors.AsType[*workflow.CancellationError](next)
		if !found {
			return "", next
		}
		tell(cancelled)
	}
	report(strings.Join(seen, "; "))
	for _, what := range []string{"released", "told"} {
		if failed := aroundDo(ctx, what); failed != nil {
			return "", failed
		}
	}
	return "", err
}

func aroundRegistry(t *testing.T, report func(string)) *Registry {
	t.Helper()
	var registry Registry
	if err := RegisterWorkflow(&registry, aroundFlow, func(ctx workflow.Context, input aroundInput) (string, error) {
		return aroundWorkflow(ctx, input, report)
	}); err != nil {
		t.Fatal(err)
	}
	if err := RegisterActivity(&registry, aroundAfter, func(_ context.Context, in aroundStep) (string, error) { return in.What, nil }); err != nil {
		t.Fatal(err)
	}
	return &registry
}

func aroundStories(add func(name string, start, drive func(*recording), ends string)) {
	for name, form := range aroundForms {
		add("around-"+name, recordStart(aroundFlow, aroundInput{Form: name}), func(r *recording) {
			r.until(form.event, form.count)
			if _, err := r.handle.Cancel(r.ctx, client.CancelOptions{Reason: "stop"}); err != nil {
				r.t.Fatal(err)
			}
		}, "WorkflowCancelled")
	}
}

func TestCleanupAroundACancelledScopeNeedsNoShield(t *testing.T) {
	for name, form := range aroundForms {
		t.Run(name, func(t *testing.T) {
			seen := ""
			registry := aroundRegistry(t, func(what string) { seen = what })
			export := recordedExport(t, "around-"+name)
			if err := ReplayExport(t.Context(), registry, export); err != nil {
				t.Fatal(err)
			}
			if seen != form.seen {
				t.Errorf("the workflow saw %q, want %q", seen, form.seen)
			}
			if kinds := exportKinds(t, export); kinds[len(kinds)-1] != "WorkflowCancelled" || slices.Index(kinds, "ActivityCompleted") < 0 {
				t.Errorf("the run didn't end as cancelled after its cleanup: %v", kinds)
			}
			// The same history with the delivery at another kind of call.
			call := ""
			other := editPortableEvents(t, export, func(events []map[string]any) {
				for _, event := range events {
					if event["type"] != "CooperativeCancellationDelivered" {
						continue
					}
					payload := event["payload"].(map[string]any)
					call = payload["call_kind"].(string)
					payload["call_kind"] = scopeExitKind
					if call == scopeExitKind {
						payload["call_kind"] = "timer"
					}
				}
			})
			if call != form.call {
				t.Errorf("the run's cancellation was delivered at %q, want %q", call, form.call)
			}
			if err := ReplayExport(t.Context(), registry, other); err == nil {
				t.Error("a delivery at another kind of call replayed")
			}
		})
	}
}
