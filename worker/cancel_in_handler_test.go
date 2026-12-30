package worker

import (
	"errors"
	"os"
	"testing"
	"time"

	"go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/workflow"
)

type handlerCancelState struct {
	race *workflow.Selection
	open bool
}

type handlerCancelKey struct{}

var (
	handlerCancelFlow   = durableworkflow.Workflow[durableworkflow.Unit, string]("sdk622.flow")
	handlerCancelIdle   = durableworkflow.Activity[durableworkflow.Unit, string]("sdk622.idle")
	handlerCancelUpdate = durableworkflow.Update[durableworkflow.Unit, string]("cancel")
	handlerCancelSignal = durableworkflow.Signal[durableworkflow.Unit]("go")
)

// handlerCancelRegistry holds the workflow of the export: both handlers try to
// cancel the loser of a race, and then the workflow does it.
func handlerCancelRegistry() (*Registry, error) {
	var r Registry
	cancel := func(ctx workflow.Context) (*handlerCancelState, error) {
		state := ctx.Value(handlerCancelKey{}).(*handlerCancelState)
		return state, state.race.CancelLosers()
	}
	return &r, errors.Join(
		RegisterWorkflow(&r, handlerCancelFlow, func(ctx workflow.Context, _ durableworkflow.Unit) (string, error) {
			state := &handlerCancelState{}
			ctx = workflow.WithValue(ctx, handlerCancelKey{}, state)
			idle, err := workflow.PrepareActivityWithOptions(handlerCancelIdle, durableworkflow.Unit{}, workflow.ActivityOptions{TaskQueue: "nobody"})
			if err != nil {
				return "", err
			}
			race, err := workflow.Select(ctx, idle, workflow.PrepareTimer(time.Second))
			if err != nil {
				return "", err
			}
			state.race = &race
			options := workflow.ConditionOptions{Key: "open", Revision: "v1", Timeout: time.Minute}
			if _, err := workflow.AwaitCondition(ctx, options, func() bool { return state.open }); err != nil {
				return "", err
			}
			return "cancelled", race.CancelLosers()
		}),
		RegisterUpdate(&r, handlerCancelFlow, handlerCancelUpdate, func(ctx workflow.Context, _ durableworkflow.Unit) (string, error) {
			_, err := cancel(ctx)
			return "asked", err
		}),
		RegisterSignal(&r, handlerCancelFlow, handlerCancelSignal, func(ctx workflow.Context, _ durableworkflow.Unit) error {
			state, err := cancel(ctx)
			state.open = err != nil
			return nil
		}),
	)
}

func TestCancelLosersInAHandlerIsRefusedAndTheRunGoesOn(t *testing.T) {
	registry, err := handlerCancelRegistry()
	if err != nil {
		t.Fatal(err)
	}
	export, err := os.ReadFile("testdata/native-3.81.0-cancel-losers-in-handlers-export.json")
	if err != nil {
		t.Fatal(err)
	}
	if err := ReplayExport(t.Context(), registry, export); err != nil {
		t.Fatal(err)
	}
}

// The Server records the cancellation before the scope opens. In a completion
// of its own, it would bring the run no next task.
func TestAScopeOpensRightBehindCancelLosers(t *testing.T) {
	export, err := os.ReadFile("testdata/native-3.81.0-cancel-losers-in-handlers-export.json")
	if err != nil {
		t.Fatal(err)
	}
	history, start := exportedStreamHistory(t, export, 6) // up to SelectionResolved
	input, err := avro.Marshal("in")
	if err != nil {
		t.Fatal(err)
	}
	handler := bindHandler(RegistrationSite{}, func(ctx workflow.Context, _ string) (string, error) {
		idle, err := workflow.PrepareActivityWithOptions(handlerCancelIdle, durableworkflow.Unit{}, workflow.ActivityOptions{TaskQueue: "nobody"})
		if err != nil {
			return "", err
		}
		race, err := workflow.Select(ctx, idle, workflow.PrepareTimer(time.Second))
		if err != nil {
			return "", err
		}
		if err := race.CancelLosers(); err != nil {
			return "", err
		}
		return "", workflow.WithCancellationScope(ctx, workflow.CancellationScopeOptions{}, func(workflow.Context, *workflow.CancellationScope) error { return nil })
	})
	result, _ := runWorkflowReplay(t.Context(), history, start, input, handler, replayOptions{})
	intent := result.scopeIntent
	if result.err != nil || intent == nil || intent.route != "open" || intent.start != 3 || intent.sequence != 3 ||
		len(intent.checkpoint) != 1 || intent.checkpoint[0].Type != cancelSelectionCommand {
		t.Fatalf("replay = %+v, %v", result, result.err)
	}
}
