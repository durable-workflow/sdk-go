package worker

import (
	"context"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/workflow"
)

type finishingInput struct {
	Scope bool   `json:"scope"`
	Form  string `json:"form"`
}

type finishingStep struct {
	X int `json:"x"`
}

var (
	finishingWorkflow = dw.Workflow[finishingInput, string]("fixture.cancelled-while-finishing")
	finishingActivity = dw.Activity[finishingStep, string]("fixture.brief")
	finishingStop     = dw.Update[finishingStep, string]("stop")
)

// finishingRegistry has a workflow whose step is cancelled. The step's activity takes a while.
func finishingRegistry(t *testing.T, while time.Duration, sawCancellation *bool) *Registry {
	t.Helper()
	step := func(ctx workflow.Context, input finishingInput) error {
		if input.Form == "race" {
			pending, err := workflow.PrepareActivity(finishingActivity, finishingStep{X: 5})
			if err != nil {
				return err
			}
			_, err = workflow.Select(ctx, pending, workflow.PrepareTimer(600*time.Second))
			return err
		}
		_, err := workflow.CallActivityWithOptions(ctx, finishingActivity, finishingStep{X: 5}, workflow.ActivityOptions{StartToCloseTimeout: time.Minute})
		return err
	}
	var registry Registry
	for _, err := range []error{
		RegisterWorkflow(&registry, finishingWorkflow, func(ctx workflow.Context, input finishingInput) (string, error) {
			var err error
			if input.Scope {
				err = workflow.WithCancellationScope(ctx, workflow.CancellationScopeOptions{}, func(ctx workflow.Context, _ *workflow.CancellationScope) error {
					return step(ctx, input)
				})
			} else {
				err = step(ctx, input)
			}
			var cancelled *workflow.CancellationError
			if !errors.As(err, &cancelled) {
				return "", fmt.Errorf("the step returned %v, want the cancellation", err)
			}
			*sawCancellation = true
			for _, wait := range []time.Duration{8 * time.Second, time.Second} {
				if err := workflow.Sleep(ctx, wait); err != nil {
					return "", err
				}
			}
			return fmt.Sprintf("saw the cancellation, values %q, finished %v", "", false), nil
		}),
		RegisterActivity(&registry, finishingActivity, func(context.Context, finishingStep) (string, error) {
			time.Sleep(while)
			return "", nil
		}),
		RegisterUpdate(&registry, finishingWorkflow, finishingStop, func(ctx workflow.Context, _ finishingStep) (string, error) {
			scope := workflow.CurrentCancellationScope(ctx)
			return scope.ID(), scope.Cancel(ctx, workflow.ScopeCancelOptions{Reason: "stop"})
		}),
	} {
		if err != nil {
			t.Fatal(err)
		}
	}
	return &registry
}

// An activity can finish while the worker delivers a cancellation at it.
// History then lists the result before the delivery, and the workflow saw
// only the cancellation (.github#886).
func TestCancellationDeliveredAsAStepFinishesReplays(t *testing.T) {
	for _, path := range []string{
		"testdata/native-3.73.0-cancelled-while-finishing-run-export.json", "testdata/native-3.73.0-cancelled-while-finishing-race-export.json",
		recordedPath("cancelled-while-finishing-scope-before-preparation"), recordedPath("cancelled-while-finishing-scope-after-preparation"),
	} {
		t.Run(path, func(t *testing.T) {
			sawCancellation := false
			export, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			if err := ReplayExport(t.Context(), finishingRegistry(t, 0, &sawCancellation), export); err != nil {
				t.Fatal(err)
			}
			if !sawCancellation {
				t.Fatal("the workflow never saw the cancellation")
			}
		})
	}
}
