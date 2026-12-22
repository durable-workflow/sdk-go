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

// An activity can finish while the worker delivers a cancellation at it.
// History then lists the result before the delivery, and the workflow saw
// only the cancellation. The exports are from a Server that recorded the
// events in that order (.github#886).
func TestCancellationDeliveredAsAStepFinishesReplays(t *testing.T) {
	activity := dw.Activity[finishingStep, string]("fixture.brief")
	step := func(ctx workflow.Context, input finishingInput) error {
		if input.Form == "race" {
			pending, err := workflow.PrepareActivity(activity, finishingStep{X: 5})
			if err != nil {
				return err
			}
			_, err = workflow.Select(ctx, pending, workflow.PrepareTimer(600*time.Second))
			return err
		}
		_, err := workflow.CallActivityWithOptions(ctx, activity, finishingStep{X: 5}, workflow.ActivityOptions{StartToCloseTimeout: time.Minute})
		return err
	}
	for _, name := range []string{"run", "race", "scope-before-preparation", "scope-after-preparation"} {
		t.Run(name, func(t *testing.T) {
			sawCancellation := false
			var registry Registry
			ref := dw.Workflow[finishingInput, string]("fixture.cancelled-while-finishing")
			if err := RegisterWorkflow(&registry, ref, func(ctx workflow.Context, input finishingInput) (string, error) {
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
				sawCancellation = true
				for _, wait := range []time.Duration{8 * time.Second, time.Second} {
					if err := workflow.Sleep(ctx, wait); err != nil {
						return "", err
					}
				}
				return fmt.Sprintf("saw the cancellation, values %q, finished %v", "", false), nil
			}); err != nil {
				t.Fatal(err)
			}
			if err := RegisterActivity(&registry, activity, func(context.Context, finishingStep) (string, error) { return "", nil }); err != nil {
				t.Fatal(err)
			}
			if err := RegisterUpdate(&registry, ref, dw.Update[finishingStep, string]("stop"), func(ctx workflow.Context, _ finishingStep) (string, error) {
				scope := workflow.CurrentCancellationScope(ctx)
				return scope.ID(), scope.Cancel(ctx, workflow.ScopeCancelOptions{Reason: "stop"})
			}); err != nil {
				t.Fatal(err)
			}
			export, err := os.ReadFile("testdata/native-3.73.0-cancelled-while-finishing-" + name + "-export.json")
			if err != nil {
				t.Fatal(err)
			}
			if err := ReplayExport(t.Context(), &registry, export); err != nil {
				t.Fatal(err)
			}
			if !sawCancellation {
				t.Fatal("the workflow never saw the cancellation")
			}
		})
	}
}
