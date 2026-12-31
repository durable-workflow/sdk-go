package worker_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/worker"
	"go.durable-workflow.com/sdk/workflow"
)

type anything struct {
	Value any `json:"value"`
}

// A value that no payload can hold is a mistake in the code. The run waits for
// corrected code, whatever the workflow does with the error.
func TestAValueThatCantBeEncodedFailsTheTask(t *testing.T) {
	var (
		activity = dw.Activity[anything, int]("test.anything")
		child    = dw.Workflow[anything, int]("test.any-child")
		service  = dw.ServiceOperation[anything, int]("pay", "invoices", "create")
		bad      = anything{func() {}}
	)
	for name, step := range map[string]func(workflow.Context) error{
		"activity":       func(ctx workflow.Context) error { _, err := workflow.CallActivity(ctx, activity, bad); return err },
		"local activity": func(ctx workflow.Context) error { _, err := workflow.CallLocalActivity(ctx, activity, bad); return err },
		"child":          func(ctx workflow.Context) error { _, err := workflow.CallChildWorkflow(ctx, child, bad); return err },
		"side effect": func(ctx workflow.Context) error {
			_, err := workflow.SideEffect(ctx, func() (anything, error) { return bad, nil })
			return err
		},
		"signal": func(ctx workflow.Context) error {
			return workflow.SignalExternalWorkflow(ctx, "other", "", dw.Signal[anything]("note"), bad)
		},
		"service operation": func(ctx workflow.Context) error {
			_, err := workflow.CallServiceOperation(ctx, service, bad, workflow.ServiceOperationOptions{})
			return err
		},
		"continue as new": func(ctx workflow.Context) error { return workflow.ContinueAsNew(ctx, bad) },
		"stream": func(ctx workflow.Context) error {
			return workflow.AppendStream(ctx, "news", workflow.StreamItem{Payload: bad})
		},
		"memo": func(ctx workflow.Context) error { return workflow.UpsertMemo(ctx, map[string]any{"note": func() {}}) },
		"future": func(ctx workflow.Context) error {
			future, err := workflow.PrepareActivity(activity, bad)
			if err != nil {
				return err
			}
			_, err = future.Get(ctx)
			return err
		},
		"group": func(ctx workflow.Context) error {
			fine, err := workflow.PrepareActivity(activity, anything{1})
			broken, brokenErr := workflow.PrepareActivity(activity, bad)
			if err := errors.Join(err, brokenErr); err != nil {
				return err
			}
			_, err = workflow.All(ctx, fine, broken)
			return err
		},
		"race": func(ctx workflow.Context) error {
			future, err := workflow.PrepareActivity(activity, bad)
			if err != nil {
				return err
			}
			_, err = workflow.Select(ctx, future, workflow.PrepareTimer(time.Hour))
			return err
		},
		"scope": func(ctx workflow.Context) error {
			return workflow.WithCancellationScope(ctx, workflow.CancellationScopeOptions{}, func(ctx workflow.Context, _ *workflow.CancellationScope) error {
				_, err := workflow.CallActivity(ctx, activity, bad)
				return err
			})
		},
	} {
		t.Run(name, func(t *testing.T) {
			wentOn := false
			run, _, err := runStepsWith(t, func(ctx workflow.Context, _ number) (string, error) {
				if _, err := workflow.CallActivity(ctx, stepActivity, number{1}); err != nil {
					return "", err
				}
				_ = step(ctx) // ignored on purpose
				_, _ = workflow.CallActivity(ctx, stepFlaky, number{1})
				return "went on", nil
			}, func(registry *worker.Registry) error {
				return errors.Join(
					worker.RegisterActivity(registry, activity, func(context.Context, anything) (int, error) { return 1, nil }),
					worker.RegisterActivity(registry, stepFlaky, func(context.Context, number) (int, error) { wentOn = true; return 0, nil }),
				)
			})
			if err == nil || !strings.Contains(err.Error(), "unsupported_value_type") {
				t.Fatalf("got %q, %v", run.Result, err)
			}
			if wentOn {
				t.Fatal("the workflow went on after the value that can't be encoded")
			}
		})
	}
}
