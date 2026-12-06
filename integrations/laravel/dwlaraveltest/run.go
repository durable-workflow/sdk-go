package dwlaraveltest

import (
	"context"
	"reflect"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/integrations/laravel/internal/testclient"
	"go.durable-workflow.com/sdk/worker"
	laravel "go.laravel.com"
)

// RunOption configures a single in-process workflow test registry.
type RunOption func(*worker.Registry) error

// WithActivity registers a handler for an activity the app leaves unregistered.
// The handler receives the app's test context, just like app-registered activities.
func WithActivity[In, Out any](ref dw.ActivityRef[In, Out], handler func(context.Context, In) (Out, error)) RunOption {
	return func(registry *worker.Registry) error {
		return worker.RegisterActivity(registry, ref, handler)
	}
}

// WorkflowRun exposes the result, portable history, and any error from the
// worker's in-process execution.
type WorkflowRun[Out any] struct {
	worker.InProcessRun[Out]
	Err error
	t   testing.TB
}

// Run executes an app-registered workflow using a fresh registry and the
// worker's virtual clock, which begins at the Unix epoch. The app must be
// created with APP_ENV=testing. Default-option activities and sequential
// timers are supported. The worker reports unsupported commands as errors.
func Run[In, Out any](t testing.TB, app interface{ Context() context.Context }, ref dw.WorkflowRef[In, Out], input In, options ...RunOption) *WorkflowRun[Out] {
	t.Helper()
	ctx := app.Context()
	slot := laravel.ServicesOf[*testclient.Slot](ctx)
	if !slot.Allowed {
		t.Fatal("dwlaraveltest: Run requires APP_ENV=testing")
	}
	registry, err := slot.Registry()
	if err != nil {
		t.Fatalf("dwlaraveltest: create workflow registry: %v", err)
	}
	for _, option := range options {
		if err := option(registry); err != nil {
			t.Fatalf("dwlaraveltest: configure workflow registry: %v", err)
		}
	}
	result, err := worker.RunWorkflowInProcess(ctx, registry, ref, input, time.Unix(0, 0))
	return &WorkflowRun[Out]{InProcessRun: result, Err: err, t: t}
}

// AssertCompletedWith checks that the workflow completed with the expected result.
func (run *WorkflowRun[Out]) AssertCompletedWith(want Out) *WorkflowRun[Out] {
	run.t.Helper()
	if run.Err != nil {
		run.t.Errorf("dwlaraveltest: expected workflow completion: %v", run.Err)
	} else if !reflect.DeepEqual(run.Result, want) {
		run.t.Errorf("dwlaraveltest: workflow result = %#v, want %#v", run.Result, want)
	}
	return run
}
