package worker

import (
	"encoding/json"
	"errors"
	"testing"
	"time"

	"go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/workflow"
)

type sharedOptionsInput struct {
	N int `json:"n"`
}

// The shared case conformance/continued-runs/changed-options.json of
// durable-workflow/.github, with other options for every step.
func TestSharedRunContinuesWithChangedOptions(t *testing.T) {
	flow := durableworkflow.Workflow[durableworkflow.Unit, string]("shared.changed-options")
	child := durableworkflow.Workflow[sharedOptionsInput, string]("shared.changed-options-child")
	activity := durableworkflow.Activity[sharedOptionsInput, string]("shared.changed-options-activity")
	var registry Registry
	if err := RegisterWorkflow(&registry, flow, func(ctx workflow.Context, _ durableworkflow.Unit) (string, error) {
		if _, err := workflow.CallActivityWithOptions(ctx, activity, sharedOptionsInput{1}, workflow.ActivityOptions{
			TaskQueue: "another-queue", StartToCloseTimeout: 31 * time.Second, ScheduleToCloseTimeout: 2 * time.Minute,
			RetryPolicy:        &workflow.ActivityRetryPolicy{MaxAttempts: 5, Backoff: []time.Duration{time.Second}},
			CancellationPolicy: workflow.ActivityCancellationAbandon,
		}); err != nil {
			return "", err
		}
		if _, err := workflow.CallChildWorkflowWithOptions(ctx, child, sharedOptionsInput{2}, workflow.ChildWorkflowOptions{
			TaskQueue: "another-queue", RunTimeout: 5 * time.Minute,
			ParentClosePolicy: workflow.ParentCloseAbandon, CancellationPolicy: workflow.ChildCancellationAbandon,
		}); err != nil {
			return "", err
		}
		if err := workflow.Sleep(ctx, time.Hour); err != nil {
			return "", err
		}
		return "done", workflow.WithCancellationScope(ctx, workflow.CancellationScopeOptions{},
			func(ctx workflow.Context, _ *workflow.CancellationScope) error { return workflow.Sleep(ctx, time.Hour) })
	}); err != nil {
		t.Fatal(err)
	}
	run := loadRecordedRun(t, "testdata/shared-changed-options.json", &registry)
	for _, open := range []int{3, 6, 9, 12} {
		result := run.replay(t, open)
		if result.err != nil || result.command != nil || len(result.prefix) != 0 || result.scopeIntent != nil {
			t.Errorf("after event %d: %+v (%v)", open, result, result.err)
		}
	}
	result := run.replay(t, 13)
	if result.err != nil || result.command == nil || result.command.Type != "complete_workflow" ||
		result.command.Result.Blob != encodeHistoryValue(t, "done") {
		t.Errorf("all events: %+v (%v)", result, result.err)
	}
}

// The shared case conformance/continued-runs/scope-after-signal.json of
// durable-workflow/.github. Its signal has no argument.
func TestSharedRunContinuesWithAScopeBeforeItsSignal(t *testing.T) {
	flow := durableworkflow.Workflow[durableworkflow.Unit, string]("shared.scope-after-signal")
	proceed := durableworkflow.Signal[durableworkflow.Unit]("go")
	var registry Registry
	if err := errors.Join(
		RegisterWorkflow(&registry, flow, func(ctx workflow.Context, _ durableworkflow.Unit) (string, error) {
			if _, err := workflow.AwaitSignal(ctx, proceed); err != nil {
				return "", err
			}
			return "done", workflow.WithCancellationScope(ctx, workflow.CancellationScopeOptions{},
				func(ctx workflow.Context, _ *workflow.CancellationScope) error {
					return workflow.Sleep(ctx, 5*time.Second)
				})
		}),
		RegisterSignal(&registry, flow, proceed, func(workflow.Context, durableworkflow.Unit) error { return nil }),
	); err != nil {
		t.Fatal(err)
	}
	run := loadRecordedRun(t, "testdata/shared-scope-after-signal.json", &registry)
	if result := run.replay(t, 8); result.err != nil || result.command != nil || len(result.prefix) != 0 || result.scopeIntent != nil {
		t.Errorf("while the timer runs: %+v (%v)", result, result.err)
	}
	result := run.replay(t, 9)
	if result.err != nil || result.command == nil || result.command.Type != "complete_workflow" ||
		result.command.Result.Blob != encodeHistoryValue(t, "done") {
		t.Errorf("all events: %+v (%v)", result, result.err)
	}

	// Server 3.77.0 takes over the run after the worker has opened the scope.
	// It records the signal, without its value, when it hands out the task.
	var applied map[string]any
	if err := json.Unmarshal(run.history[6].Payload, &applied); err != nil {
		t.Fatal(err)
	}
	delete(applied, "value")
	var err error
	if run.history[6].Payload, err = json.Marshal(applied); err != nil {
		t.Fatal(err)
	}
	next := run.replay(t, 7)
	if next.err != nil || next.command == nil || next.command.Type != "start_timer" || next.command.Sequence != 3 {
		t.Errorf("after the signal: %+v (%v)", next, next.err)
	}
}
