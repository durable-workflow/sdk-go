package worker_test

import (
	"errors"
	"os"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/worker"
	"go.durable-workflow.com/sdk/workflow"
)

// betweenTriesType is the workflow of a run that TestPublishedServerCancelsAnActivityThatNobodyRuns
// recorded on Server 3.84.0. The activity had failed once when the run was cancelled.
const betweenTriesType = "nobody-runs-Z4P2MB3QLPXADXR6N2MZJSDDUD"

var betweenTries = dw.Workflow[struct{}, string](betweenTriesType)

func TestReplayCancelsAnActivityBetweenTwoTries(t *testing.T) {
	history, err := os.ReadFile("../testdata/replay-regressions/cancelled-activity-before-its-next-try.json")
	if err != nil {
		t.Fatal(err)
	}
	type input struct {
		Text string `json:"text"`
	}
	var registry worker.Registry
	if err := worker.RegisterWorkflow(&registry, betweenTries, func(ctx workflow.Context, _ struct{}) (string, error) {
		options := workflow.ActivityOptions{
			CancellationPolicy: workflow.ActivityCancellationWaitForStop, TaskQueue: betweenTriesType + "-activities",
			RetryPolicy: &workflow.ActivityRetryPolicy{MaxAttempts: 3, Backoff: []time.Duration{time.Hour}},
		}
		_, err := workflow.CallActivityWithOptions(ctx, dw.Activity[input, string]("fails"), input{}, options)
		if _, err := workflow.CallActivity(ctx, dw.Activity[input, string]("cleanup"), input{}); err != nil {
			return "", err
		}
		return "", err
	}); err != nil {
		t.Fatal(err)
	}
	if err := worker.ReplayExport(t.Context(), &registry, history); err != nil {
		t.Fatal(err)
	}
}

// TestReplayReportsAMismatchThatTheWorkflowIgnores runs changed workflow code
// that ignores every error on a recorded history. Its task has to fail.
func TestReplayReportsAMismatchThatTheWorkflowIgnores(t *testing.T) {
	history, err := os.ReadFile("../testdata/replay-regressions/cancelled-activity-before-its-next-try.json")
	if err != nil {
		t.Fatal(err)
	}
	fails := dw.Activity[struct{}, string]("fails")
	other := dw.Activity[struct{}, string]("other")
	options := workflow.ConditionOptions{Key: "never", Revision: "v1"}
	steps := map[string]func(workflow.Context){
		"timer":          func(ctx workflow.Context) { _ = workflow.Sleep(ctx, time.Hour) },
		"activity":       func(ctx workflow.Context) { _, _ = workflow.CallActivity(ctx, other, struct{}{}) },
		"side effect":    func(ctx workflow.Context) { _, _ = workflow.SideEffect(ctx, func() (int, error) { return 1, nil }) },
		"condition":      func(ctx workflow.Context) { _, _ = workflow.AwaitCondition(ctx, options, func() bool { return false }) },
		"true condition": func(ctx workflow.Context) { _, _ = workflow.AwaitCondition(ctx, options, func() bool { return true }) },
		"signal":         func(ctx workflow.Context) { _, _ = workflow.AwaitSignal(ctx, dw.Signal[struct{}]("go")) },
		"child": func(ctx workflow.Context) {
			_, _ = workflow.CallChildWorkflow(ctx, dw.Workflow[struct{}, string]("child"), struct{}{})
		},
		"version": func(ctx workflow.Context) { _, _ = workflow.GetVersion(ctx, "change", 1, 2) },
		"group": func(ctx workflow.Context) {
			step := func(ctx workflow.Context) (string, error) { return workflow.CallActivity(ctx, fails, struct{}{}) }
			_, _ = workflow.Parallel(ctx, step, step)
		},
		"race": func(ctx workflow.Context) {
			activity, _ := workflow.PrepareActivity(fails, struct{}{})
			_, _ = workflow.Select(ctx, activity, workflow.PrepareTimer(time.Hour))
		},
		"scope": func(ctx workflow.Context) {
			_ = workflow.WithCancellationScope(ctx, workflow.CancellationScopeOptions{}, func(ctx workflow.Context, _ *workflow.CancellationScope) error {
				return workflow.Sleep(ctx, time.Hour)
			})
		},
	}
	for name, step := range steps {
		t.Run(name, func(t *testing.T) {
			var registry worker.Registry
			wentOn := false
			if err := worker.RegisterWorkflow(&registry, betweenTries, func(ctx workflow.Context, _ struct{}) (string, error) {
				step(ctx)
				_ = workflow.Sleep(ctx, time.Second)
				wentOn = true
				return "", nil
			}); err != nil {
				t.Fatal(err)
			}
			err := worker.ReplayExport(t.Context(), &registry, history)
			if changed := (*worker.ShapeMismatch)(nil); !errors.As(err, &changed) || wentOn {
				t.Fatalf("the replay ended with %v, and the workflow went on: %t", err, wentOn)
			}
		})
	}
}
