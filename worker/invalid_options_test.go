package worker

import (
	"strings"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/workflow"
)

// No other try can help with these mistakes. So the workflow gets the error, and a workflow that returns it fails.
func TestAStepWithAnImpossibleOptionIsTheWorkflowsError(t *testing.T) {
	condition := func(options workflow.ConditionOptions) func(workflow.Context) error {
		return func(ctx workflow.Context) error {
			_, err := workflow.AwaitCondition(ctx, options, func() bool { return true })
			return err
		}
	}
	sleep := func(duration time.Duration) func(workflow.Context) error {
		return func(ctx workflow.Context) error { return workflow.Sleep(ctx, duration) }
	}
	race := func(condition workflow.ConditionOptions, duration time.Duration) func(workflow.Context) error {
		return func(ctx workflow.Context) error {
			ready, err := workflow.PrepareCondition(condition, func() bool { return false })
			if err != nil {
				return err
			}
			_, err = workflow.Select(ctx, ready, workflow.PrepareTimer(duration))
			return err
		}
	}
	group := func(step func(workflow.Context) error) func(workflow.Context) error {
		return func(ctx workflow.Context) error {
			branch := func(ctx workflow.Context) (bool, error) { return true, step(ctx) }
			_, err := workflow.Parallel(ctx, func(ctx workflow.Context) (bool, error) { return true, workflow.Sleep(ctx, time.Second) }, branch)
			return err
		}
	}
	external := func(workflowID, runID string) func(workflow.Context) error {
		return func(ctx workflow.Context) error {
			return workflow.SignalExternalWorkflow(ctx, workflowID, runID, dw.Signal[dw.Unit]("go"), dw.Unit{})
		}
	}
	ready := workflow.ConditionOptions{Key: "ready", Revision: "v1"}
	for name, test := range map[string]struct {
		step func(workflow.Context) error
		want string
	}{
		"timer of zero":                         {sleep(0), "timer duration must be whole seconds from 1s, not 0s"},
		"negative timer":                        {sleep(-time.Second), "timer duration must be whole seconds from 1s, not -1s"},
		"timer of a fraction":                   {sleep(1500 * time.Millisecond), "timer duration must be whole seconds from 1s, not 1.5s"},
		"timer in a race":                       {race(ready, 0), "timer duration"},
		"timer in a group":                      {group(sleep(0)), "timer duration"},
		"condition with a negative time":        {condition(workflow.ConditionOptions{Key: "ready", Revision: "v1", Timeout: -time.Second}), "condition timeout must be whole seconds, or 0 for no limit, not -1s"},
		"condition with a fraction":             {condition(workflow.ConditionOptions{Key: "ready", Revision: "v1", Timeout: 1500 * time.Millisecond}), "not 1.5s"},
		"condition key with a space":            {condition(workflow.ConditionOptions{Key: "ready ", Revision: "v1"}), "condition key"},
		"condition key with a zero-width space": {condition(workflow.ConditionOptions{Key: "ready\u200b", Revision: "v1"}), "condition key"},
		"signal to an ID with a space":          {external("order-7 ", ""), "without a space at the start or end"},
		"signal to a run ID with a space":       {external("order-7", "\u200brun"), "without a space at the start or end"},
		"condition without a key":               {condition(workflow.ConditionOptions{Revision: "v1"}), "condition key"},
		"condition without a revision":          {condition(workflow.ConditionOptions{Key: "ready"}), "condition revision"},
		"condition in a race":                   {race(workflow.ConditionOptions{Key: " ready", Revision: "v1"}, time.Second), "condition key"},
		"condition in a group":                  {group(condition(workflow.ConditionOptions{Key: " ready", Revision: "v1"})), "condition key"},
	} {
		t.Run(name, func(t *testing.T) { checkImpossibleStep(t, test.step, test.want) })
	}
}

func checkImpossibleStep(t *testing.T, step func(workflow.Context) error, want string) {
	t.Helper()
	history := []historyEvent{{Sequence: 1, Kind: "StartAccepted"}, {Sequence: 2, Kind: "WorkflowStarted"}}
	run := func(after func(workflow.Context, error) error) replayResult {
		t.Helper()
		result, abandoned := runWorkflowReplay(t.Context(), history, time.Now(), workflowUpdateTestInput(t), bindHandler(RegistrationSite{},
			func(ctx workflow.Context, _ dw.Unit) (string, error) { return "", after(ctx, step(ctx)) }), replayOptions{})
		if abandoned || result.err != nil && !result.workflowReturnedError || len(result.prefix) != 0 {
			t.Fatalf("the task was refused: %+v (%v)", result, result.err)
		}
		return result
	}
	if result := run(func(_ workflow.Context, err error) error { return err }); !result.workflowReturnedError || !strings.Contains(result.err.Error(), want) {
		t.Errorf("the workflow ended with %v", result.err)
	}
	// The workflow may also handle the error. Its next step is then the first one in history.
	result := run(func(ctx workflow.Context, err error) error {
		if err == nil {
			t.Error("the step succeeded")
		}
		return workflow.Sleep(ctx, 7*time.Second)
	})
	if result.command == nil || result.command.Type != "start_timer" || result.command.Sequence != 1 || result.command.DelaySeconds != 7 {
		t.Errorf("the workflow went on with %+v", result.command)
	}
	// If history already has a step here, the mistake came with new code. The run waits for corrected code.
	history = append(history, timerEvent(3, "TimerScheduled", 1, "timer-1", 7, time.Now()))
	result, _ = runWorkflowReplay(t.Context(), history, time.Now(), workflowUpdateTestInput(t), bindHandler(RegistrationSite{},
		func(ctx workflow.Context, _ dw.Unit) (string, error) { return "", step(ctx) }), replayOptions{})
	if result.err == nil || result.workflowReturnedError || result.command != nil {
		t.Errorf("with a recorded step the run ends or goes on: %v, fails the run: %t, command %+v", result.err, result.workflowReturnedError, result.command)
	}
}

// Patched can't return an error, and a workflow that handled one of GetVersion would take another path on replay. So the
// run fails. Where history already has a later step, the workflow's code has changed, and the run must not fail for that.
func TestAChangeIDThatCanNeverBeRecordedEndsTheRun(t *testing.T) {
	version := func(id string, lowest, highest int) func(workflow.Context) {
		return func(ctx workflow.Context) { _, _ = workflow.GetVersion(ctx, id, lowest, highest) }
	}
	patched := func(id string) func(workflow.Context) {
		return func(ctx workflow.Context) { workflow.Patched(ctx, id) }
	}
	open := []historyEvent{{Sequence: 1, Kind: "StartAccepted"}, {Sequence: 2, Kind: "WorkflowStarted"}}
	later := append(open[:2:2], timerEvent(3, "TimerScheduled", 1, "timer-1", 7, time.Now()))
	run := func(history []historyEvent, call func(workflow.Context)) replayResult {
		result, _ := runWorkflowReplay(t.Context(), history, time.Now(), workflowUpdateTestInput(t), bindHandler(RegistrationSite{},
			func(ctx workflow.Context, _ dw.Unit) (string, error) {
				call(ctx)
				return "", workflow.Sleep(ctx, 7*time.Second)
			}), replayOptions{})
		return result
	}
	for name, test := range map[string]struct {
		call func(workflow.Context)
		want string
		goes bool // whether a run whose history has a later step goes on
	}{
		"version with a space":            {version("fix ", 0, 1), "must not be empty or have a space", false},
		"version with a zero-width space": {version("fix\u200b", workflow.DefaultVersion, 1), "must not be empty or have a space", true},
		"version without an ID":           {version("", 0, 1), "must not be empty or have a space", false},
		"version with an empty range":     {version("fix", 2, 1), "version range 2..1", false},
		"patch with a space":              {patched("fix "), "must not be empty or have a space", false},
		"patch with a zero-width space":   {patched("fix\u200b"), "must not be empty or have a space", true},
		"patch without an ID":             {patched(""), "must not be empty or have a space", false},
	} {
		t.Run(name, func(t *testing.T) {
			if result := run(open, test.call); !result.workflowReturnedError || !strings.Contains(result.err.Error(), test.want) {
				t.Errorf("at the end of history: %v, fails the run: %t", result.err, result.workflowReturnedError)
			}
			if result := run(later, test.call); result.workflowReturnedError || (result.err == nil) != test.goes {
				t.Errorf("before a recorded step: %v, fails the run: %t", result.err, result.workflowReturnedError)
			}
		})
	}
}
