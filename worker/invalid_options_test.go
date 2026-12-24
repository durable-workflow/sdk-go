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
	ready := workflow.ConditionOptions{Key: "ready", Revision: "v1"}
	for name, test := range map[string]struct {
		step func(workflow.Context) error
		want string
	}{
		"timer of zero":                  {sleep(0), "timer duration must be whole seconds from 1s, not 0s"},
		"negative timer":                 {sleep(-time.Second), "timer duration must be whole seconds from 1s, not -1s"},
		"timer of a fraction":            {sleep(1500 * time.Millisecond), "timer duration must be whole seconds from 1s, not 1.5s"},
		"timer in a race":                {race(ready, 0), "timer duration"},
		"timer in a group":               {group(sleep(0)), "timer duration"},
		"condition with a negative time": {condition(workflow.ConditionOptions{Key: "ready", Revision: "v1", Timeout: -time.Second}), "condition timeout must be whole seconds, or 0 for no limit, not -1s"},
		"condition with a fraction":      {condition(workflow.ConditionOptions{Key: "ready", Revision: "v1", Timeout: 1500 * time.Millisecond}), "not 1.5s"},
		"condition key with a space":     {condition(workflow.ConditionOptions{Key: "ready ", Revision: "v1"}), "condition key"},
		"condition without a key":        {condition(workflow.ConditionOptions{Revision: "v1"}), "condition key"},
		"condition without a revision":   {condition(workflow.ConditionOptions{Key: "ready"}), "condition revision"},
		"condition in a race":            {race(workflow.ConditionOptions{Key: " ready", Revision: "v1"}, time.Second), "condition key"},
		"condition in a group":           {group(condition(workflow.ConditionOptions{Key: " ready", Revision: "v1"})), "condition key"},
	} {
		t.Run(name, func(t *testing.T) { checkImpossibleStep(t, test.step, test.want) })
	}
}

func checkImpossibleStep(t *testing.T, step func(workflow.Context) error, want string) {
	t.Helper()
	run := func(after func(workflow.Context, error) error) replayResult {
		t.Helper()
		history := []historyEvent{{Sequence: 1, Kind: "StartAccepted"}, {Sequence: 2, Kind: "WorkflowStarted"}}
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
}
