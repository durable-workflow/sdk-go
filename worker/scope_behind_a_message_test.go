package worker

import (
	"encoding/json"
	"slices"
	"testing"
	"time"

	"go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/workflow"
)

type scopeBehindInput struct {
	Case string `json:"case"`
}

type scopeBehindKey struct{}

// scopeBehindRegistry holds the workflows of the runs in which the Server
// recorded a scope before the message that the workflow had waited for.
func scopeBehindRegistry(t *testing.T) *Registry {
	t.Helper()
	type state struct{ told bool }
	flow := durableworkflow.Workflow[scopeBehindInput, string]("stuck.flow")
	tell, noted := durableworkflow.Signal[scopeBehindInput]("tell"), durableworkflow.Signal[scopeBehindInput]("noted")
	var registry Registry
	for _, err := range []error{
		RegisterWorkflow(&registry, flow, func(ctx workflow.Context, in scopeBehindInput) (string, error) {
			ctx = workflow.WithValue(ctx, scopeBehindKey{}, &state{})
			told := func() bool { return ctx.Value(scopeBehindKey{}).(*state).told }
			options := func(key string) workflow.ConditionOptions { return workflow.ConditionOptions{Key: key, Revision: "v1"} }
			var err error
			switch in.Case {
			case "signal":
				_, err = workflow.AwaitSignal(ctx, noted)
			case "condition":
				_, err = workflow.AwaitCondition(ctx, options("told"), told)
			case "race-signal":
				first, _ := workflow.PrepareSignal(noted)
				second, _ := workflow.PrepareSignal(tell)
				_, err = workflow.Select(ctx, first, second)
			case "race-condition":
				condition, _ := workflow.PrepareCondition(options("told"), told)
				_, err = workflow.Select(ctx, workflow.PrepareTimer(time.Hour), condition)
			case "group":
				_, err = workflow.Parallel(ctx,
					func(ctx workflow.Context) (bool, error) { return workflow.AwaitCondition(ctx, options("one"), told) },
					func(ctx workflow.Context) (bool, error) { return workflow.AwaitCondition(ctx, options("two"), told) })
			}
			if err != nil {
				return "", err
			}
			return "done", workflow.WithCancellationScope(ctx, workflow.CancellationScopeOptions{}, func(ctx workflow.Context, _ *workflow.CancellationScope) error {
				return workflow.Sleep(ctx, time.Second)
			})
		}),
		RegisterSignal(&registry, flow, tell, func(ctx workflow.Context, _ scopeBehindInput) error {
			ctx.Value(scopeBehindKey{}).(*state).told = true
			return nil
		}),
		RegisterSignal(&registry, flow, noted, func(workflow.Context, scopeBehindInput) error { return nil }),
	} {
		if err != nil {
			t.Fatal(err)
		}
	}
	return &registry
}

// A Server before 3.77.0 records CancellationScopeOpened when a worker opens
// the scope, and the message that the workflow had waited for only when its
// task ends.
func TestReplaysAScopeRecordedBeforeItsMessage(t *testing.T) {
	for _, name := range []string{"signal", "condition", "race-signal", "race-condition", "group"} {
		t.Run(name, func(t *testing.T) {
			run := loadRecordedRun(t, "testdata/native-3.76.0-scope-before-its-message-"+name+"-export.json", scopeBehindRegistry(t))
			fired := slices.IndexFunc(run.history, func(event historyEvent) bool { return event.Kind == "TimerFired" })
			waiting := run.replay(t, fired)
			if waiting.err != nil || waiting.command != nil || len(waiting.prefix) != 0 || waiting.scopeIntent != nil {
				t.Fatalf("while the timer runs: %v (%+v)", waiting.err, waiting)
			}
			ended := run.replay(t, fired+1)
			if ended.err != nil || ended.command == nil || ended.command.Type != "complete_workflow" {
				t.Fatalf("after the timer: %+v (%v)", ended, ended.err)
			}
		})
	}
}

// Server 3.77.0 takes over a run whose worker stopped after it had opened the
// scope. It records the signal when it hands out the task.
func TestReplaysASignalThatANewServerAppliesBehindTheScope(t *testing.T) {
	run := loadRecordedRun(t, "testdata/native-3.76.0-scope-before-its-message-signal-export.json", scopeBehindRegistry(t))
	applied := slices.IndexFunc(run.history, func(event historyEvent) bool { return event.Kind == "SignalApplied" })
	var payload map[string]any
	if err := json.Unmarshal(run.history[applied].Payload, &payload); err != nil {
		t.Fatal(err)
	}
	delete(payload, "value")
	var err error
	if run.history[applied].Payload, err = json.Marshal(payload); err != nil {
		t.Fatal(err)
	}
	next := run.replay(t, applied+1)
	if next.err != nil || next.command == nil || next.command.Type != "start_timer" || next.command.Sequence != 3 {
		t.Fatalf("after the signal: %+v (%v)", next, next.err)
	}
}
