package worker

import (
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

// Server 3.76.0 records CancellationScopeOpened when a worker opens the scope,
// and the message that the workflow had waited for only when its task ends. A
// new worker has to continue the run from each point in between.
func TestReplaysAScopeRecordedBeforeItsMessage(t *testing.T) {
	for _, name := range []string{"signal", "condition", "race-signal", "race-condition", "group"} {
		t.Run(name, func(t *testing.T) {
			path := "testdata/native-3.76.0-scope-before-its-message-" + name + "-export.json"
			fixture := loadClaimFixture(t, path, scopeBehindRegistry(t))
			capability := scopeCapability()
			fixture.options.cooperativeCancellation, fixture.options.cancellationScopes = true, capability
			fixture.options.scopeDelivery, fixture.options.timerSelection, fixture.options.anchorConditions = true, true, true
			at := func(kind string) int {
				return 1 + slices.IndexFunc(fixture.history, func(event historyEvent) bool { return event.Kind == kind })
			}
			claim := fixture.receipts[at("SignalReceived")]
			opened := fixture.replay(t, at("CancellationScopeOpened"), &claim)
			if opened.err != nil || opened.command == nil || opened.command.Type != "start_timer" {
				t.Fatalf("after the scope: %+v (%v)", opened, opened.err)
			}
			waiting := fixture.replay(t, at("TimerScheduled"), nil)
			if name == "race-condition" {
				waiting = fixture.replay(t, at("TimerFired")-1, nil)
			}
			if waiting.err != nil || waiting.command != nil || waiting.scopeIntent != nil {
				t.Fatalf("while the timer runs: %+v (%v)", waiting, waiting.err)
			}
			ended := fixture.replay(t, at("TimerFired"), nil)
			if ended.err != nil || ended.command == nil || ended.command.Type != "complete_workflow" {
				t.Fatalf("after the timer: %+v (%v)", ended, ended.err)
			}
		})
	}
}
