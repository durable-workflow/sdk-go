package worker

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/workflow"
)

func scopeCapability() *cancellationScopeCapability {
	return &cancellationScopeCapability{
		Supported: true, Version: 1, MinimumProtocol: protocolVersion, WorkerCapability: "cooperative_cancellation",
		RequestCommand: scopeRequestCommand, Routes: []string{"open", "checkpoint", "prepare", "deliver"},
		MemberKinds:      []string{"activity", "timer", "child_workflow"},
		ActivityPolicies: []string{"try_cancel", "wait_cancellation_completed"},
		ChildPolicies:    []string{"try_cancel", "wait_cancellation_completed", "abandon"},
	}
}

func TestCancellationScopeCapabilityNeedsVersionOneAndCooperativeWorker(t *testing.T) {
	if cancellationScopes(true, scopeCapability()) == nil {
		t.Fatal("version 1 capability was not kept")
	}
	if cancellationScopes(false, scopeCapability()) != nil {
		t.Fatal("capability kept without cooperative workflow cancellation")
	}
	for name, change := range map[string]func(*cancellationScopeCapability){
		"unsupported":     func(c *cancellationScopeCapability) { c.Supported = false },
		"version 2":       func(c *cancellationScopeCapability) { c.Version = 2 },
		"protocol":        func(c *cancellationScopeCapability) { c.MinimumProtocol = "1.21" },
		"worker":          func(c *cancellationScopeCapability) { c.WorkerCapability = "" },
		"command":         func(c *cancellationScopeCapability) { c.RequestCommand = "cancel_scope" },
		"missing route":   func(c *cancellationScopeCapability) { c.Routes = []string{"open", "prepare", "deliver"} },
		"absent (3.57.0)": nil,
	} {
		t.Run(name, func(t *testing.T) {
			var capability *cancellationScopeCapability
			if change != nil {
				capability = scopeCapability()
				change(capability)
			}
			if cancellationScopes(true, capability) != nil {
				t.Fatal("unusable capability was kept")
			}
		})
	}
}

var (
	scopeTestActivity = dw.Activity[scopeTestInput, string]("scope.echo")
	scopeTestChild    = dw.Workflow[scopeTestInput, string]("scope.child")
	scopeTestSignal   = dw.Signal[scopeTestInput]("go")
)

type scopeTestInput struct{ Value string }

func scopeTestStart() []historyEvent {
	return []historyEvent{{Sequence: 1, Kind: "StartAccepted"}, {Sequence: 2, Kind: "WorkflowStarted"}}
}

func scopeOpened(t *testing.T, sequence, index int, scopeID, parent string, shield bool) historyEvent {
	t.Helper()
	payload, err := json.Marshal(map[string]any{
		"schema": scopeSchema, "workflow_run_id": "run-1", "sequence": index, "scope_id": scopeID,
		"parent_scope_id": parent, "shield_parent": shield,
	})
	if err != nil {
		t.Fatal(err)
	}
	return historyEvent{
		ID: "event-" + scopeID, Sequence: sequence, Kind: scopeOpenedEvent, Payload: payload,
		Recorded: time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC),
	}
}

func runScopeWorkflow(t *testing.T, history []historyEvent, options replayOptions,
	body func(workflow.Context, *workflow.CancellationScope) error,
) replayResult {
	t.Helper()
	input, err := avro.Marshal("in")
	if err != nil {
		t.Fatal(err)
	}
	handler := bindHandler(RegistrationSite{}, func(ctx workflow.Context, _ string) (string, error) {
		return "", workflow.WithCancellationScope(ctx, workflow.CancellationScopeOptions{}, body)
	})
	options.runID = "run-1"
	result, _ := runWorkflowReplay(t.Context(), history, time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC), input, handler, options)
	return result
}

func TestCancellationScopeOpeningNeedsTheServerCapability(t *testing.T) {
	result := runScopeWorkflow(t, scopeTestStart(), replayOptions{cooperativeCancellation: true},
		func(workflow.Context, *workflow.CancellationScope) error { return nil })
	var refused *workflow.CancellationScopeError
	if !errors.As(result.err, &refused) || refused.Reason != workflow.CancellationScopeNotSupported || result.scopeIntent != nil {
		t.Fatalf("result = %+v, err = %v", result, result.err)
	}
}

func TestCancellationScopeOpeningAsksTheClaimToOpen(t *testing.T) {
	result := runScopeWorkflow(t, scopeTestStart(), replayOptions{cooperativeCancellation: true, cancellationScopes: scopeCapability()},
		func(workflow.Context, *workflow.CancellationScope) error { return nil })
	intent := result.scopeIntent
	if result.err != nil || result.command != nil || intent == nil || intent.route != "open" || intent.sequence != 1 ||
		intent.parent != rootScope || intent.shielded || len(intent.checkpoint) != 0 {
		t.Fatalf("result = %+v, intent = %+v", result, intent)
	}
}

func TestCancellationScopeMembersCarryTheScopeID(t *testing.T) {
	history := append(scopeTestStart(), scopeOpened(t, 3, 1, "scope-1", rootScope, false))
	result := runScopeWorkflow(t, history, replayOptions{cooperativeCancellation: true, cancellationScopes: scopeCapability()},
		func(ctx workflow.Context, scope *workflow.CancellationScope) error {
			if scope.ID() != "scope-1" || scope.Shielded() || workflow.CurrentCancellationScope(ctx).ID() != "scope-1" {
				t.Errorf("scope = %q", scope.ID())
			}
			_, err := workflow.CallActivity(ctx, scopeTestActivity, scopeTestInput{})
			return err
		})
	if result.err != nil || result.command == nil || result.command.Type != "schedule_activity" ||
		result.command.Sequence != 2 || result.command.MemberScope != "scope-1" {
		t.Fatalf("result = %+v, err = %v", result, result.err)
	}
	wire, err := json.Marshal(result.command)
	if err != nil || !strings.Contains(string(wire), `"cancellation_scope_id":"scope-1"`) {
		t.Fatalf("wire command %s, %v", wire, err)
	}
}

func TestCancellationScopeRefusesUnsupportedMembers(t *testing.T) {
	history := append(scopeTestStart(), scopeOpened(t, 3, 1, "scope-1", rootScope, false))
	for name, test := range map[string]struct {
		body   func(workflow.Context) error
		reason string
	}{
		"signal wait": {func(ctx workflow.Context) error {
			_, err := workflow.AwaitSignal(ctx, scopeTestSignal)
			return err
		}, workflow.CancellationScopeMemberNotSupported},
		"condition wait": {func(ctx workflow.Context) error {
			_, err := workflow.AwaitCondition(ctx, workflow.ConditionOptions{Key: "ready", Revision: "v1"}, func() bool { return false })
			return err
		}, workflow.CancellationScopeMemberNotSupported},
		"parallel": {func(ctx workflow.Context) error {
			_, err := workflow.All(ctx, workflow.PrepareTimer(time.Second))
			return err
		}, workflow.CancellationScopeMemberNotSupported},
		"abandoned activity": {func(ctx workflow.Context) error {
			_, err := workflow.CallActivityWithOptions(ctx, scopeTestActivity, scopeTestInput{},
				workflow.ActivityOptions{CancellationPolicy: workflow.ActivityCancellationAbandon, ScheduleToCloseTimeout: time.Minute})
			return err
		}, workflow.CancellationScopeActivityAbandonNotSupported},
		"unlisted child policy": {func(ctx workflow.Context) error {
			_, err := workflow.CallChildWorkflowWithOptions(ctx, scopeTestChild, scopeTestInput{},
				workflow.ChildWorkflowOptions{CancellationPolicy: workflow.ChildCancellationWaitForCompletion})
			return err
		}, workflow.CancellationScopePolicyNotSupported},
	} {
		t.Run(name, func(t *testing.T) {
			capability := scopeCapability()
			// A Server that lists fewer child policies.
			capability.ChildPolicies = []string{"try_cancel"}
			result := runScopeWorkflow(t, history, replayOptions{cooperativeCancellation: true, cancellationScopes: capability},
				func(ctx workflow.Context, _ *workflow.CancellationScope) error { return test.body(ctx) })
			var refused *workflow.CancellationScopeError
			if !errors.As(result.err, &refused) || refused.Reason != test.reason || result.workflowReturnedError {
				t.Fatalf("result = %+v, err = %v", result, result.err)
			}
		})
	}
}

func TestCancellationScopeBodyCancelEndsTheTurnWithTheRequest(t *testing.T) {
	history := append(scopeTestStart(), scopeOpened(t, 3, 1, "scope-1", rootScope, false))
	result := runScopeWorkflow(t, history, replayOptions{cooperativeCancellation: true, cancellationScopes: scopeCapability()},
		func(ctx workflow.Context, scope *workflow.CancellationScope) error {
			if err := scope.Cancel(ctx, workflow.ScopeCancelOptions{Reason: "done", CleanupTimeout: 5 * time.Second}); err != nil {
				return err
			}
			return workflow.Sleep(ctx, time.Minute)
		})
	if result.err != nil || result.command != nil || len(result.prefix) != 1 {
		t.Fatalf("result = %+v, err = %v", result, result.err)
	}
	wire, err := json.Marshal(result.prefix[0])
	if err != nil || string(wire) != `{"type":"request_scope_cancellation","scope_id":"scope-1","reason":"done","cleanup_timeout_seconds":5}` {
		t.Fatalf("wire command %s, %v", wire, err)
	}
}

func TestCancellationScopeCancelValidatesItsOptions(t *testing.T) {
	history := append(scopeTestStart(), scopeOpened(t, 3, 1, "scope-1", rootScope, false))
	for name, options := range map[string]workflow.ScopeCancelOptions{
		"fractional timeout": {CleanupTimeout: 1500 * time.Millisecond},
		"long timeout":       {CleanupTimeout: 2 * time.Hour},
		"long reason":        {Reason: strings.Repeat("x", 1001)},
	} {
		t.Run(name, func(t *testing.T) {
			result := runScopeWorkflow(t, history, replayOptions{cooperativeCancellation: true, cancellationScopes: scopeCapability()},
				func(ctx workflow.Context, scope *workflow.CancellationScope) error { return scope.Cancel(ctx, options) })
			var refused *workflow.CancellationScopeError
			if !errors.As(result.err, &refused) || refused.Reason != workflow.CancellationScopeInvalidRequest || len(result.prefix) != 0 {
				t.Fatalf("result = %+v, err = %v", result, result.err)
			}
		})
	}
}

// A recorded scope keeps its shielding: this one lets the run's cancellation
// in, whatever the workflow says now.
func TestCancellationScopeReplayKeepsTheRecordedShielding(t *testing.T) {
	history := append(scopeTestStart(), scopeOpened(t, 3, 1, "scope-1", rootScope, false))
	input, err := avro.Marshal("in")
	if err != nil {
		t.Fatal(err)
	}
	handler := bindHandler(RegistrationSite{}, func(ctx workflow.Context, _ string) (string, error) {
		return "done", workflow.WithCancellationScope(ctx, workflow.CancellationScopeOptions{Shielded: true},
			func(workflow.Context, *workflow.CancellationScope) error { return nil })
	})
	result, _ := runWorkflowReplay(t.Context(), history, time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC), input, handler,
		replayOptions{runID: "run-1", cooperativeCancellation: true, cancellationScopes: scopeCapability()})
	if result.err != nil || result.command == nil || result.command.Type != "complete_workflow" {
		t.Fatalf("result = %+v, err = %v", result, result.err)
	}
}

func TestCancellationScopeHistoryRejectsInvalidEvents(t *testing.T) {
	for name, history := range map[string][]historyEvent{
		"unknown parent": {scopeOpened(t, 1, 1, "scope-1", "missing", false)},
		"duplicate":      {scopeOpened(t, 1, 1, "scope-1", rootScope, false), scopeOpened(t, 2, 2, "scope-1", rootScope, false)},
		"root id":        {scopeOpened(t, 1, 1, rootScope, rootScope, false)},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := readScopeHistory(history, "run-1"); err == nil {
				t.Fatal("invalid scope history was accepted")
			}
		})
	}
}
