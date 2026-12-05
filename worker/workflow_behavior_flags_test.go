package worker

import (
	"encoding/json"
	"errors"
	"testing"
	"time"

	"go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/workflow"
)

func TestLiveTurnUsesOnlyRecordedEffectiveFlags(t *testing.T) {
	end := 3
	current := workflowTaskTurn{Sequence: 2, HistoryStart: end}
	projection := workflowTurnProjection{Turns: []workflowTaskTurn{{Sequence: 1, HistoryStart: 2, HistoryEnd: &end}, current}}
	history := []historyEvent{{Sequence: 1, Kind: "StartAccepted"}, {Sequence: 2, Kind: "WorkflowStarted"}, {
		Sequence: 3, Kind: "SdkBehaviorFlagsActivated", Payload: json.RawMessage(`{
			"schema_version":1,"turn_sequence":1,"effective_history_sequence":3,"added_sdk_behavior_flags":["go.fixture.future"]
		}`),
	}}
	flags, err := projection.liveBehaviorFlags(history, &current, []string{"go.fixture.future"})
	if err != nil {
		t.Fatal(err)
	}
	var unsupported *unsupportedBehaviorFlag
	if err := flags.validate(); !errors.As(err, &unsupported) || unsupported.turn != 2 {
		t.Fatalf("expected the effective flag to require a compatible worker, got %v", err)
	}
	if _, err := projection.liveBehaviorFlags(history, &current, nil); err == nil {
		t.Fatal("a claim omitted the inherited flag")
	}
	if _, err := projection.liveBehaviorFlags(history, nil, nil); err == nil {
		t.Fatal("an activation without logical turns was accepted as legacy history")
	}
	history[2].Payload = json.RawMessage(`{
		"schema_version":1,"turn_sequence":1,"effective_history_sequence":2,"added_sdk_behavior_flags":["go.fixture.future"]
	}`)
	if _, err := projection.liveBehaviorFlags(history, &current, []string{"go.fixture.future"}); err == nil {
		t.Fatal("activation was accepted at a different event position")
	}
}

func TestBehaviorFlagUsesTheLogicalTurnEvenWithTheSameCommandCursor(t *testing.T) {
	start := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	history := []historyEvent{{Sequence: 1, Kind: "StartAccepted"}, {Sequence: 2, Kind: "WorkflowStarted"}}
	frame, err := avro.Marshal(durableworkflow.Unit{})
	if err != nil {
		t.Fatal(err)
	}
	const flag = "go.fixture.replay-order"
	activations := []behaviorFlagActivation{{id: flag, emittingTurn: 7, effectiveHistoryFrom: 36}}
	calls := 0
	handler := bindHandler(RegistrationSite{}, func(workflow.Context, durableworkflow.Unit) (string, error) {
		calls++
		return "completed", nil
	})
	replay := func(turn workflowTaskTurn, known map[string]struct{}) replayResult {
		t.Helper()
		result, abandoned := runWorkflowReplay(t.Context(), history, start, frame, handler, replayOptions{
			offline: true, behaviorFlags: &replayBehaviorFlags{turn: turn, activations: activations, known: known},
		})
		if abandoned {
			t.Fatal("fixture abandoned its coroutine")
		}
		return result
	}
	end := 36
	emitter := workflowTaskTurn{Sequence: 7, HistoryStart: 31, HistoryEnd: &end}
	for range 2 {
		if result := replay(emitter, nil); result.err != nil || result.command == nil {
			t.Fatalf("emitting turn and its retry must use inherited behavior: %v", result.err)
		}
	}
	successor := workflowTaskTurn{Sequence: 8, HistoryStart: 36}
	result := replay(successor, nil)
	var refusal *unsupportedBehaviorFlag
	if !errors.As(result.err, &refusal) || refusal.id != flag || refusal.turn != 8 || calls != 2 || result.command != nil {
		t.Fatalf("unsupported flag did not stop the successor before workflow code: %v, calls=%d", result.err, calls)
	}
	if result := replay(successor, map[string]struct{}{flag: {}}); result.err != nil || result.command == nil || calls != 3 {
		t.Fatalf("compatible worker could not replay the successor: %v, calls=%d", result.err, calls)
	}
	bad := successor
	bad.HistoryStart = 35
	if result := replay(bad, nil); result.err == nil || errors.As(result.err, &refusal) || calls != 3 {
		t.Fatalf("inconsistent turn position must be a history error: %v, calls=%d", result.err, calls)
	}
	bad = emitter
	earlyEnd := 35
	bad.HistoryEnd = &earlyEnd
	if result := replay(bad, nil); result.err == nil || errors.As(result.err, &refusal) || calls != 3 {
		t.Fatalf("activation beyond the emitter's end must be a history error: %v, calls=%d", result.err, calls)
	}
	if result := replay(workflowTaskTurn{Sequence: 1}, nil); result.err != nil || result.command == nil || calls != 4 {
		t.Fatalf("an earlier turn can start at an empty history cut: %v, calls=%d", result.err, calls)
	}
}

func TestUnsupportedBehaviorFlagDoesNotMaskInvalidHistory(t *testing.T) {
	flags := &replayBehaviorFlags{
		turn:        workflowTaskTurn{Sequence: 2, HistoryStart: 3},
		activations: []behaviorFlagActivation{{id: "go.fixture.unknown", emittingTurn: 1, effectiveHistoryFrom: 3}},
	}
	var refusal *unsupportedBehaviorFlag
	if err := flags.validate(); !errors.As(err, &refusal) {
		t.Fatalf("control must have an effective unknown flag: %v", err)
	}
	for _, test := range []struct {
		name, expected string
		event          historyEvent
	}{
		{name: "command sequence", expected: "commands are outside sequential replay order",
			event: historyEvent{Sequence: 3, Kind: "TimerScheduled", Payload: []byte(`{"sequence":2,"timer_id":"timer","delay_seconds":1}`)}},
		{name: "update projection", expected: "workflow update history is missing its run or command identity",
			event: historyEvent{Sequence: 3, Kind: "UpdateApplied", Payload: []byte(`{}`)}},
	} {
		t.Run(test.name, func(t *testing.T) {
			history := []historyEvent{{Sequence: 1, Kind: "StartAccepted"}, {Sequence: 2, Kind: "WorkflowStarted"}, test.event}
			calls := 0
			handler := bindHandler(RegistrationSite{}, func(workflow.Context, durableworkflow.Unit) (durableworkflow.Unit, error) {
				calls++
				return durableworkflow.Unit{}, nil
			})
			result, abandoned := runWorkflowReplay(t.Context(), history, time.Time{}, nil, handler, replayOptions{behaviorFlags: flags})
			if abandoned || calls != 0 || result.command != nil || result.err == nil || result.err.Error() != test.expected || errors.As(result.err, &refusal) {
				t.Fatalf("invalid history must stop before capability refusal or workflow code: %v, calls=%d", result.err, calls)
			}
		})
	}
}
