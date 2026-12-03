package worker

import (
	"errors"
	"testing"
	"time"

	"github.com/durable-workflow/sdk-go"
	"github.com/durable-workflow/sdk-go/avro"
	"github.com/durable-workflow/sdk-go/workflow"
)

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
