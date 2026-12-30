package worker

import (
	"encoding/json"
	"os"
	"strings"
	"testing"

	"go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/workflow"
)

// duplicateStartRegistry registers the workflow that recorded the duplicate
// start fixtures: it waits for one release signal and returns "released".
func duplicateStartRegistry(t *testing.T, workflowType, signal string) *Registry {
	t.Helper()
	var registry Registry
	release := durableworkflow.Signal[durableworkflow.Unit](signal)
	if err := RegisterWorkflow(&registry, durableworkflow.Workflow[durableworkflow.Unit, string](workflowType),
		func(ctx workflow.Context, _ durableworkflow.Unit) (string, error) {
			_, err := workflow.AwaitSignal(ctx, release)
			return "released", err
		}); err != nil {
		t.Fatal(err)
	}
	return &registry
}

// Native records a duplicate start that it refuses, under either duplicate
// policy, as StartRejected on the run it found, while the run is open and
// after it closes. Replay skips the refusals, so a duplicate start no longer
// stops the run's workflow tasks (found with sdk-go#448).
func TestReplaySkipsRefusedDuplicateStarts(t *testing.T) {
	data, err := os.ReadFile("../testdata/replay-regressions/duplicate-start-refusals.json")
	if err != nil {
		t.Fatal(err)
	}
	var fixture struct {
		Workflow struct {
			Type, Signal string
			Arguments    json.RawMessage
		}
		History  []exportedHistoryEvent
		Expected struct{ Result string }
	}
	if err := json.Unmarshal(data, &fixture); err != nil || len(fixture.History) != 11 {
		t.Fatalf("invalid duplicate start fixture: %v", err)
	}
	rejected := 0
	for _, event := range fixture.History {
		if event.Type == "StartRejected" {
			rejected++
		}
	}
	if rejected != 3 || fixture.History[len(fixture.History)-1].Type != "StartRejected" {
		t.Fatalf("the fixture holds %d refusals and ends with %s", rejected, fixture.History[len(fixture.History)-1].Type)
	}
	completed := fixture.History[len(fixture.History)-2]
	var terminal struct{ Output avroEnvelope }
	if err := json.Unmarshal(completed.Payload, &terminal); err != nil || completed.Type != "WorkflowCompleted" {
		t.Fatalf("completion %s: %v", completed.Type, err)
	}
	bundle := func(history []exportedHistoryEvent) []byte {
		encoded, err := json.Marshal(map[string]any{
			"schema": "durable-workflow.v2.history-export", "schema_version": 2, "history_complete": true,
			"redaction": map[string]bool{"applied": false},
			"workflow": map[string]any{"workflow_type": fixture.Workflow.Type, "status": "completed",
				"instance_id": "start-options-1", "run_id": "01MA9TMBGZTBRFP9FEYGST2ZDV",
				"started_at": history[1].Recorded, "last_history_sequence": len(history)},
			"payloads": map[string]any{
				"codec":     "avro",
				"arguments": map[string]any{"available": true, "data": fixture.Workflow.Arguments},
				"output":    map[string]any{"available": true, "codec": terminal.Output.Codec, "data": terminal.Output.Blob},
			},
			"history_events": history,
		})
		if err != nil {
			t.Fatal(err)
		}
		return encoded
	}
	registry := duplicateStartRegistry(t, fixture.Workflow.Type, fixture.Workflow.Signal)
	if err := ReplayExport(t.Context(), registry, bundle(fixture.History)); err != nil {
		t.Fatalf("replay with refused duplicate starts: %v", err)
	}
	// An open run's claim replays its refusals too: the first workflow task
	// opens the signal wait after both refusals.
	open := make([]historyEvent, 0, 4)
	for _, event := range fixture.History[:4] {
		event.Kind = event.Type
		open = append(open, event.historyEvent)
	}
	frame, err := avro.Marshal(durableworkflow.Unit{})
	if err != nil {
		t.Fatal(err)
	}
	handler := bindHandler(RegistrationSite{}, func(ctx workflow.Context, _ durableworkflow.Unit) (string, error) {
		_, err := workflow.AwaitSignal(ctx, durableworkflow.Signal[durableworkflow.Unit](fixture.Workflow.Signal))
		return "released", err
	})
	result, _ := runWorkflowReplay(t.Context(), open, open[1].Recorded, frame, handler,
		replayOptions{signalHandlers: map[string]registeredHandler[workflow.Context]{fixture.Workflow.Signal: {}}})
	if result.err != nil || result.command == nil || result.command.Type != "open_signal_wait" {
		t.Fatalf("open run replay = %+v, %v", result.command, result.err)
	}
	// A start event with any other outcome is still refused.
	changed := append([]exportedHistoryEvent(nil), fixture.History...)
	changed[2].Payload = json.RawMessage(strings.Replace(string(changed[2].Payload), "rejected_duplicate", "started_new", 1))
	if err := ReplayExport(t.Context(), registry, bundle(changed)); err == nil ||
		!strings.Contains(err.Error(), "unknown start refusal") {
		t.Fatalf("replay with an unknown refusal outcome = %v", err)
	}
}

// The unmodified Native 3.70.1 export of the run in the fixture replays.
func TestReplayPublishedNativeDuplicateStarts(t *testing.T) {
	export, err := os.ReadFile("testdata/native-3.70.1-duplicate-starts-export.json")
	if err != nil {
		t.Fatal(err)
	}
	registry := duplicateStartRegistry(t, "fixture.dev-server-start-options", "fixture.dev-server-start-options.release")
	if err := ReplayExport(t.Context(), registry, export); err != nil {
		t.Fatal(err)
	}
}
