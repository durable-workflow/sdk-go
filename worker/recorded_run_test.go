package worker

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"testing"
	"time"

	durableworkflow "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/internal/historyexport"
	"go.durable-workflow.com/sdk/payload"
	"go.durable-workflow.com/sdk/workflow"
)

// recordedRun is a recorded run prepared for live workflow-task replays
// of its history prefixes.
type recordedRun struct {
	history []historyEvent
	start   time.Time
	input   []byte
	handler registeredHandler[workflow.Context]
	options replayOptions
}

// loadRecordedRun reads an export of a workflow in registry for replaying
// prefixes of its history.
func loadRecordedRun(t *testing.T, path string, registry *Registry) recordedRun {
	t.Helper()
	export, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	bundle, _, err := decodeReplayExport(export, nil)
	if err != nil {
		t.Fatal(err)
	}
	declaration, err := registry.declaration()
	if err != nil {
		t.Fatal(err)
	}
	handler := declaration.WorkflowHandlers[bundle.Workflow.Type]
	reader := offlineTestReader()
	input, err := reader.handlerArgument(t.Context(), payload.WorkflowInput, bundle.Payloads.Codec, bundle.Payloads.Arguments.Data, handler.unitInput)
	if err != nil {
		t.Fatal(err)
	}
	fixture := recordedRun{
		start: bundle.Workflow.StartedAt, input: input, handler: handler,
		options: replayOptions{
			updateHandlers: declaration.UpdateHandlers[bundle.Workflow.Type],
			signalHandlers: declaration.SignalHandlers[bundle.Workflow.Type],
			reader:         reader, runID: bundle.Workflow.RunID,
		},
	}
	for _, event := range bundle.Events {
		event.Kind = event.Type
		event.TaskID = event.WorkflowTaskID
		fixture.history = append(fixture.history, event.historyEvent)
	}
	return fixture
}

func offlineTestReader() replayPayloadReader {
	reader, err := offlineReplayReader(nil)
	if err != nil {
		panic(err)
	}
	return reader
}

func (fixture recordedRun) replay(t *testing.T, end int) replayResult {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	result, abandoned := runWorkflowReplay(ctx, fixture.history[:end], fixture.start, fixture.input, fixture.handler, fixture.options)
	if abandoned {
		t.Fatal("replay abandoned its coroutine")
	}
	return result
}

func bareHistory(kinds ...string) []historyEvent {
	history := make([]historyEvent, len(kinds))
	for index, kind := range kinds {
		history[index] = historyEvent{Sequence: index + 1, Kind: kind}
	}
	return history
}

func editPortableEvents(t *testing.T, export []byte, edit func([]map[string]any)) []byte {
	t.Helper()
	decoded, err := historyexport.Decode(export)
	if err != nil {
		t.Fatal(err)
	}
	bundle := decoded.(map[string]any)
	body, found := bundle["replay_body"].(map[string]any)
	if !found {
		body = bundle // an export straight from the Server
	}
	raw := body["history_events"].([]any)
	events := make([]map[string]any, len(raw))
	for i, event := range raw {
		events[i] = event.(map[string]any)
	}
	edit(events)
	// Seal the edited body again so replay reaches the history checks.
	integrity := bundle["integrity"].(map[string]any)
	delete(bundle, "integrity")
	canonical, err := historyexport.EncodeCanonical(bundle)
	if err != nil {
		t.Fatal(err)
	}
	checksum := sha256.Sum256(canonical)
	integrity["checksum"] = hex.EncodeToString(checksum[:])
	bundle["integrity"] = integrity
	changed, err := json.Marshal(bundle)
	if err != nil {
		t.Fatal(err)
	}
	return changed
}

func workflowUpdateTestInput(t *testing.T) []byte {
	t.Helper()
	input, err := avro.Marshal(durableworkflow.Unit{})
	if err != nil {
		t.Fatal(err)
	}
	return input
}
