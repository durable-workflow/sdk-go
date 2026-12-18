package worker

import (
	"encoding/json"
	"errors"
	"testing"
	"time"

	"go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/payload"
	"go.durable-workflow.com/sdk/workflow"
)

// inputBundle is a completed export of fixture.count, which received input
// and returned output.
func inputBundle(t *testing.T, input []int64, output int) []byte {
	t.Helper()
	start := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)
	result := encodeHistoryValue(t, output)
	event := func(typ string, seq int, payload any) map[string]any {
		return map[string]any{"type": typ, "sequence": seq, "recorded_at": start, "payload": payload}
	}
	bundle, err := json.Marshal(map[string]any{
		"schema": "durable-workflow.v2.history-export", "schema_version": 2,
		"history_complete": true, "redaction": map[string]bool{"applied": false},
		"workflow": map[string]any{
			"workflow_type": "fixture.count", "status": "completed",
			"started_at": start, "last_history_sequence": 3,
		},
		"payloads": map[string]any{
			"codec":     "avro",
			"arguments": map[string]any{"available": true, "data": encodeHistoryValue(t, []any{countInput{Items: input}})},
			"output":    map[string]any{"available": true, "codec": "avro", "data": result},
		},
		"history_events": []any{
			event("StartAccepted", 1, nil),
			event("WorkflowStarted", 2, nil),
			event("WorkflowCompleted", 3, map[string]any{"output": avroEnvelope{Codec: "avro", Blob: result}}),
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	return bundle
}

type countInput struct {
	Items []int64 `json:"items"`
}

func countRegistry(t *testing.T) *Registry {
	t.Helper()
	var registry Registry
	ref := durableworkflow.Workflow[countInput, int]("fixture.count")
	if err := RegisterWorkflow(&registry, ref, func(_ workflow.Context, input countInput) (int, error) {
		return len(input.Items), nil
	}); err != nil {
		t.Fatal(err)
	}
	return &registry
}

func limited(maxValues int) ReplayOptions {
	return ReplayOptions{PayloadCodec: payload.Codec{DecodeOptions: avro.DecodeOptions{MaxValues: maxValues}}}
}

// Replay reads recorded payloads within the codec's DecodeOptions.
func TestReplayAppliesPayloadDecodeOptions(t *testing.T) {
	// The arguments hold 7 values: the argument list, the input map, its
	// key, the items array and its three items.
	bundle := inputBundle(t, []int64{1, 2, 3}, 3)
	if err := ReplayExport(t.Context(), countRegistry(t), bundle); err != nil {
		t.Fatal(err)
	}
	if err := ReplayExportWithOptions(t.Context(), countRegistry(t), bundle, limited(7)); err != nil {
		t.Fatal(err)
	}
	err := ReplayExportWithOptions(t.Context(), countRegistry(t), bundle, limited(6))
	if !errors.Is(err, &avro.Error{Code: avro.CodeValueLimitExceeded}) {
		t.Fatalf("replay over the value limit: %v", err)
	}
}

// A raised limit reaches the workflow handler, whose argument frame the
// worker rebuilds from the decoded payload.
func TestReplayRaisedValueLimitReachesTheHandler(t *testing.T) {
	if testing.Short() {
		t.Skip("decodes a million values")
	}
	input := make([]int64, avro.DefaultMaxValues)
	bundle := inputBundle(t, input, len(input))
	err := ReplayExport(t.Context(), countRegistry(t), bundle)
	if !errors.Is(err, &avro.Error{Code: avro.CodeValueLimitExceeded}) {
		t.Fatalf("replay over the default value limit: %v", err)
	}
	if err := ReplayExportWithOptions(t.Context(), countRegistry(t), bundle, limited(avro.DefaultMaxValues+4)); err != nil {
		t.Fatal(err)
	}
}
