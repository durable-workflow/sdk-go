package worker

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/workflow"
)

func TestReadEmbeddedAvroPayloads(t *testing.T) {
	const blob = "wwHioz3/VYAiNwoIc2FtZQ=="
	const envelope = `{"codec":"avro","blob":"` + blob + `"}`
	cases := []struct {
		name, kind, payload, expected string
	}{
		{"activity schedule", "ActivityScheduled",
			`{"activity":{"arguments":"` + blob + `","payload_codec":"avro"},"sequence":1}`,
			`{"activity":{"arguments":` + envelope + `,"payload_codec":"avro"},"sequence":1}`},
		{"activity result", "ActivityCompleted",
			`{"payload_codec":"avro","result":"` + blob + `","sequence":1}`,
			`{"payload_codec":"avro","result":` + envelope + `,"sequence":1}`},
		{"signal receipt", "SignalReceived",
			`{"arguments":"` + blob + `","payload_codec":"avro","signal_wait_id":"wait"}`,
			`{"arguments":` + envelope + `,"payload_codec":"avro","signal_wait_id":"wait"}`},
		{"signal application", "SignalApplied",
			`{"command":{"payload_codec":"avro"},"value":"` + blob + `"}`,
			`{"command":{"payload_codec":"avro"},"value":` + envelope + `}`},
		{"workflow completion", "WorkflowCompleted",
			`{"output":"` + blob + `","payload_codec":"avro"}`,
			`{"output":` + envelope + `,"payload_codec":"avro"}`},
		{"existing envelope", "WorkflowCompleted",
			`{"output":` + envelope + `}`, `{"output":` + envelope + `}`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			event := exportedHistoryEvent{Type: tc.kind, historyEvent: historyEvent{
				Payload: json.RawMessage(tc.payload),
			}}
			if err := readEmbeddedAvro(&event); err != nil {
				t.Fatal(err)
			}
			if got := string(event.Payload); got != tc.expected {
				t.Fatalf("decoded payload = %s, want %s", got, tc.expected)
			}
		})
	}
}

func TestReadEmbeddedAvroRequiresADeclaredCodec(t *testing.T) {
	event := exportedHistoryEvent{Type: "WorkflowCompleted", historyEvent: historyEvent{
		Payload: json.RawMessage(`{"output":"wwHioz3/VYAiNwoIc2FtZQ==","payload_codec":"json"}`),
	}}
	if err := readEmbeddedAvro(&event); err == nil || !strings.Contains(err.Error(), "no Avro codec") {
		t.Fatalf("embedded completion with JSON codec returned %v", err)
	}
}

func TestReplayExportReadsEmbeddedCompletionWithMatchingOutput(t *testing.T) {
	start := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	bundle := timerBundle(t, start, timerEvent(3, "TimerScheduled", 1, "timer-1", 1, start),
		timerEvent(4, "TimerFired", 1, "timer-1", 1, start.Add(time.Second)))
	var doc map[string]any
	if err := json.Unmarshal(bundle, &doc); err != nil {
		t.Fatal(err)
	}
	var registry Registry
	ref := dw.Workflow[dw.Unit, string]("fixture.timer")
	if err := RegisterWorkflow(&registry, ref, func(ctx workflow.Context, _ dw.Unit) (string, error) {
		return "same", workflow.Sleep(ctx, time.Second)
	}); err != nil {
		t.Fatal(err)
	}
	terminal := doc["history_events"].([]any)[4].(map[string]any)
	blob := terminal["payload"].(map[string]any)["output"].(map[string]any)["blob"].(string)
	for _, tc := range []struct {
		name, source, output string
		wantError            bool
	}{
		{"embedded completion", "embedded", blob, false},
		{"different terminal output", "embedded", encodeHistoryValue(t, "different"), true},
		{"standalone with an embedded shape", "standalone_server", blob, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			doc["workflow"].(map[string]any)["source_runtime"] = tc.source
			terminal["payload"] = map[string]string{"output": tc.output, "payload_codec": "avro"}
			export, err := json.Marshal(doc)
			if err != nil {
				t.Fatal(err)
			}
			if err := ReplayExport(t.Context(), &registry, export); (err != nil) != tc.wantError {
				t.Fatalf("ReplayExport error = %v, want error %t", err, tc.wantError)
			}
		})
	}
}
