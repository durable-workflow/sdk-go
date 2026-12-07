package worker

import (
	"encoding/json"
	"errors"
	"maps"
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
		{"update admission", "UpdateAccepted",
			`{"arguments":"` + blob + `","command":{"payload_codec":"avro"}}`,
			`{"arguments":` + envelope + `,"command":{"payload_codec":"avro"}}`},
		{"update application", "UpdateApplied",
			`{"arguments":"` + blob + `","command":{"payload_codec":"avro"}}`,
			`{"arguments":` + envelope + `,"command":{"payload_codec":"avro"}}`},
		{"update result", "UpdateCompleted",
			`{"command":{"payload_codec":"avro"},"result":"` + blob + `"}`,
			`{"command":{"payload_codec":"avro"},"result":` + envelope + `}`},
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

func TestEmbeddedConditionUpdateReceipt(t *testing.T) {
	const outcome = `{
		"update_id":"update","workflow_command_id":"command","workflow_instance_id":"workflow",
		"workflow_run_id":"run","update_name":"approve",
		"result":{"codec":"avro","blob":"wwHioz3/VYAiNwIB"},
		"command":{"id":"command","type":"update","target_name":"approve","resolved_run_id":"run","message_sequence":1}
	}`
	const cursor = `{"stream_key":"instance:workflow","previous_position":0,"new_position":1}`
	cases := []struct {
		name, completion, advance, admission string
		want                                 int
		wantErr                              bool
	}{
		{"matching admission and cursor", outcome, cursor, "update", 4, false},
		{"different admitted update", outcome, cursor, "other", 0, true},
		{"different command", strings.Replace(outcome, `"id":"command"`, `"id":"other"`, 1), cursor, "update", 0, true},
		{"different cursor position", outcome, strings.Replace(cursor, `"new_position":1`, `"new_position":2`, 1), "update", 0, true},
		{"different cursor stream", outcome, strings.Replace(cursor, "instance:workflow", "instance:other", 1), "update", 0, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			history := []historyEvent{
				{Kind: "UpdateCompleted", Sequence: 6, Payload: json.RawMessage(tc.completion)},
				{Kind: "MessageCursorAdvanced", Sequence: 7, Payload: json.RawMessage(tc.advance)},
			}
			receipt, err := embeddedConditionUpdateReceipt(history, map[string]int{tc.admission: 4})
			if receipt != tc.want || (err != nil) != tc.wantErr {
				t.Fatalf("receipt = %d, error = %v, want receipt %d and error %t", receipt, err, tc.want, tc.wantErr)
			}
		})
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

func TestEmbeddedChildFailureHandledKeepsTheRecordedResolution(t *testing.T) {
	start := time.Date(2026, 12, 4, 0, 0, 0, 0, time.UTC)
	ended := start.Add(time.Second)
	failed := childTurnHistoryEvent(t, "ChildRunFailed", 5, 1, ended)
	var childPayload map[string]any
	if err := json.Unmarshal(failed.Payload, &childPayload); err != nil {
		t.Fatal(err)
	}
	childPayload["child_status"], childPayload["closed_reason"] = "failed", "failed"
	childPayload["failure_id"], childPayload["failure_category"] = "failure-1", "application"
	childPayload["exception_type"], childPayload["message"] = "fixture.failure", "The child stopped"
	rawFailure, err := json.Marshal(childPayload)
	if err != nil {
		t.Fatal(err)
	}
	failed.Payload = rawFailure

	for _, test := range []struct {
		name, run, failure, want string
		embedded, duplicate      bool
	}{
		{name: "matching child outcome", run: "child-run", failure: "failure-1", embedded: true},
		{name: "different child run", run: "other-run", failure: "failure-1", embedded: true, want: "differs from its recorded child failure"},
		{name: "different failure", run: "child-run", failure: "failure-2", embedded: true, want: "differs from its recorded child failure"},
		{name: "duplicate handling", run: "child-run", failure: "failure-1", embedded: true, duplicate: true, want: "differs from its recorded child failure"},
		{name: "standalone history", run: "child-run", failure: "failure-1", want: "unsupported by sequential replay"},
	} {
		t.Run(test.name, func(t *testing.T) {
			raw, err := json.Marshal(map[string]any{
				"sequence": 1, "failure_id": test.failure, "handled": true,
				"source_kind": "child_workflow_run", "source_id": test.run, "propagation_kind": "child",
			})
			if err != nil {
				t.Fatal(err)
			}
			marker := historyEvent{Kind: "FailureHandled", Sequence: 6, Recorded: ended.Add(time.Second), Payload: raw}
			history := []historyEvent{
				{Kind: "StartAccepted", Sequence: 1, Recorded: start},
				{Kind: "WorkflowStarted", Sequence: 2, Recorded: start},
				childTurnHistoryEvent(t, "ChildWorkflowScheduled", 3, 0, start),
				childTurnHistoryEvent(t, "ChildRunStarted", 4, 1, start),
				failed,
				marker,
			}
			if test.duplicate {
				marker.Sequence++
				history = append(history, marker)
			}
			steps, err := collectWorkflowSteps(t.Context(), history, replayOptions{offline: true, embeddedHistory: test.embedded})
			if test.want != "" {
				if err == nil || !strings.Contains(err.Error(), test.want) {
					t.Fatalf("replay returned %v, want %q", err, test.want)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if len(steps) != 1 || steps[0].resolvedAt != failed.Sequence || !steps[0].resolved.Equal(ended) {
				t.Fatal("handling annotation changed the child outcome's replay position or timestamp")
			}
		})
	}
}

func TestReplayEmbeddedConditionTimeoutClock(t *testing.T) {
	start := time.Date(2026, 12, 4, 0, 0, 0, 0, time.UTC)
	fired := start.Add(time.Second)
	var registry Registry
	ref := dw.Workflow[dw.Unit, string]("fixture.embedded-timeout")
	if err := RegisterWorkflow(&registry, ref, func(ctx workflow.Context, _ dw.Unit) (string, error) {
		ready, err := workflow.AwaitCondition(ctx, workflow.ConditionOptions{
			Key: "ready", Revision: "v1", Timeout: time.Second,
		}, func() bool { return ctx.Now().After(start) })
		if err != nil {
			return "", err
		}
		if ready {
			return "", errors.New("recorded timeout satisfied the replayed condition")
		}
		return ctx.Now().UTC().Format(time.RFC3339Nano), nil
	}); err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name, inputOrder, timer, source, wantError string
		timedOut, wantClock                        time.Time
		omitFired, duplicate                       bool
	}{
		{name: "matching time advances", timedOut: fired, wantClock: fired},
		{name: "later marker keeps previous time", timedOut: fired.Add(time.Second), wantClock: start},
		{name: "ordered input keeps previous time", timedOut: fired, inputOrder: "durable_receipt_order", wantClock: start},
		{name: "wrong timer", timedOut: fired, timer: "other", wantError: "differs from its fired timer"},
		{name: "missing firing", timedOut: fired, omitFired: true, wantError: "differs from its fired timer"},
		{name: "duplicate marker", timedOut: fired, duplicate: true, wantError: "differs from its fired timer"},
		{name: "native annotation refused", timedOut: fired, source: "standalone_server", wantError: "unsupported by sequential replay"},
	} {
		t.Run(test.name, func(t *testing.T) {
			wait := map[string]any{
				"sequence": 1, "condition_wait_id": "wait-1", "condition_key": "ready",
				"condition_definition_fingerprint": "revision:v1:v1", "timeout_seconds": 1,
			}
			if test.inputOrder != "" {
				wait["condition_wait_input_order"] = test.inputOrder
			}
			timer := maps.Clone(wait)
			timer["timer_kind"], timer["timer_id"], timer["delay_seconds"], timer["fire_at"] = "condition_timeout", "timer-1", 1, fired
			outcome := maps.Clone(wait)
			outcome["timer_id"] = "timer-1"
			if test.timer != "" {
				outcome["timer_id"] = test.timer
			}

			result := encodeHistoryValue(t, test.wantClock.Format(time.RFC3339Nano))
			var events []map[string]any
			addEvent := func(kind string, at time.Time, payload any) {
				events = append(events, map[string]any{
					"type": kind, "sequence": len(events) + 1, "recorded_at": at, "payload": payload,
				})
			}
			addEvent("StartAccepted", start, nil)
			addEvent("WorkflowStarted", start, nil)
			addEvent("ConditionWaitOpened", start, wait)
			addEvent("TimerScheduled", start, timer)
			if !test.omitFired {
				addEvent("TimerFired", fired, timer)
			}
			addEvent("ConditionWaitTimedOut", test.timedOut, outcome)
			if test.duplicate {
				addEvent("ConditionWaitTimedOut", test.timedOut, outcome)
			}
			addEvent("WorkflowCompleted", test.timedOut, map[string]any{
				"output": avroEnvelope{Codec: "avro", Blob: result},
			})
			source := test.source
			if source == "" {
				source = "embedded"
			}
			bundle, err := json.Marshal(map[string]any{
				"schema": "durable-workflow.v2.history-export", "schema_version": 2,
				"history_complete": true, "redaction": map[string]bool{"applied": false},
				"workflow": map[string]any{
					"workflow_type": ref.Name(), "status": "completed", "source_runtime": source,
					"started_at": start, "last_history_sequence": len(events),
				},
				"payloads": map[string]any{
					"codec":     "avro",
					"arguments": map[string]any{"available": true, "data": encodeHistoryValue(t, []any{dw.Unit{}})},
					"output":    map[string]any{"available": true, "codec": "avro", "data": result},
				},
				"history_events": events,
			})
			if err != nil {
				t.Fatal(err)
			}
			err = ReplayExport(t.Context(), &registry, bundle)
			if test.wantError != "" {
				if err == nil || !strings.Contains(err.Error(), test.wantError) {
					t.Fatalf("replay returned %v, want %q", err, test.wantError)
				}
			} else if err != nil {
				t.Fatal(err)
			}
		})
	}
}
