package worker

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/workflow"
)

// These are the ordered cause values in the shared failure-envelope fixture.
var portableReplayCauses = []dw.ActivityFailureCause{
	{Type: "ledger.storage_busy", Message: "Storage busy at \"café/账本\"."},
	{Type: "ledger.connection_reset", Message: "Connection reset at worker\\pool.\nRetry later."},
}

func TestPortableReplayActivityCauses(t *testing.T) {
	for _, test := range []struct {
		name             string
		tracked, omitted bool
	}{
		{name: "untracked"},
		{name: "tracked", tracked: true},
		{name: "legacy failure fields", omitted: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			body := portableCauseReplayBody(t, test.tracked)
			want := portableReplayCauses
			if test.omitted {
				for _, event := range []int{5, 7} {
					delete(portableCauseException(body, event), "causes")
				}
				want = nil
			}
			export := signedPortableReplayFixture(t, body, "")
			runs := 0
			registry := portableCauseRegistry(t, want, &runs)
			if err := ReplayExport(t.Context(), registry, export); err != nil || runs != 1 {
				t.Fatalf("replayed %d times, error = %v", runs, err)
			}
		})
	}
}

func TestPortableReplayRejectsInvalidHistoryBeforeWorkflow(t *testing.T) {
	for _, test := range []struct {
		name string
		edit func(map[string]any)
		want string
	}{
		{"unframed legacy stream", func(body map[string]any) { body["schema"] = "durable-workflow.v2.history-export" }, "unframed body"},
		{"open turn", func(body map[string]any) { body["workflow_task_open_turn"] = nil }, "closed turns"},
		{"missing identity", func(body map[string]any) { delete(body["workflow"].(map[string]any), "run_id") }, "missing its workflow identity"},
		{"malformed retry causes", func(body map[string]any) { portableCauseException(body, 5)["causes"] = []any{} }, "decode ActivityRetryScheduled payload at history sequence 5"},
		{"malformed terminal causes", func(body map[string]any) { portableCauseException(body, 7)["causes"] = nil }, "decode ActivityFailed payload at history sequence 7"},
	} {
		t.Run(test.name, func(t *testing.T) {
			body := portableCauseReplayBody(t, false)
			test.edit(body)
			runs := 0
			err := ReplayExport(t.Context(), portableCauseRegistry(t, nil, &runs), signedPortableReplayFixture(t, body, ""))
			if runs != 0 || err == nil || !strings.Contains(err.Error(), test.want) {
				t.Fatalf("replayed %d times, error = %v, want %q", runs, err, test.want)
			}
		})
	}
}

func TestPortableReplayBindsIntegrityBeforeWorkflow(t *testing.T) {
	const key = "test-signing-key"
	export := signedPortableReplayFixture(t, portableCauseReplayBody(t, true), key)
	for _, test := range []struct {
		name, key, want string
		edit            func([]byte) []byte
	}{
		{name: "valid", key: key},
		{name: "key missing", want: "signature verification"},
		{name: "wrong key", key: "wrong", want: "signature verification"},
		{name: "wrong full-length key", key: "different-signing-key", want: "signature verification"},
		{name: "changed cause", key: key, want: "checksum verification", edit: func(raw []byte) []byte {
			return bytes.Replace(raw, []byte("Storage busy"), []byte("Storage idle"), 1)
		}},
		{name: "unknown revision", want: "unsupported portable", edit: func(raw []byte) []byte {
			return bytes.Replace(raw, []byte(`"schema_version":1`), []byte(`"schema_version":2`), 1)
		}},
		{name: "duplicate field", want: "duplicate JSON member", edit: func(raw []byte) []byte {
			return bytes.Replace(raw, []byte(`"schema_version":1`), []byte(`"schema_version":1,"schema_version":1`), 1)
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			raw := export
			if test.edit != nil {
				raw = test.edit(raw)
			}
			runs := 0
			err := ReplayExportWithOptions(t.Context(), portableCauseRegistry(t, portableReplayCauses, &runs), raw, ReplayOptions{SigningKey: test.key})
			if test.want == "" {
				if err != nil || runs != 1 {
					t.Fatalf("replayed %d times, error = %v", runs, err)
				}
				return
			}
			if runs != 0 || err == nil || !strings.Contains(err.Error(), test.want) {
				t.Fatalf("replayed %d times, error = %v, want %q", runs, err, test.want)
			}
		})
	}
}

func TestPortableReplayWithSigningKeyRequiresSignature(t *testing.T) {
	export := signedPortableReplayFixture(t, portableCauseReplayBody(t, false), "")
	runs := 0
	registry := portableCauseRegistry(t, portableReplayCauses, &runs)
	err := ReplayExportWithOptions(t.Context(), registry, export, ReplayOptions{SigningKey: "test-signing-key"})
	if runs != 0 || err == nil || !strings.Contains(err.Error(), "signature is required") {
		t.Fatalf("replayed %d times with a missing required signature, error = %v", runs, err)
	}
}

func TestHistoryCanonicalJSONMatchesPortableNumberAndStringProfile(t *testing.T) {
	value, err := decodeHistoryJSON([]byte(`{"z":"café🙂/<>\n","a":[1e0,-0,0.00001,100000000000000000.0,42]}`))
	if err != nil {
		t.Fatal(err)
	}
	got, err := encodeHistoryCanonicalJSON(value)
	want := `{"a":[1.0,0,1.0e-5,1.0e+17,42],"z":"caf\u00e9\ud83d\ude42/<>\n"}`
	if err != nil || string(got) != want {
		t.Fatalf("canonical JSON = %s, %v, want %s", got, err, want)
	}
}

func TestDecodeActivityCausesChecksCompactByteLimitAndValidUnicode(t *testing.T) {
	tooManyBytes := `[` + strings.Repeat(`{"type":"a","message":"`+strings.Repeat(`\t`, 2048)+`"},`, 4) + `{"type":"a","message":"b"}]`
	if _, err := decodeActivityCauses([]byte(tooManyBytes)); err == nil || !strings.Contains(err.Error(), "encoded bytes") {
		t.Fatalf("oversized compact causes returned %v", err)
	}
	for _, raw := range []string{`[{"type":"\ud800","message":"b"}]`, `[{"type":"a","message":"\udc00"}]`} {
		if _, err := decodeActivityCauses([]byte(raw)); err == nil {
			t.Fatal("unpaired Unicode escape accepted")
		}
	}
	if causes, err := decodeActivityCauses([]byte(`[{"type":"\ud83d\ude42","message":"\\u1234"}]`)); err != nil ||
		!reflect.DeepEqual(causes, []dw.ActivityFailureCause{{Type: "🙂", Message: `\u1234`}}) {
		t.Fatalf("valid escaped cause = %#v, %v", causes, err)
	}
}

func portableCauseRegistry(t *testing.T, want []dw.ActivityFailureCause, runs *int) *Registry {
	t.Helper()
	registry := &Registry{}
	ref := dw.Workflow[dw.Unit, int64]("fixture.portable.causes")
	activity := dw.Activity[dw.Unit, string]("echo")
	if err := RegisterWorkflow(registry, ref, func(ctx workflow.Context, input dw.Unit) (int64, error) {
		(*runs)++
		_, err := workflow.CallActivity(ctx, activity, input)
		var typed *dw.ActivityError
		if !errors.As(err, &typed) || typed.Cause == nil || typed.Cause.Type != "ledger.limit_exceeded" ||
			!typed.Cause.NonRetryable || typed.Cause.Details != int64(7) || !reflect.DeepEqual(typed.Causes, want) {
			return 0, errors.New("unexpected recorded activity failure or causes")
		}
		return 7, nil
	}); err != nil {
		t.Fatal(err)
	}
	return registry
}

func portableCauseReplayBody(t *testing.T, tracked bool) map[string]any {
	t.Helper()
	start := time.Date(2026, 12, 6, 0, 0, 0, 0, time.UTC)
	arguments := encodeHistoryValue(t, []any{dw.Unit{}})
	result := encodeHistoryValue(t, int64(7))
	exception := func() map[string]any {
		return map[string]any{
			"type": "ledger.limit_exceeded", "message": "The ledger limit was exceeded",
			"details": avroEnvelope{Codec: "avro", Blob: result},
			"causes": []map[string]string{
				{"type": portableReplayCauses[0].Type, "message": portableReplayCauses[0].Message},
				{"type": portableReplayCauses[1].Type, "message": portableReplayCauses[1].Message},
			},
		}
	}
	lifecycle := func(seq int, kind, attempt string, fields map[string]any) map[string]any {
		fields["sequence"], fields["activity_execution_id"], fields["activity_type"] = 1, "act-1", "echo"
		fields["activity_attempt_id"] = attempt
		return portableTestEvent(seq, kind, start.Add(time.Duration(seq)*time.Second), fields)
	}
	body := map[string]any{
		"history_complete": true,
		"redaction":        map[string]any{"applied": false},
		"workflow": map[string]any{
			"workflow_type": "fixture.portable.causes", "instance_id": "fixture", "run_id": "run-1",
			"status": "completed", "last_history_sequence": 8, "started_at": start,
		},
		"payloads": map[string]any{
			"codec": "avro", "arguments": exportedPayload{Available: true, Data: json.RawMessage(`"` + arguments + `"`)},
			"output": exportedPayload{Available: true, Codec: "avro", Data: json.RawMessage(`"` + result + `"`)},
		},
		"history_events": []map[string]any{
			portableTestEvent(1, "StartAccepted", start, map[string]any{}),
			portableTestEvent(2, "WorkflowStarted", start, map[string]any{}),
			lifecycle(3, "ActivityScheduled", "", map[string]any{"activity": map[string]any{"arguments": avroEnvelope{Codec: "avro", Blob: arguments}}}),
			lifecycle(4, "ActivityStarted", "attempt-1", map[string]any{}),
			lifecycle(5, "ActivityRetryScheduled", "attempt-1", map[string]any{"exception": exception()}),
			lifecycle(6, "ActivityStarted", "attempt-2", map[string]any{}),
			lifecycle(7, "ActivityFailed", "attempt-2", map[string]any{
				"exception": exception(), "exception_type": "ledger.limit_exceeded", "message": "The ledger limit was exceeded",
				"failure_id": "failure-1", "non_retryable": true,
			}),
			portableTestEvent(8, "WorkflowCompleted", start.Add(8*time.Second), map[string]any{"output": avroEnvelope{Codec: "avro", Blob: result}}),
		},
	}
	if tracked {
		first, last := 3, 8
		body["workflow_task_turns"] = []workflowTaskTurn{
			{Sequence: 1, HistoryStart: 2, HistoryEnd: &first}, {Sequence: 2, HistoryStart: 7, HistoryEnd: &last},
		}
		body["workflow_task_turn_inputs"] = []workflowTaskTurnInput{{HistorySequence: 7, TurnSequence: 2}}
	}
	return body
}

func portableTestEvent(sequence int, kind string, at time.Time, payload map[string]any) map[string]any {
	return map[string]any{"type": kind, "sequence": sequence, "recorded_at": at, "payload": payload}
}

func portableCauseException(body map[string]any, sequence int) map[string]any {
	return body["history_events"].([]map[string]any)[sequence-1]["payload"].(map[string]any)["exception"].(map[string]any)
}

func signedPortableReplayFixture(t *testing.T, body map[string]any, signingKey string) []byte {
	t.Helper()
	outer := map[string]any{"schema": portableHistorySchema, "schema_version": 1, "replay_body": body}
	raw, err := json.Marshal(outer)
	if err != nil {
		t.Fatal(err)
	}
	value, err := decodeHistoryJSON(raw)
	if err != nil {
		t.Fatal(err)
	}
	canonical, err := encodeHistoryCanonicalJSON(value)
	if err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256(canonical)
	integrity := map[string]string{
		"canonicalization": "json-recursive-ksort-v1", "checksum_algorithm": "sha256", "checksum": hex.EncodeToString(digest[:]),
	}
	if signingKey != "" {
		mac := hmac.New(sha256.New, []byte(signingKey))
		_, _ = mac.Write(canonical)
		integrity["signature_algorithm"], integrity["signature"] = "hmac-sha256", hex.EncodeToString(mac.Sum(nil))
	}
	outer["integrity"] = integrity
	raw, err = json.Marshal(outer)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}
