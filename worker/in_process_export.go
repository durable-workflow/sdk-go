package worker

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
	"time"
	"unicode/utf16"

	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/worker/internal/failure"
)

func (history inProcessHistory) export(workflowType string, startedAt time.Time, arguments, result string, failed *failure.Application) ([]byte, error) {
	fingerprint := hex.EncodeToString(avro.SchemaFingerprint[:])
	memo, err := avro.EncodeBlob(avro.Map(nil))
	if err != nil {
		return nil, fmt.Errorf("encode in-process memo: %w", err)
	}
	capturedAt := history.events[len(history.events)-1].Recorded
	identity := sha256.Sum256([]byte(startedAt.Format(time.RFC3339Nano) + "\x00" + workflowType + "\x00" + arguments))
	runID := fmt.Sprintf("in-process-%x", identity[:16])
	status := "running"
	var closedAt any
	output := map[string]any{"available": false, "codec": nil, "data": nil}
	failures := []map[string]any{}
	outputEntry := inProcessMissingPayloadEntry("payloads.output.data")
	if result != "" {
		status, closedAt = "completed", capturedAt
		output = map[string]any{"available": true, "codec": "avro", "data": result}
		outputEntry = inProcessPayloadEntry("payloads.output.data", fingerprint)
	}
	if failed != nil {
		status, closedAt = "failed", capturedAt
		fields := map[string]any{
			"source_kind": "workflow_run", "source_id": runID, "failure_category": "application",
			"exception_class": "ApplicationError", "message": failed.Message, "non_retryable": failed.NonRetryable,
		}
		row := map[string]any{
			"id": runID + "-failure", "propagation_kind": "terminal", "handled": false,
			"file": nil, "line": 0, "trace_preview": nil, "created_at": capturedAt, "updated_at": capturedAt,
		}
		for key, value := range fields {
			row[key] = value
		}
		failures = append(failures, row)
		fields["exception_type"] = failed.Type
		fields["exception"] = failed
		fields["failure_id"] = row["id"]
		if err := history.record("WorkflowFailed", capturedAt, fields); err != nil {
			return nil, err
		}
	}

	events := make([]map[string]any, len(history.events))
	for index, event := range history.events {
		events[index] = map[string]any{
			"id": fmt.Sprintf("%s-%d", runID, event.Sequence), "type": event.Kind,
			"sequence": event.Sequence, "recorded_at": event.Recorded, "payload": event.Payload,
		}
	}
	payloads := []map[string]any{
		inProcessPayloadEntry("workflow.memo_payload", fingerprint),
		inProcessPayloadEntry("payloads.arguments.data", fingerprint),
		outputEntry,
	}
	for index, activity := range history.activities {
		for _, field := range []string{"arguments", "result"} {
			path := fmt.Sprintf("activities.%d.%s", index, field)
			entry := inProcessMissingPayloadEntry(path)
			if activity[field] != nil {
				entry = inProcessPayloadEntry(path, fingerprint)
			}
			payloads = append(payloads, entry)
		}
	}
	bundle := map[string]any{
		"schema": "durable-workflow.v2.history-export", "schema_version": 2, "history_complete": closedAt != nil,
		"exported_at": capturedAt,
		"redaction":   map[string]bool{"applied": false},
		"workflow": map[string]any{
			"instance_id": runID, "run_id": runID, "workflow_type": workflowType, "status": status,
			"source_runtime": "go", "source_process_class": "in_process_test",
			"started_at": startedAt, "closed_at": closedAt, "last_history_sequence": len(events),
			"memo": []any{}, "memo_payload": avroEnvelope{Codec: "avro", Blob: memo},
		},
		"payloads": map[string]any{
			"codec":     "avro",
			"arguments": map[string]any{"available": true, "data": arguments},
			"output":    output,
		},
		"history_events": events,
		"commands":       []any{},
		"signals":        []any{},
		"updates":        []any{},
		"tasks":          []any{},
		"activities":     append([]map[string]any{}, history.activities...),
		"timers":         append([]map[string]any{}, history.timers...),
		"failures":       failures,
		"links":          map[string]any{"parents": []any{}, "children": []any{}},
		"codec_schemas": map[string]any{"avro": map[string]any{
			"encoding": "base64-avro-single-object", "framing": "single_object",
			"magic_hex": "c301", "current_fingerprint": fingerprint,
			"writer_schemas": map[string]any{fingerprint: map[string]string{
				"schema": avro.SchemaJSON, "fingerprint": "crc64-avro:" + fingerprint,
			}},
		}},
		"payload_manifest": map[string]any{"version": 1, "entries": payloads},
	}
	checksum, err := inProcessHistoryChecksum(bundle)
	if err != nil {
		return nil, err
	}
	bundle["integrity"] = map[string]string{
		"canonicalization":   "json-recursive-ksort-v1",
		"checksum_algorithm": "sha256",
		"checksum":           checksum,
	}
	return json.Marshal(bundle)
}

func inProcessPayloadEntry(path, fingerprint string) map[string]any {
	return map[string]any{
		"path": path, "codec": "avro", "available": true, "redacted": false,
		"encoding": "base64-avro-single-object", "avro_framing": "single_object", "avro_prefix_hex": "c301",
		"writer_schema": avro.SchemaJSON, "writer_schema_fingerprint": "crc64-avro:" + fingerprint,
	}
}

func inProcessMissingPayloadEntry(path string) map[string]any {
	return map[string]any{
		"path": path, "codec": "avro", "available": false, "redacted": false, "diagnostic": "payload_missing",
	}
}

// A test export uses only integral JSON numbers and fixed ASCII object keys.
// Decode the payload objects before hashing so their keys are sorted with the
// same JSON encoder used for the rest of the bundle.
func inProcessHistoryChecksum(bundle map[string]any) (string, error) {
	wire, err := json.Marshal(bundle)
	if err != nil {
		return "", err
	}
	var decoded any
	decoder := json.NewDecoder(bytes.NewReader(wire))
	decoder.UseNumber()
	if err := decoder.Decode(&decoded); err != nil {
		return "", err
	}
	var sorted bytes.Buffer
	encoder := json.NewEncoder(&sorted)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(decoded); err != nil {
		return "", err
	}

	var canonical strings.Builder
	for _, char := range strings.TrimSuffix(sorted.String(), "\n") {
		switch {
		case char < 128:
			canonical.WriteRune(char)
		case char <= 0xffff:
			fmt.Fprintf(&canonical, "\\u%04x", char)
		default:
			high, low := utf16.EncodeRune(char)
			fmt.Fprintf(&canonical, "\\u%04x\\u%04x", high, low)
		}
	}
	return fmt.Sprintf("%x", sha256.Sum256([]byte(canonical.String()))), nil
}
