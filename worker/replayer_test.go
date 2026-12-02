package worker

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/durable-workflow/sdk-go"
	"github.com/durable-workflow/sdk-go/workflow"
)

func TestReplayExportMatchesLiveCommandsAndReportsAuthoredLine(t *testing.T) {
	start := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	scheduled := timerEvent(3, "TimerScheduled", 1, "timer-1", 1, start)
	fired := timerEvent(4, "TimerFired", 1, "timer-1", 1, start.Add(time.Second))
	bundle := timerBundle(t, start, scheduled, fired)
	ref := durableworkflow.Workflow[durableworkflow.Unit, string]("fixture.timer")
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	var sourceFile string
	var sourceLine int
	cases := []struct {
		name  string
		delay time.Duration
		value string
	}{
		{name: "unchanged", delay: time.Second, value: "same"},
		{name: "changed delay", delay: 2 * time.Second, value: "same"},
		{name: "changed output", delay: time.Second, value: "different"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var registry Registry
			if err := RegisterWorkflow(&registry, ref, func(ctx workflow.Context, _ durableworkflow.Unit) (string, error) {
				_, sourceFile, sourceLine, _ = runtime.Caller(0)
				if err := workflow.Sleep(ctx, tc.delay); err != nil {
					return "", err
				}
				return tc.value, nil
			}); err != nil {
				t.Fatal(err)
			}

			err := ReplayExport(ctx, &registry, bundle)
			if tc.name == "unchanged" {
				if err != nil {
					t.Fatal(err)
				}
				return
			}
			var mismatch *ShapeMismatch
			if !errors.As(err, &mismatch) || filepath.Base(mismatch.File) != filepath.Base(sourceFile) {
				t.Fatalf("expected a source-linked mismatch, got %v", err)
			}
			if tc.name == "changed delay" &&
				(mismatch.Sequence != 1 || mismatch.Line != sourceLine+1 ||
					mismatch.Expected != "timer with 2s delay" || mismatch.Recorded != "timer with 1s delay") {
				t.Fatalf("mismatch = %+v, authored line = %d", mismatch, sourceLine+1)
			}
		})
	}
}

func timerBundle(t *testing.T, start time.Time, scheduled, fired historyEvent) []byte {
	t.Helper()
	arguments := encodeHistoryValue(t, []any{durableworkflow.Unit{}})
	result := encodeHistoryValue(t, "same")
	event := func(typ string, seq int, at time.Time, payload any) map[string]any {
		return map[string]any{"type": typ, "sequence": seq, "recorded_at": at, "payload": payload}
	}
	doc := map[string]any{
		"schema": "durable-workflow.v2.history-export", "schema_version": 2,
		"history_complete": true, "redaction": map[string]bool{"applied": false},
		"workflow": map[string]any{
			"workflow_type": "fixture.timer", "status": "completed",
			"started_at": start, "last_history_sequence": 5,
		},
		"payloads": map[string]any{
			"codec":     "avro",
			"arguments": map[string]any{"available": true, "data": arguments},
			"output":    map[string]any{"available": true, "codec": "avro", "data": result},
		},
		"history_events": []any{
			event("StartAccepted", 1, start, nil),
			event("WorkflowStarted", 2, start, nil),
			event(scheduled.Kind, scheduled.Sequence, scheduled.Recorded, scheduled.Payload),
			event(fired.Kind, fired.Sequence, fired.Recorded, fired.Payload),
			event("WorkflowCompleted", 5, fired.Recorded, map[string]any{"output": avroEnvelope{Codec: "avro", Blob: result}}),
		},
	}
	bundle, err := json.Marshal(doc)
	if err != nil {
		t.Fatal(err)
	}
	return bundle
}

func TestReplayExportPreservesClassifiedFailure(t *testing.T) {
	start := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	doc := map[string]any{
		"schema": "durable-workflow.v2.history-export", "schema_version": 2,
		"history_complete": true, "redaction": map[string]bool{"applied": false},
		"workflow": map[string]any{
			"workflow_type": "fixture.failure", "status": "failed", "started_at": start, "last_history_sequence": 3,
		},
		"payloads": map[string]any{
			"codec":     "avro",
			"arguments": map[string]any{"available": true, "data": encodeHistoryValue(t, []any{durableworkflow.Unit{}})},
			"output":    map[string]any{"available": false, "data": nil},
		},
		"history_events": []map[string]any{
			{"type": "StartAccepted", "sequence": 1, "recorded_at": start},
			{"type": "WorkflowStarted", "sequence": 2, "recorded_at": start},
			{"type": "WorkflowFailed", "sequence": 3, "recorded_at": start, "payload": map[string]any{
				"exception_type": "FixtureDeclined", "message": "inner", "non_retryable": true,
				"exception": map[string]any{"details": avroEnvelope{Codec: "avro", Blob: encodeHistoryValue(t, "detail")}},
			}},
		},
	}
	export, err := json.Marshal(doc)
	if err != nil {
		t.Fatal(err)
	}
	ref := durableworkflow.Workflow[durableworkflow.Unit, string]("fixture.failure")
	registry := func(nonRetryable bool) *Registry {
		t.Helper()
		var registry Registry
		err := RegisterWorkflow(&registry, ref, func(workflow.Context, durableworkflow.Unit) (string, error) {
			return "", &durableworkflow.ApplicationError{
				Type: "FixtureDeclined", Message: " inner ", NonRetryable: nonRetryable, Details: "detail",
			}
		})
		if err != nil {
			t.Fatal(err)
		}
		return &registry
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := ReplayExport(ctx, registry(true), export); err != nil {
		t.Fatalf("replaying recorded failure: %v", err)
	}
	var mismatch *ShapeMismatch
	if err := ReplayExport(ctx, registry(false), export); !errors.As(err, &mismatch) ||
		mismatch.reason != "recorded_command_detail_mismatch" {
		t.Fatalf("changed retry decision returned %v", err)
	}
}
