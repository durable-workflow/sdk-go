package worker

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"testing/fstest"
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

func TestReplayDirectoryNamesTheFirstDivergingExport(t *testing.T) {
	start := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	ref := durableworkflow.Workflow[durableworkflow.Unit, string]("fixture.timer")
	var registry Registry
	if err := RegisterWorkflow(&registry, ref, func(ctx workflow.Context, _ durableworkflow.Unit) (string, error) {
		return "same", workflow.Sleep(ctx, time.Second)
	}); err != nil {
		t.Fatal(err)
	}
	good := timerBundle(t, start, timerEvent(3, "TimerScheduled", 1, "timer-1", 1, start),
		timerEvent(4, "TimerFired", 1, "timer-1", 1, start.Add(time.Second)))
	changed := timerBundle(t, start, timerEvent(3, "TimerScheduled", 1, "timer-1", 2, start),
		timerEvent(4, "TimerFired", 1, "timer-1", 2, start.Add(2*time.Second)))
	directory := fstest.MapFS{
		"first.json":       &fstest.MapFile{Data: good},
		"second.json":      &fstest.MapFile{Data: good},
		"README.md":        &fstest.MapFile{Data: []byte("ignored")},
		"sub/ignored.json": &fstest.MapFile{Data: []byte("ignored")},
	}
	if err := ReplayDirectory(context.Background(), &registry, directory); err != nil {
		t.Fatal(err)
	}
	directory["second.json"].Data = changed
	directory["third.json"] = &fstest.MapFile{Data: []byte("bad JSON")}
	err := ReplayDirectory(context.Background(), &registry, directory)
	var mismatch *ShapeMismatch
	if !errors.As(err, &mismatch) || !strings.Contains(err.Error(), "second.json") || mismatch.Sequence != 1 {
		t.Fatalf("unexpected directory replay error %v", err)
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
