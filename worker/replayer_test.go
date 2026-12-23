package worker

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"testing/fstest"
	"time"

	"go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/workflow"
)

func TestReplayExportBindsAnEmptyArgumentListOnlyToUnit(t *testing.T) {
	data, err := os.ReadFile("../testdata/replay-regressions/empty-unit-workflow-arguments.json")
	if err != nil {
		t.Fatal(err)
	}
	var fixture struct {
		Workflow struct {
			Type      string
			Arguments json.RawMessage
		}
		History  []exportedHistoryEvent
		Expected struct{ Result string }
	}
	if err := json.Unmarshal(data, &fixture); err != nil || len(fixture.History) != 3 {
		t.Fatalf("invalid workflow entry fixture: %v", err)
	}
	var terminal struct{ Output avroEnvelope }
	if err := json.Unmarshal(fixture.History[2].Payload, &terminal); err != nil {
		t.Fatal(err)
	}
	bundle, err := json.Marshal(map[string]any{
		"schema": "durable-workflow.v2.history-export", "schema_version": 2, "history_complete": true,
		"redaction": map[string]bool{"applied": false},
		"workflow": map[string]any{"workflow_type": fixture.Workflow.Type, "status": "completed",
			"started_at": fixture.History[1].Recorded, "last_history_sequence": len(fixture.History)},
		"payloads": map[string]any{
			"codec":     "avro",
			"arguments": map[string]any{"available": true, "data": fixture.Workflow.Arguments},
			"output":    map[string]any{"available": true, "codec": terminal.Output.Codec, "data": terminal.Output.Blob},
		},
		"history_events": fixture.History,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Run("Unit workflow", func(t *testing.T) {
		var registry Registry
		ref := durableworkflow.Workflow[durableworkflow.Unit, string](fixture.Workflow.Type)
		if err := RegisterWorkflow(&registry, ref, func(workflow.Context, durableworkflow.Unit) (string, error) {
			return fixture.Expected.Result, nil
		}); err != nil {
			t.Fatal(err)
		}
		if err := ReplayExport(t.Context(), &registry, bundle); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("unrelated empty struct", func(t *testing.T) {
		type input struct{}
		var registry Registry
		ref := durableworkflow.Workflow[input, string](fixture.Workflow.Type)
		if err := RegisterWorkflow(&registry, ref, func(workflow.Context, input) (string, error) {
			t.Error("workflow with a required input ran with no arguments")
			return fixture.Expected.Result, nil
		}); err != nil {
			t.Fatal(err)
		}
		if err := ReplayExport(t.Context(), &registry, bundle); err == nil || err.Error() != "Go handlers require exactly one input argument" {
			t.Fatalf("expected an arity refusal, got %v", err)
		}
	})
}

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
		{name: "changed step", value: "same"},
		{name: "changed output", delay: time.Second, value: "different"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var registry Registry
			if err := RegisterWorkflow(&registry, ref, func(ctx workflow.Context, _ durableworkflow.Unit) (string, error) {
				_, sourceFile, sourceLine, _ = runtime.Caller(0)
				if tc.delay == 0 {
					_, err := workflow.SideEffect(ctx, func() (string, error) { return "", nil })
					return tc.value, err
				}
				if err := workflow.Sleep(ctx, tc.delay); err != nil {
					return "", err
				}
				return tc.value, nil
			}); err != nil {
				t.Fatal(err)
			}

			err := ReplayExport(ctx, &registry, bundle)
			if tc.name == "unchanged" || tc.name == "changed delay" {
				if err != nil {
					t.Fatal(err)
				}
				return
			}
			var mismatch *ShapeMismatch
			if !errors.As(err, &mismatch) || filepath.Base(mismatch.File) != filepath.Base(sourceFile) {
				t.Fatalf("expected a source-linked mismatch, got %v", err)
			}
			if tc.name == "changed step" &&
				(mismatch.Sequence != 1 || mismatch.Line != sourceLine+2 ||
					mismatch.Reason != "recorded_command_mismatch" ||
					mismatch.Expected != "side effect" || mismatch.Recorded != "timer") {
				t.Fatalf("mismatch = %+v, authored line = %d", mismatch, sourceLine+2)
			}
		})
	}
}

func TestReplayExportMatchesResultWithDifferentAvroMapOrder(t *testing.T) {
	start := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	// The Python export encoded outcome before after. Go encodes after first.
	const recorded = "wwHioz3/VYAiNw4EDm91dGNvbWUKEmhlbGxvIEFkYQphZnRlcg4CIGFmdGVyLWNoZWNrcG9pbnQKEmhlbGxvIEFkYQAA"
	bundle := timerResultBundle(t, start, timerEvent(3, "TimerScheduled", 1, "timer-1", 1, start),
		timerEvent(4, "TimerFired", 1, "timer-1", 1, start.Add(time.Second)), recorded)
	type output struct {
		Outcome string            `json:"outcome"`
		After   map[string]string `json:"after"`
	}
	ref := durableworkflow.Workflow[durableworkflow.Unit, output]("fixture.timer")
	for _, name := range []string{"Ada", "Grace"} {
		var registry Registry
		result := output{Outcome: "hello " + name, After: map[string]string{"after-checkpoint": "hello Ada"}}
		if err := RegisterWorkflow(&registry, ref, func(ctx workflow.Context, _ durableworkflow.Unit) (output, error) {
			return result, workflow.Sleep(ctx, time.Second)
		}); err != nil {
			t.Fatal(err)
		}
		err := ReplayExport(t.Context(), &registry, bundle)
		if name == "Ada" && err != nil {
			t.Fatal(err)
		}
		if name == "Grace" {
			var mismatch *ShapeMismatch
			if !errors.As(err, &mismatch) || mismatch.Reason != "recorded_command_detail_mismatch" {
				t.Fatalf("changed map result error = %v", err)
			}
		}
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
	other := durableworkflow.Workflow[durableworkflow.Unit, string]("fixture.other")
	if err := RegisterWorkflow(&registry, other, func(workflow.Context, durableworkflow.Unit) (string, error) {
		return "same", nil
	}); err != nil {
		t.Fatal(err)
	}
	changed := bytes.Replace(good, []byte(`"fixture.timer"`), []byte(`"fixture.other"`), 1)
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

type nativeReplayActivityInput struct {
	Payload map[string]string
}

type nativeReplayOutput struct {
	Payload map[string]string
	Initial string
	After   string
}

func TestReplayPublishedNativeExport(t *testing.T) {
	const filename = "native-3.33.2-activity-timer-export.json"
	bundle, err := os.ReadFile(filepath.Join("testdata", filename))
	if err != nil {
		t.Fatal(err)
	}
	ref := durableworkflow.Workflow[durableworkflow.Unit, nativeReplayOutput]("fixture.timer")
	echo := durableworkflow.Activity[nativeReplayActivityInput, map[string]string]("fixture.echo")
	var registry Registry
	if err := RegisterWorkflow(&registry, ref, func(ctx workflow.Context, _ durableworkflow.Unit) (nativeReplayOutput, error) {
		initial := ctx.Now()
		result, err := workflow.CallActivity(ctx, echo, nativeReplayActivityInput{
			Payload: map[string]string{"0": "zero", "1": "one"},
		})
		if err != nil {
			return nativeReplayOutput{}, err
		}
		if err := workflow.Sleep(ctx, time.Second); err != nil {
			return nativeReplayOutput{}, err
		}
		return nativeReplayOutput{
			Payload: result,
			Initial: initial.Format(time.RFC3339Nano),
			After:   ctx.Now().Format(time.RFC3339Nano),
		}, nil
	}); err != nil {
		t.Fatal(err)
	}

	directory := fstest.MapFS{filename: &fstest.MapFile{Data: bundle}}
	limit := ReplayOptions{MaxBundleBytes: int64(len(bundle))}
	if err := ReplayExportWithOptions(t.Context(), &registry, bundle, limit); err != nil {
		t.Fatal(err)
	}
	if err := ReplayDirectoryWithOptions(t.Context(), &registry, directory, limit); err != nil {
		t.Fatal(err)
	}

	var reordered Registry
	var sourceFile string
	var sourceLine int
	if err := RegisterWorkflow(&reordered, ref, func(ctx workflow.Context, _ durableworkflow.Unit) (nativeReplayOutput, error) {
		_, sourceFile, sourceLine, _ = runtime.Caller(0)
		if err := workflow.Sleep(ctx, time.Second); err != nil {
			return nativeReplayOutput{}, err
		}
		result, err := workflow.CallActivity(ctx, echo, nativeReplayActivityInput{
			Payload: map[string]string{"0": "zero", "1": "one"},
		})
		return nativeReplayOutput{Payload: result}, err
	}); err != nil {
		t.Fatal(err)
	}
	err = ReplayDirectory(t.Context(), &reordered, directory)
	var mismatch *ShapeMismatch
	if !errors.As(err, &mismatch) || !strings.Contains(err.Error(), filename) ||
		mismatch.Reason != "recorded_command_mismatch" || mismatch.Sequence != 1 ||
		mismatch.Expected != "timer" || mismatch.Recorded != "activity" ||
		mismatch.File != sourceFile || mismatch.Line != sourceLine+1 {
		t.Fatalf("expected timer before activity at %s:%d, got %v", sourceFile, sourceLine+1, err)
	}
}

func TestReplayRejectsBundlesOverTheLimit(t *testing.T) {
	const filename = "bundle.json"
	bundle := []byte("{}\n")
	limit := ReplayOptions{MaxBundleBytes: 2}
	directory := fstest.MapFS{filename: &fstest.MapFile{Data: bundle}}

	var tooLarge *ExportTooLarge
	err := ReplayExportWithOptions(t.Context(), nil, bundle, limit)
	if !errors.As(err, &tooLarge) || tooLarge.File != "" || tooLarge.Limit != 2 {
		t.Fatalf("direct oversized export = %v", err)
	}
	err = ReplayDirectoryWithOptions(t.Context(), nil, directory, limit)
	if !errors.As(err, &tooLarge) || tooLarge.File != filename || tooLarge.Limit != 2 {
		t.Fatalf("directory oversized export = %v", err)
	}
}

func TestReplayExecutionDeadline(t *testing.T) {
	earliest := time.Now().Add(defaultReplayTimeout)
	defaultContext, cancel := replayExecutionContext(context.Background())
	defer cancel()
	deadline, ok := defaultContext.Deadline()
	if !ok || deadline.Before(earliest) || deadline.After(time.Now().Add(defaultReplayTimeout)) {
		t.Fatalf("default replay deadline = %v, present = %t", deadline, ok)
	}

	parentDeadline := time.Now().Add(time.Minute)
	parent, cancel := context.WithDeadline(t.Context(), parentDeadline)
	defer cancel()
	bounded, stop := replayExecutionContext(parent)
	defer stop()
	if got, ok := bounded.Deadline(); !ok || !got.Equal(parentDeadline) {
		t.Fatalf("replay deadline = %v, want caller deadline %v", got, parentDeadline)
	}
}

func timerBundle(t *testing.T, start time.Time, scheduled, fired historyEvent) []byte {
	t.Helper()
	return timerResultBundle(t, start, scheduled, fired, encodeHistoryValue(t, "same"))
}

func timerResultBundle(t *testing.T, start time.Time, scheduled, fired historyEvent, result string) []byte {
	t.Helper()
	arguments := encodeHistoryValue(t, []any{durableworkflow.Unit{}})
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
