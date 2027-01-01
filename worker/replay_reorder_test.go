package worker

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	"go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/workflow"
)

func TestReorderedActivityResultFailsAtSameRecordedCommand(t *testing.T) {
	data, err := os.ReadFile("../testdata/replay-regressions/reordered-activity-results-after-checkpoint.json")
	if err != nil {
		t.Fatal(err)
	}
	var fixture struct {
		Workflow        struct{ Type string }
		History         []exportedHistoryEvent
		ExpectedFailure struct{ Type string } `json:"expected_failure"`
	}
	if err := json.Unmarshal(data, &fixture); err != nil || len(fixture.History) != 11 {
		t.Fatalf("invalid activity result reorder fixture: %v", err)
	}
	data, err = os.ReadFile("testdata/reordered-activity-results-after-checkpoint-report.json")
	if err != nil {
		t.Fatal(err)
	}
	var expected map[string]any
	if err := json.Unmarshal(data, &expected); err != nil {
		t.Fatalf("invalid expected shape mismatch report: %v", err)
	}
	first := durableworkflow.Activity[durableworkflow.Unit, bool]("fixture.first")
	second := durableworkflow.Activity[durableworkflow.Unit, bool]("fixture.second")
	author := func(ctx workflow.Context, unit durableworkflow.Unit) (bool, error) {
		firstResult, err := workflow.CallActivity(ctx, first, unit)
		if err != nil {
			return false, err
		}
		if !firstResult {
			return false, workflow.Sleep(ctx, time.Second)
		}
		secondResult, err := workflow.CallActivity(ctx, second, unit)
		if err != nil {
			return false, err
		}
		return !secondResult, workflow.Sleep(ctx, time.Second)
	}
	var registry Registry
	ref := durableworkflow.Workflow[durableworkflow.Unit, bool](fixture.Workflow.Type)
	if err := RegisterWorkflow(&registry, ref, author); err != nil {
		t.Fatal(err)
	}
	const decisionSequence = 6
	assertMismatch := func(path string, err error) {
		t.Helper()
		var mismatch *ShapeMismatch
		if !errors.As(err, &mismatch) || mismatch.Sequence != 2 {
			t.Fatalf("%s should report a shape mismatch at command 2, got %v", path, err)
		}
		report, ok := mismatch.ConformanceReport()
		if !ok || report.Type != fixture.ExpectedFailure.Type {
			t.Fatalf("%s did not produce a conformance report: %v", path, mismatch)
		}
		encoded, err := json.Marshal(report)
		if err != nil {
			t.Fatal(err)
		}
		var fields map[string]any
		if err := json.Unmarshal(encoded, &fields); err != nil || !reflect.DeepEqual(fields, expected) {
			t.Fatalf("%s mismatch report = %s, want %v (error=%v)", path, encoded, expected, err)
		}
	}
	claim := newWorkflowClaimFixture(t)
	claim.Clock.Start = fixture.History[1].Recorded
	claim.LastSequence = len(fixture.History) - 1
	claim.Events = nil
	for _, event := range fixture.History[:claim.LastSequence] {
		event.Kind = event.Type
		claim.Events = append(claim.Events, event.historyEvent)
	}
	var reports atomic.Int32
	registration := newWorkflowTaskHTTPWorker(t, author, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case workflowTaskPath + "/poll":
			writeWorkflowClaimFixture(w, claim)
		case workflowFixturePath + "/fail":
			reports.Add(1)
			var report struct {
				workflowFence
				Failure workflowTaskFailure `json:"failure"`
			}
			if err := json.NewDecoder(r.Body).Decode(&report); err != nil || report.workflowFence != claim.workflowFence ||
				report.Failure.Reason != "recorded_command_mismatch" || report.Failure.Sequence != decisionSequence ||
				report.Failure.Message != "Go workflow command does not match history: "+report.Failure.StackTrace+". Run the code that this run started with, or keep the old path for it with workflow.GetVersion." {
				t.Errorf("unexpected fenced mismatch report: %+v, %v", report, err)
			}
			_, _ = io.WriteString(w, `{"recorded":true}`)
		default:
			t.Errorf("replacement authored an unexpected request: %s", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	})
	worked, err := registration.RunOneWorkflow(t.Context())
	if !worked || reports.Load() != 1 {
		t.Fatalf("worker polled=%t, sent %d fault reports, error=%v", worked, reports.Load(), err)
	}
	assertMismatch("live worker", err)

	// The offline entry point verifies the export envelope before running the
	// same command matcher. Preserve the original terminal payload in it.
	var terminal struct{ Output avroEnvelope }
	if err := json.Unmarshal(fixture.History[len(fixture.History)-1].Payload, &terminal); err != nil {
		t.Fatal(err)
	}
	bundle, err := json.Marshal(map[string]any{
		"schema": "durable-workflow.v2.history-export", "schema_version": 2, "history_complete": true,
		"redaction": map[string]bool{"applied": false},
		"workflow": map[string]any{"workflow_type": fixture.Workflow.Type, "status": "completed",
			"started_at": claim.Clock.Start, "last_history_sequence": len(fixture.History)},
		"payloads": map[string]any{
			"codec":     "avro",
			"arguments": map[string]any{"available": true, "data": claim.Arguments},
			"output":    map[string]any{"available": true, "codec": "avro", "data": terminal.Output.Blob},
		},
		"history_events": fixture.History,
	})
	if err != nil {
		t.Fatal(err)
	}
	assertMismatch("offline replay", ReplayExport(t.Context(), &registry, bundle))
}

func TestShapeMismatchConformanceReportCommandNames(t *testing.T) {
	// These expected names are members of the shared replay set's command_type enum.
	for _, test := range []struct {
		recordedKind, replayedKind string
		recorded, replayed         string
	}{
		{"activity", "timer", "schedule_activity", "start_timer"},
		{"signal", "condition wait", "open_signal_wait", "open_condition_wait"},
		{"side effect", "continue_as_new", "record_side_effect", "continue_as_new"},
	} {
		t.Run(test.recorded+"/"+test.replayed, func(t *testing.T) {
			mismatch := &ShapeMismatch{HistorySequence: 3, Reason: "recorded_command_mismatch", Recorded: test.recordedKind, Expected: test.replayedKind}
			want := ShapeMismatchReport{Type: "workflow_history_shape_mismatch", HistorySequence: 3, Recorded: test.recorded, Replayed: test.replayed}
			if got, ok := mismatch.ConformanceReport(); !ok || got != want {
				t.Fatalf("conformance report = %+v, available=%t, want %+v", got, ok, want)
			}
		})
	}
}

func TestShapeMismatchConformanceReportRequiresARecordedCommandChange(t *testing.T) {
	const reason = "recorded_command_mismatch"
	for _, test := range []struct {
		name     string
		mismatch *ShapeMismatch
	}{
		{name: "nil"},
		{name: "command detail", mismatch: &ShapeMismatch{HistorySequence: 3, Reason: "recorded_command_detail_mismatch", Recorded: "activity", Expected: "timer"}},
		{name: "missing position", mismatch: &ShapeMismatch{Reason: reason, Recorded: "activity", Expected: "timer"}},
		{name: "unknown recorded kind", mismatch: &ShapeMismatch{HistorySequence: 3, Reason: reason, Recorded: "unknown", Expected: "timer"}},
		{name: "unknown replayed kind", mismatch: &ShapeMismatch{HistorySequence: 3, Reason: reason, Recorded: "activity", Expected: "unknown"}},
		{name: "same kinds", mismatch: &ShapeMismatch{HistorySequence: 3, Reason: reason, Recorded: "activity", Expected: "activity"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			if got, ok := test.mismatch.ConformanceReport(); ok || got != (ShapeMismatchReport{}) {
				t.Fatalf("unexpected conformance report: %+v, available=%t", got, ok)
			}
		})
	}
}
