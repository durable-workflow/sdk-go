package worker

import (
	"encoding/json"
	"errors"
	"testing"
	"time"

	"go.durable-workflow.com/sdk/internal/workflowcontext"
)

func TestRecordedNumericVersionUsesTheExactDecisionAndClock(t *testing.T) {
	start := time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC)
	at := start.Add(time.Second)
	later := at.Add(time.Second)
	history := []historyEvent{
		{Sequence: 1, Kind: "StartAccepted"},
		{Sequence: 2, Kind: "WorkflowStarted"},
		{Sequence: 3, Kind: "VersionMarkerRecorded", Recorded: at,
			Payload: json.RawMessage(`{"sequence":1,"change_id":"order","version":2,"min_supported":-1,"max_supported":4}`)},
		{Sequence: 4, Kind: "VersionMarkerRecorded", Recorded: later,
			Payload: json.RawMessage(`{"sequence":2,"change_id":"order","version":2,"min_supported":1,"max_supported":3}`)},
	}
	steps, err := collectWorkflowSteps(t.Context(), history, replayOptions{offline: true})
	if err != nil {
		t.Fatal(err)
	}
	r := workflowReplay{steps: steps, now: start}
	for i, want := range []struct {
		clock  time.Time
		cursor int
	}{{at, 1}, {later, 2}, {later, 2}} {
		version, err := r.readRecordedVersion("order", workflowcontext.Source{})
		if err != nil || version != 2 || r.now != want.clock || r.cursor != want.cursor {
			t.Fatalf("call %d returned version %d, error %v, clock %v, cursor %d", i, version, err, r.now, r.cursor)
		}
	}
}

func TestRecordedNumericVersionRequiresAnExplicitCompatibleMarker(t *testing.T) {
	at := time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name, version string
		want          int
		wantError     bool
	}{
		{"explicit zero", `"version":0,"min_supported":0,"max_supported":0`, 0, false},
		{"missing version", `"min_supported":0,"max_supported":0`, 0, true},
		{"missing minimum", `"version":0,"max_supported":0`, 0, true},
		{"outside bounds", `"version":4,"min_supported":0,"max_supported":3`, 0, true},
		{"staged marker", `"version":1,"min_supported":-1,"max_supported":1,"staged_workflow_patch":true`, 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			history := []historyEvent{
				{Sequence: 1, Kind: "StartAccepted"},
				{Sequence: 2, Kind: "WorkflowStarted"},
				{Sequence: 3, Kind: "VersionMarkerRecorded", Recorded: at,
					Payload: json.RawMessage(`{"sequence":1,"change_id":"order",` + tc.version + `}`)},
			}
			steps, err := collectWorkflowSteps(t.Context(), history, replayOptions{offline: true})
			if err != nil {
				t.Fatal(err)
			}
			r := workflowReplay{steps: steps, now: at}
			got, err := r.readRecordedVersion("order", workflowcontext.Source{})
			var mismatch *ShapeMismatch
			if tc.wantError {
				if !errors.As(err, &mismatch) || mismatch.Reason != "version_marker_incompatible_range" ||
					mismatch.HistorySequence != 3 || r.cursor != 0 {
					t.Fatalf("expected a range mismatch at event 3, got %v and cursor %d", err, r.cursor)
				}
			} else if err != nil || got != tc.want || r.cursor != 1 {
				t.Fatalf("version = %d, error = %v, cursor = %d", got, err, r.cursor)
			}
		})
	}
}
