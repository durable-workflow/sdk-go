package worker

import (
	"encoding/json"
	"errors"
	"os"
	"testing"
	"time"

	"go.durable-workflow.com/sdk/internal/workflowcontext"
)

func TestStagedPatchRetainsTheUnmarkedHistoricalTail(t *testing.T) {
	raw, err := os.ReadFile("testdata/staged-patch-tail.json")
	if err != nil {
		t.Fatal(err)
	}
	var fixture struct {
		ChangeID string             `json:"change_id"`
		Turns    []workflowTaskTurn `json:"workflow_task_turns"`
		Current  workflowTaskTurn   `json:"workflow_task_turn"`
	}
	if err := json.Unmarshal(raw, &fixture); err != nil || len(fixture.Turns) != 2 {
		t.Fatalf("invalid staged patch fixture: %v", err)
	}
	historical, next := fixture.Turns[0], fixture.Turns[1]
	if historical.HistoryEnd == nil || next.HistoryEnd != nil || fixture.Current != next ||
		historical.Sequence+1 != next.Sequence || *historical.HistoryEnd+1 != next.HistoryStart {
		t.Fatal("fixture must have a committed turn followed by one open turn")
	}
	source := workflowcontext.Source{File: "invoice.go", Line: 41}
	start := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	timer := replayStep{id: "timer-1", delay: 1, resolved: start.Add(time.Second)}
	r := workflowReplay{now: start, steps: []replayStep{timer}}
	if err := r.sleep(time.Second, source); err != nil || r.cursor != len(r.steps) {
		t.Fatalf("fixture did not consume the last historical command: %v", err)
	}
	for _, turn := range []workflowTaskTurn{historical, next} {
		active, err := r.stagedPatch(fixture.ChangeID, turn, stagedPatchActive, source)
		if err != nil || active || r.nextSequence() != 2 || len(r.prefix) != 0 {
			t.Fatalf("turn %d changed the unmarked decision or sequence: active=%t next=%d err=%v", turn.Sequence, active, r.nextSequence(), err)
		}
	}

	fresh := workflowReplay{}
	active, err := fresh.stagedPatch(fixture.ChangeID, fixture.Current, stagedPatchActive, source)
	if err != nil || !active || fresh.nextSequence() != 2 || len(fresh.prefix) != 1 {
		t.Fatalf("fresh turn did not record one active decision: active=%t next=%d err=%v", active, fresh.nextSequence(), err)
	}
	marker := fresh.prefix[0]
	if marker.Type != "record_version_marker" || marker.Version != 1 || marker.MinSupported != -1 ||
		marker.MaxSupported != 1 || marker.ChangeID != fixture.ChangeID {
		t.Fatalf("fresh turn emitted the wrong marker: %+v", marker)
	}
	if active, err = fresh.stagedPatch(fixture.ChangeID, fixture.Current, stagedPatchActive, source); err != nil || !active || len(fresh.prefix) != 1 {
		t.Fatal("a repeated active decision must reuse the first marker")
	}
	future, err := recordedPatchMarker(historyEvent{Sequence: next.HistoryStart + 1, Recorded: start}, &marker.workflowPatchMarker)
	if err != nil {
		t.Fatal(err)
	}
	cold := workflowReplay{steps: []replayStep{future}}
	if active, err := cold.stagedPatch(fixture.ChangeID, historical, stagedPatchActive, source); err != nil || active || cold.cursor != 0 {
		t.Fatalf("historical turn consumed a future marker: active=%t cursor=%d err=%v", active, cold.cursor, err)
	}
}

func TestStagedPatchHandlesAnInactiveClaimAndRecordedVersion(t *testing.T) {
	source := workflowcontext.Source{File: "invoice.go", Line: 41}
	open := workflowTaskTurn{Sequence: 1, HistoryStart: 1}
	r := workflowReplay{}
	if active, err := r.stagedPatch("older-retry-order", open, stagedPatchUnready, source); err != nil || active || len(r.prefix) != 0 {
		t.Fatal("unready patch advanced the command sequence")
	}
	if active, err := r.stagedPatch("invoice-retry-order", open, stagedPatchInactive, source); err != nil || active ||
		len(r.prefix) != 1 || r.prefix[0].Version != -1 {
		t.Fatal("ready inactive patch did not record one legacy marker")
	}
	start := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	history := []historyEvent{
		{Sequence: 1, Kind: "StartAccepted"},
		{Sequence: 2, Kind: "WorkflowStarted"},
		{Sequence: 3, Kind: "VersionMarkerRecorded", Recorded: start,
			Payload: json.RawMessage(`{"sequence":1,"change_id":"invoice-retry-order","version":-1,"min_supported":-1,"max_supported":1}`)},
	}
	steps, err := collectWorkflowSteps(t.Context(), history, replayOptions{})
	if err != nil {
		t.Fatal(err)
	}
	cold := workflowReplay{steps: steps, now: start}
	if active, err := cold.stagedPatch("invoice-retry-order", open, stagedPatchActive, source); err != nil || active ||
		cold.nextSequence() != 2 || len(cold.prefix) != 0 {
		t.Fatal("cold replay replaced the recorded legacy decision with activation")
	}
	steps[0].patch.MaxSupported = 2
	mismatch := workflowReplay{steps: steps, now: start}
	_, err = mismatch.stagedPatch("invoice-retry-order", open, stagedPatchActive, source)
	var refusal *ShapeMismatch
	if !errors.As(err, &refusal) || refusal.Reason != "version_marker_incompatible_range" || mismatch.cursor != 0 {
		t.Fatalf("invalid historical range must remain a replay mismatch: %v", err)
	}
}
