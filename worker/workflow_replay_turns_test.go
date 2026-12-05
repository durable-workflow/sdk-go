package worker

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/internal/workflowcontext"
	"go.durable-workflow.com/sdk/workflow"
)

func TestColdReplayDispatchesInputToItsRecordedTurn(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(map[string]any)
		want   string
	}{
		{name: "recorded outcome skips an empty turn"},
		{
			name:   "missing application",
			change: func(bundle map[string]any) { bundle["workflow_task_turn_inputs"] = []any{} },
			want:   "has no input application on a later workflow turn",
		},
		{
			name: "inconsistent earlier turn",
			change: func(bundle map[string]any) {
				bundle["workflow_task_turn_inputs"] = []workflowTaskTurnInput{{HistorySequence: 4, TurnSequence: 2}}
			},
			want: "does not name a recorded application",
		},
		{
			name:   "omitted input stream",
			change: func(bundle map[string]any) { delete(bundle, "workflow_task_turn_inputs") },
			want:   "requires recorded input applications",
		},
		{
			name:   "open last turn",
			change: func(bundle map[string]any) { bundle["workflow_task_turns"].([]workflowTaskTurn)[2].HistoryEnd = nil },
			want:   "requires a closed final turn",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bundle := trackedTimerBundle(t)
			if tc.change != nil {
				tc.change(bundle)
			}
			raw, err := json.Marshal(bundle)
			if err != nil {
				t.Fatal(err)
			}
			var registry Registry
			ran := false
			ref := durableworkflow.Workflow[durableworkflow.Unit, string]("fixture.timer")
			if err := RegisterWorkflow(&registry, ref, func(ctx workflow.Context, _ durableworkflow.Unit) (string, error) {
				ran = true
				source := workflowcontext.Source{File: "timer.go", Line: 17}
				if patched, err := workflowcontext.PatchDecision(ctx, "legacy-branch", source); patched || err != nil {
					return "", errors.New("the earlier turn did not preserve its unmarked branch")
				}
				if err := workflow.Sleep(ctx, time.Second); err != nil {
					return "", err
				}
				if patched, err := workflowcontext.PatchDecision(ctx, "legacy-branch", source); patched || err != nil {
					return "", errors.New("the resuming turn changed the earlier decision")
				}
				if patched, err := workflowcontext.PatchDecision(ctx, "recorded-branch", source); !patched || err != nil {
					return "", errors.New("the resuming turn did not apply its recorded marker")
				}
				if patched, err := workflowcontext.PatchDecision(ctx, "unmarked-tail", source); patched || err != nil {
					return "", errors.New("the last closed turn did not preserve its unmarked tail")
				}
				return "same", nil
			}); err != nil {
				t.Fatal(err)
			}
			err = ReplayExport(t.Context(), &registry, raw)
			if tc.want == "" {
				if err != nil || !ran {
					t.Fatalf("tracked cold replay failed: %v", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.want) || ran {
				t.Fatalf("invalid history ran=%t, error=%v", ran, err)
			}
		})
	}
}

func trackedTimerBundle(t *testing.T) map[string]any {
	t.Helper()
	start := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	fired := timerEvent(4, "TimerFired", 1, "timer-1", 1, start.Add(time.Second))
	raw := timerBundle(t, start, timerEvent(3, "TimerScheduled", 1, "timer-1", 1, start), fired)
	var bundle map[string]any
	if err := json.Unmarshal(raw, &bundle); err != nil {
		t.Fatal(err)
	}
	events := bundle["history_events"].([]any)
	completion := events[4].(map[string]any)
	completion["sequence"] = 6
	marker := map[string]any{
		"type": "VersionMarkerRecorded", "sequence": 5, "recorded_at": fired.Recorded,
		"payload": map[string]any{"sequence": 2, "change_id": "recorded-branch", "version": 1, "min_supported": -1, "max_supported": 1},
	}
	bundle["history_events"] = append(events[:4], marker, completion)
	bundle["workflow"].(map[string]any)["last_history_sequence"] = 6
	firstCut, finalCut := 3, 6
	bundle["schema_version"] = 3
	bundle["workflow_task_turns"] = []workflowTaskTurn{
		{Sequence: 1, HistoryStart: 2, HistoryEnd: &firstCut},
		{Sequence: 2, HistoryStart: 3, HistoryEnd: &firstCut},
		{Sequence: 3, HistoryStart: 4, HistoryEnd: &finalCut},
	}
	bundle["workflow_task_turn_inputs"] = []workflowTaskTurnInput{{HistorySequence: 4, TurnSequence: 3}}
	return bundle
}
