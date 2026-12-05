package worker

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"go.durable-workflow.com/sdk"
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
			name: "a repair record within the resumed turn leaves replay unchanged",
			change: func(bundle map[string]any) {
				events := bundle["history_events"].([]any)
				completion := events[6].(map[string]any)
				completion["sequence"] = 8
				bundle["history_events"] = append(events[:6], map[string]any{
					"type": "RepairRequested", "sequence": 7, "recorded_at": completion["recorded_at"],
					"payload": map[string]any{"command_type": "repair", "outcome": "repair_dispatched"},
				}, completion)
				finalCut := 8
				bundle["workflow"].(map[string]any)["last_history_sequence"] = finalCut
				bundle["workflow_task_turns"].([]workflowTaskTurn)[2].HistoryEnd = &finalCut
			},
		},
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
				if workflow.Patched(ctx, "legacy-branch") {
					return "", errors.New("the earlier turn did not preserve its unmarked branch")
				}
				if err := workflow.Sleep(ctx, time.Second); err != nil {
					return "", err
				}
				if workflow.Patched(ctx, "legacy-branch") {
					return "", errors.New("the resuming turn changed the earlier decision")
				}
				if !workflow.Patched(ctx, "recorded-branch") {
					return "", errors.New("the resuming turn did not apply its recorded marker")
				}
				workflow.DeprecatePatch(ctx, "retired-branch")
				if !workflow.Patched(ctx, "retired-branch") {
					return "", errors.New("deprecating a patch did not retain its recorded decision")
				}
				if workflow.Patched(ctx, "unmarked-tail") {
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

func TestReplayExportPreservesLegacyBranchWithoutTurnRecords(t *testing.T) {
	start := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	bundle := timerBundle(t, start,
		timerEvent(3, "TimerScheduled", 1, "timer-1", 1, start),
		timerEvent(4, "TimerFired", 1, "timer-1", 1, start.Add(time.Second)))
	var registry Registry
	ref := durableworkflow.Workflow[durableworkflow.Unit, string]("fixture.timer")
	if err := RegisterWorkflow(&registry, ref, func(ctx workflow.Context, _ durableworkflow.Unit) (string, error) {
		if workflow.Patched(ctx, "legacy-branch") {
			return "", errors.New("legacy replay took the patched branch")
		}
		workflow.DeprecatePatch(ctx, "retired-branch")
		if err := workflow.Sleep(ctx, time.Second); err != nil {
			return "", err
		}
		if workflow.Patched(ctx, "legacy-branch") {
			return "", errors.New("legacy replay changed its earlier decision")
		}
		return "same", nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := ReplayExport(t.Context(), &registry, bundle); err != nil {
		t.Fatal(err)
	}
}

func TestColdReplayPreservesRedrivenClockAndOutcome(t *testing.T) {
	original := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	resumed := original.Add(time.Hour)
	for _, source := range []string{"original", "unrelated"} {
		t.Run(source, func(t *testing.T) {
			bundle := trackedTimerBundle(t)
			bundle["workflow"].(map[string]any)["started_at"] = resumed
			events := bundle["history_events"].([]any)
			events[1].(map[string]any)["payload"] = map[string]any{
				"recovery_kind": "redrive", "workflow_run_id": "successor",
				"continued_from_run_id": "original", "replayed_started_at": original,
			}
			fired := events[3].(map[string]any)
			outcome := fired["payload"].(map[string]any)
			outcome["reused_from_run_id"] = source
			outcome["reused_recorded_at"] = original.Add(time.Second)
			fired["recorded_at"] = resumed
			raw, err := json.Marshal(bundle)
			if err != nil {
				t.Fatal(err)
			}
			var registry Registry
			ref := durableworkflow.Workflow[durableworkflow.Unit, string]("fixture.timer")
			if err := RegisterWorkflow(&registry, ref, func(ctx workflow.Context, _ durableworkflow.Unit) (string, error) {
				if !ctx.Now().Equal(original) {
					return "", errors.New("redrive used its admission clock")
				}
				if err := workflow.Sleep(ctx, time.Second); err != nil {
					return "", err
				}
				if !ctx.Now().Equal(original.Add(time.Second)) {
					return "", errors.New("redrive changed the original timer outcome time")
				}
				if !workflow.Patched(ctx, "recorded-branch") || !workflow.Patched(ctx, "retired-branch") {
					return "", errors.New("redrive changed the original staged decisions")
				}
				return "same", nil
			}); err != nil {
				t.Fatal(err)
			}
			err = ReplayExport(t.Context(), &registry, raw)
			if source == "original" && err != nil {
				t.Fatal(err)
			}
			if source == "unrelated" && (err == nil || !strings.Contains(err.Error(), "inconsistent redrive provenance")) {
				t.Fatalf("unrelated redrive provenance returned %v", err)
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
	completion["sequence"] = 7
	marker := map[string]any{
		"type": "VersionMarkerRecorded", "sequence": 5, "recorded_at": fired.Recorded,
		"payload": map[string]any{"sequence": 2, "change_id": "recorded-branch", "version": 1, "min_supported": -1, "max_supported": 1},
	}
	retired := map[string]any{
		"type": "VersionMarkerRecorded", "sequence": 6, "recorded_at": fired.Recorded,
		"payload": map[string]any{"sequence": 3, "change_id": "retired-branch", "version": 1, "min_supported": -1, "max_supported": 1},
	}
	bundle["history_events"] = append(events[:4], marker, retired, completion)
	bundle["workflow"].(map[string]any)["last_history_sequence"] = 7
	firstCut, finalCut := 3, 7
	bundle["schema_version"] = 3
	bundle["workflow_task_turns"] = []workflowTaskTurn{
		{Sequence: 1, HistoryStart: 2, HistoryEnd: &firstCut},
		{Sequence: 2, HistoryStart: 3, HistoryEnd: &firstCut},
		{Sequence: 3, HistoryStart: 4, HistoryEnd: &finalCut},
	}
	bundle["workflow_task_turn_inputs"] = []workflowTaskTurnInput{{HistorySequence: 4, TurnSequence: 3}}
	return bundle
}
