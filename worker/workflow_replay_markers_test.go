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

func TestReplayExportFollowsTheRecordedMarkers(t *testing.T) {
	bundle := markedTimerBundle(t)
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
			return "", errors.New("a change without a marker took the new branch")
		}
		if err := workflow.Sleep(ctx, time.Second); err != nil {
			return "", err
		}
		if workflow.Patched(ctx, "legacy-branch") {
			return "", errors.New("a later call changed the decision")
		}
		if !workflow.Patched(ctx, "recorded-branch") {
			return "", errors.New("the recorded marker was not applied")
		}
		workflow.DeprecatePatch(ctx, "retired-branch")
		if !workflow.Patched(ctx, "retired-branch") {
			return "", errors.New("deprecating a patch did not retain its recorded decision")
		}
		if workflow.Patched(ctx, "unmarked-tail") {
			return "", errors.New("a change without a marker at the end took the new branch")
		}
		return "same", nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := ReplayExport(t.Context(), &registry, raw); err != nil || !ran {
		t.Fatalf("replay ran=%t: %v", ran, err)
	}
}

func TestReplayExportKeepsTheOldBranchWithoutAMarker(t *testing.T) {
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
			bundle := markedTimerBundle(t)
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
					return "", errors.New("redrive changed the recorded decisions")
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

func markedTimerBundle(t *testing.T) map[string]any {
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
	return bundle
}
