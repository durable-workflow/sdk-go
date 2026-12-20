package worker

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"os"
	"testing"

	"go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/workflow"
)

type budgetFixtureLoop struct {
	Ticks int `json:"ticks"`
	Runs  int `json:"runs"`
}

// budgetRegistry registers the loop that recorded the Native history budget
// exports (workflowtest's continue-as-new recommendation test), with the
// Server's event threshold lowered to 12. readings collects what each
// GetHistoryBudget call returned.
func budgetRegistry(t *testing.T, readings *[]workflow.HistoryBudget) *Registry {
	t.Helper()
	const queue = "fixture.dev-server-budget"
	tick := durableworkflow.Activity[budgetFixtureLoop, string](queue + ".tick")
	var registry Registry
	if err := RegisterWorkflow(&registry, durableworkflow.Workflow[budgetFixtureLoop, string](queue), func(ctx workflow.Context, in budgetFixtureLoop) (string, error) {
		for {
			budget, err := workflow.GetHistoryBudget(ctx)
			if err != nil {
				return "", err
			}
			*readings = append(*readings, budget)
			if budget.ContinueAsNewRecommended {
				return "", workflow.ContinueAsNew(ctx, budgetFixtureLoop{Ticks: in.Ticks, Runs: in.Runs + 1})
			}
			if in.Runs == 1 {
				return "done", nil
			}
			if _, err := workflow.CallActivity(ctx, tick, in); err != nil {
				return "", err
			}
			in.Ticks++
		}
	}); err != nil {
		t.Fatal(err)
	}
	return &registry
}

func readBudgetFixture(t *testing.T, name string) []byte {
	t.Helper()
	export, err := os.ReadFile("testdata/native-3.71.0-" + name + "-export.json")
	if err != nil {
		t.Fatal(err)
	}
	return export
}

// Replay returns the readings that Native 3.71.0's workflow tasks carried,
// so the loop continues as new at the same point (sdk-go#449).
func TestReplayPublishedNativeHistoryBudget(t *testing.T) {
	var readings []workflow.HistoryBudget
	if err := ReplayContinuation(t.Context(), budgetRegistry(t, &readings), readBudgetFixture(t, "budget-turns"),
		readBudgetFixture(t, "budget-successor-turns")); err != nil {
		t.Fatal(err)
	}
	if len(readings) != 4 {
		t.Fatalf("readings = %+v", readings)
	}
	for i, count := range []int64{2, 6, 10, 14} {
		reading := readings[i]
		recommended := i == 3
		if reading.EventCount != count || reading.ContinueAsNewRecommended != recommended || reading.SizeBytes <= 0 {
			t.Fatalf("reading %d = %+v", i, reading)
		}
		if recommended && (reading.Pressure != workflow.HistoryBudgetContinueAsNew ||
			len(reading.PressureDimensions) != 1 || reading.PressureDimensions[0] != workflow.HistoryBudgetEventCount) {
			t.Fatalf("recommendation = %+v", reading)
		}
		if !recommended && (reading.Pressure != workflow.HistoryBudgetOK || len(reading.PressureDimensions) != 0) {
			t.Fatalf("reading %d = %+v", i, reading)
		}
	}
	for _, name := range []string{"budget-successor", "budget-successor-turns"} {
		readings = nil
		if err := ReplayExport(t.Context(), budgetRegistry(t, &readings), readBudgetFixture(t, name)); err != nil {
			t.Fatalf("replay %s: %v", name, err)
		}
		if len(readings) != 1 || readings[0].Pressure != workflow.HistoryBudgetOK {
			t.Fatalf("%s readings = %+v", name, readings)
		}
	}
}

// A recorded side effect that is not a budget reading fails replay with
// history_budget_record_mismatch, as in the PHP SDK.
func TestHistoryBudgetRefusesAnotherSideEffect(t *testing.T) {
	export := readBudgetFixture(t, "budget-successor")
	for name, value := range map[string]any{
		"a string":     "not a budget",
		"another type": map[string]any{"type": "durable-workflow.other", "event_count": int64(3)},
		"a pressure":   historyBudgetRecord{Type: historyBudgetRecordType, EventCount: 3, Pressure: ptr("high"), Dimensions: []string{}},
		"negative":     historyBudgetRecord{Type: historyBudgetRecordType, EventCount: -1, Dimensions: []string{}},
	} {
		t.Run(name, func(t *testing.T) {
			recorded, err := avro.ValueOf(value)
			if err != nil {
				t.Fatal(err)
			}
			frame, err := avro.EncodeValue(recorded)
			if err != nil {
				t.Fatal(err)
			}
			var bundle map[string]any
			if err := json.Unmarshal(export, &bundle); err != nil {
				t.Fatal(err)
			}
			for _, event := range bundle["history_events"].([]any) {
				event := event.(map[string]any)
				if event["type"] == "SideEffectRecorded" {
					event["payload"].(map[string]any)["result"].(map[string]any)["blob"] = base64.StdEncoding.EncodeToString(frame)
				}
			}
			edited, err := json.Marshal(bundle)
			if err != nil {
				t.Fatal(err)
			}
			var readings []workflow.HistoryBudget
			var mismatch *ShapeMismatch
			err = ReplayExport(context.Background(), budgetRegistry(t, &readings), edited)
			if !errors.As(err, &mismatch) || mismatch.Reason != "history_budget_record_mismatch" || len(readings) != 0 {
				t.Fatalf("replay = %v with %+v, want history_budget_record_mismatch", err, readings)
			}
		})
	}
}

// The live reading falls back to the history the worker received when the
// task carries no budget, and drops values Native never sends.
func TestHistoryBudgetClaimReading(t *testing.T) {
	var claim historyBudgetClaim
	if err := json.Unmarshal([]byte(`{"history_size_bytes":-1,"history_budget_pressure":"high",
		"history_budget_pressure_dimensions":["event_count","depth"]}`), &claim); err != nil {
		t.Fatal(err)
	}
	record := claim.record(7)
	if record.EventCount != 7 || record.SizeBytes != nil || record.Pressure != nil ||
		len(record.Dimensions) != 1 || record.Dimensions[0] != "event_count" || !record.valid() {
		t.Fatalf("record = %+v", record)
	}
}

func ptr[T any](value T) *T { return &value }
