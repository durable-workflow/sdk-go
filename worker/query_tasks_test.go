package worker

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"testing"
	"time"

	"github.com/durable-workflow/sdk-go"
	"github.com/durable-workflow/sdk-go/workflow"
)

func TestQueryReadsTheClockAtItsHistoryCut(t *testing.T) {
	start := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	wake := start.Add(time.Second)
	query := durableworkflow.Query[durableworkflow.Unit, string]("clock")
	ref := durableworkflow.Workflow[durableworkflow.Unit, durableworkflow.Unit]("fixture.query")
	var registry Registry
	if err := RegisterWorkflow(&registry, ref, func(ctx workflow.Context, _ durableworkflow.Unit) (durableworkflow.Unit, error) {
		if err := workflow.Sleep(ctx, time.Second); err != nil {
			return durableworkflow.Unit{}, err
		}
		return durableworkflow.Unit{}, workflow.Sleep(ctx, time.Second)
	}); err != nil {
		t.Fatal(err)
	}
	if err := RegisterQuery(&registry, ref, query, func(ctx workflow.ReadOnlyContext, _ durableworkflow.Unit) (string, error) {
		return ctx.Now().Format(time.RFC3339Nano), nil
	}); err != nil {
		t.Fatal(err)
	}
	decl, err := registry.declaration()
	if err != nil {
		t.Fatal(err)
	}
	worker := Registration{queries: decl.QueryHandlers, workflows: decl.WorkflowHandlers}
	arguments, err := json.Marshal(avroEnvelope{Codec: "avro", Blob: encodeHistoryValue(t, []any{durableworkflow.Unit{}})})
	if err != nil {
		t.Fatal(err)
	}
	task := &queryClaim{
		Run: "run-1", Workflow: ref.Name(), Name: query.Name(), Codec: "avro",
		Clock: replayClock{
			Schema: "durable-workflow.worker-replay-clock/v1", Source: "run_started_at", RunID: "run-1", Start: start,
		},
		QueryArguments: arguments, WorkflowArguments: arguments, LastSequence: 4,
		History: []historyEvent{
			{Sequence: 1, Kind: "StartAccepted"}, {Sequence: 2, Kind: "WorkflowStarted"},
			timerEvent(3, "TimerScheduled", 1, "timer-1", 1, start),
			timerEvent(4, "TimerFired", 1, "timer-1", 1, wake),
		},
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	frame, err, abandoned := worker.executeQuery(ctx, task)
	if err != nil || abandoned {
		t.Fatalf("query replay failed: %v, abandoned=%t", err, abandoned)
	}
	want := encodeHistoryValue(t, wake.Format(time.RFC3339Nano))
	if encoded := base64.StdEncoding.EncodeToString(frame); encoded != want {
		t.Fatal("query did not return its replay observation")
	}
}
