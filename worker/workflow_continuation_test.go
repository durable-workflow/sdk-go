package worker

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/durable-workflow/sdk-go/avro"
	"github.com/durable-workflow/sdk-go/workflow"
)

func TestWorkflowContinuesWithAnExplicitInputAndFreshHistory(t *testing.T) {
	type input struct{ Count int64 }
	start := time.Date(2026, 12, 2, 14, 0, 0, 0, time.UTC)
	successorStart := start.Add(2 * time.Second)
	var cleanups int
	handler := bindHandler(RegistrationSite{}, func(ctx workflow.Context, in input) (int64, error) {
		defer func() { cleanups++ }()
		if in.Count == 0 {
			if err := workflow.Sleep(ctx, time.Second); err != nil {
				return 0, err
			}
			return 0, workflow.ContinueAsNew(ctx, input{Count: 17})
		}
		if !ctx.Now().Equal(successorStart) {
			return 0, errors.New("successor did not start with its own replay clock")
		}
		return in.Count, nil
	})
	before, err := avro.Marshal(input{})
	if err != nil {
		t.Fatal(err)
	}
	history := []historyEvent{
		{Sequence: 1, Kind: "StartAccepted"},
		{Sequence: 2, Kind: "WorkflowStarted"},
		timerEvent(3, "TimerScheduled", 1, "timer-1", 1, start),
		timerEvent(4, "TimerFired", 1, "timer-1", 1, start.Add(time.Second)),
	}
	ctx := context.Background()
	continued, abandoned := replayWorkflow(ctx, history, start, before, handler, nil)
	command := continued.command
	if abandoned || continued.err != nil || cleanups != 1 || command == nil || command.Type != "continue_as_new" ||
		command.Sequence != 2 || command.Arguments == nil || command.Arguments.Codec != "avro" ||
		command.Arguments.Blob != encodeHistoryValue(t, []any{input{Count: 17}}) {
		t.Fatalf("continue as new produced %+v, error=%v abandoned=%t cleanups=%d", command, continued.err, abandoned, cleanups)
	}
	after, err := avro.Marshal(input{Count: 17})
	if err != nil {
		t.Fatal(err)
	}
	successorHistory := []historyEvent{{
		Sequence: 1, Kind: "WorkflowStarted", Recorded: successorStart,
		Payload: json.RawMessage(`{"workflow_run_id":"second","continued_from_run_id":"first","workflow_link_id":"link"}`),
	}}
	completed, abandoned := replayWorkflow(ctx, successorHistory, successorStart, after, handler, nil)
	var count int64
	if abandoned || completed.err != nil || cleanups != 2 || completed.command == nil || completed.command.Type != "complete_workflow" ||
		completed.command.Result == nil || decodeTestResult(completed.command.Result.Blob, &count) != nil || count != 17 {
		t.Fatalf("successor result=%+v count=%d, abandoned=%t cleanups=%d", completed, count, abandoned, cleanups)
	}
	successorHistory[0].Payload = json.RawMessage(`{"workflow_run_id":"second"}`)
	refused, abandoned := replayWorkflow(ctx, successorHistory, successorStart, after, handler, nil)
	if abandoned || refused.err == nil || refused.command != nil || cleanups != 2 {
		t.Fatalf("history without a predecessor link produced %+v, abandoned=%t cleanups=%d", refused, abandoned, cleanups)
	}
}
