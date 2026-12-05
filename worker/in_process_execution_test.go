package worker

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/workflow"
)

func TestInProcessExecutionReplaysFakesAndSkipsTimer(t *testing.T) {
	const delay = 24 * time.Hour
	type input struct{ Value string }
	type output struct {
		Value   string
		Seconds int64
	}
	flow := dw.Workflow[input, output]("fixture.resume-after-timer")
	fake := dw.Activity[input, string]("echo")
	start := time.Date(2026, 12, 5, 10, 0, 0, 0, time.UTC)

	for _, value := range []string{"first", "second"} {
		t.Run(value, func(t *testing.T) {
			t.Parallel()

			var registry Registry
			var calls int
			if err := RegisterActivity(&registry, fake, func(_ context.Context, args input) (string, error) {
				calls++
				return args.Value + "-fake", nil
			}); err != nil {
				t.Fatal(err)
			}
			if err := RegisterWorkflow(&registry, flow, func(ctx workflow.Context, args input) (output, error) {
				entered := ctx.Now()
				got, err := workflow.CallActivity(ctx, fake, args)
				if err != nil {
					return output{}, err
				}
				if err := workflow.Sleep(ctx, delay); err != nil {
					return output{}, err
				}
				return output{Value: got, Seconds: int64(ctx.Now().Sub(entered) / time.Second)}, nil
			}); err != nil {
				t.Fatal(err)
			}
			registered, err := registry.declaration()
			if err != nil {
				t.Fatal(err)
			}
			initial, err := avro.Marshal(input{Value: value})
			if err != nil {
				t.Fatal(err)
			}
			history := []historyEvent{
				{Sequence: 1, Kind: "StartAccepted", Recorded: start},
				{Sequence: 2, Kind: "WorkflowStarted", Recorded: start},
			}
			replay := func(next string) *workflowCommand {
				t.Helper()
				result, abandoned := replayWorkflow(t.Context(), history, start, initial, registered.WorkflowHandlers[flow.Name()], nil)
				if abandoned || result.err != nil || result.command == nil || result.command.Type != next {
					t.Fatalf("expected %s, got %+v, abandoned=%t", next, result, abandoned)
				}
				return result.command
			}
			schedule := replay("schedule_activity")
			args, err := json.Marshal(schedule.Arguments)
			if err != nil {
				t.Fatal(err)
			}
			outcome, err := invokeActivity(t.Context(), registered.ActivityHandlers[schedule.ActivityType], &activityClaim{
				PayloadCodec: "avro", Arguments: args,
			})
			if err != nil {
				t.Fatal(err)
			}
			history = append(history,
				historyActivity(3, "ActivityScheduled", start, fmt.Sprintf(`{"activity":{"arguments":%s}}`, args)),
				historyActivity(4, "ActivityStarted", start, `{"activity_attempt_id":"attempt-1"}`),
				historyActivity(5, "ActivityCompleted", start, fmt.Sprintf(
					`{"activity_attempt_id":"attempt-1","result":{"codec":"avro","blob":%q}}`, base64.StdEncoding.EncodeToString(outcome))),
			)
			timer := replay("start_timer")
			fired := start.Add(time.Duration(timer.DelaySeconds) * time.Second)
			history = append(history,
				timerEvent(6, "TimerScheduled", timer.Sequence, "timer-1", timer.DelaySeconds, start),
				timerEvent(7, "TimerFired", timer.Sequence, "timer-1", timer.DelaySeconds, fired),
			)
			completed := replay("complete_workflow")
			var got output
			if err := decodeTestResult(completed.Result.Blob, &got); err != nil {
				t.Fatal(err)
			}
			if want := (output{Value: value + "-fake", Seconds: int64(delay / time.Second)}); got != want || calls != 1 {
				t.Fatalf("completed with %+v and %d fake calls, want %+v and one call", got, calls, want)
			}
			terminal, err := json.Marshal(map[string]*avroEnvelope{"output": completed.Result})
			if err != nil {
				t.Fatal(err)
			}
			history = append(history, historyEvent{
				Sequence: len(history) + 1, Kind: "WorkflowCompleted", Recorded: fired, Payload: terminal,
			})
			events := make([]exportedHistoryEvent, len(history))
			for index, event := range history {
				events[index] = exportedHistoryEvent{historyEvent: event, Type: event.Kind}
			}
			bundle, err := json.Marshal(map[string]any{
				"schema": "durable-workflow.v2.history-export", "schema_version": 2, "history_complete": true,
				"redaction": map[string]bool{"applied": false},
				"workflow": map[string]any{
					"workflow_type": flow.Name(), "status": "completed", "started_at": start,
					"last_history_sequence": len(history),
				},
				"payloads": map[string]any{
					"codec":     "avro",
					"arguments": map[string]any{"available": true, "data": encodeHistoryValue(t, []any{input{Value: value}})},
					"output":    map[string]any{"available": true, "codec": "avro", "data": completed.Result.Blob},
				},
				"history_events": events,
			})
			if err != nil {
				t.Fatal(err)
			}
			if err := ReplayExport(t.Context(), &registry, bundle); err != nil {
				t.Fatalf("replay of the in-process history failed: %v", err)
			}
			if calls != 1 {
				t.Fatalf("offline replay invoked the fake again, %d calls", calls)
			}
		})
	}
}
