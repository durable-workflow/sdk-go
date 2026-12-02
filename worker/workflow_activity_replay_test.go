package worker

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/durable-workflow/sdk-go"
	"github.com/durable-workflow/sdk-go/avro"
	"github.com/durable-workflow/sdk-go/workflow"
)

func TestWorkflowReplaysActivityBeforeTimer(t *testing.T) {
	type input struct{ Payload map[string]string }
	original := map[string]string{"0": "zero", "1": "one"}
	args := encodeHistoryValue(t, []any{input{Payload: original}})
	result := encodeHistoryValue(t, original)
	start := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	completed := start.Add(time.Second)
	fired := completed.Add(time.Second)
	history := []historyEvent{
		{Sequence: 1, Kind: "StartAccepted"},
		{Sequence: 2, Kind: "WorkflowStarted"},
		historyActivity(3, "ActivityScheduled", start, `{"activity":{"arguments":{"codec":"avro","blob":"`+args+`"}}}`),
		historyActivity(4, "ActivityStarted", start, `{"activity_attempt_id":"attempt-1"}`),
		historyActivity(5, "ActivityCompleted", completed, `{"activity_attempt_id":"attempt-1","result":{"codec":"avro","blob":"`+result+`"}}`),
		timerEvent(6, "TimerScheduled", 2, "timer-2", 1, completed),
		timerEvent(7, "TimerFired", 2, "timer-2", 1, fired),
	}
	ref := durableworkflow.Activity[input, map[string]string]("echo")
	workflowInput, err := avro.Marshal(durableworkflow.Unit{})
	if err != nil {
		t.Fatal(err)
	}
	handler := func(value map[string]string, timerFirst bool) registeredHandler[workflow.Context] {
		return bindHandler(RegistrationSite{}, func(ctx workflow.Context, _ durableworkflow.Unit) (map[string]string, error) {
			if timerFirst {
				return nil, workflow.Sleep(ctx, time.Second)
			}
			got, err := workflow.CallActivity(ctx, ref, input{Payload: value})
			if err != nil {
				return nil, err
			}
			if !ctx.Now().Equal(completed) {
				return nil, errors.New("activity result did not advance the replay clock")
			}
			if err := workflow.Sleep(ctx, time.Second); err != nil {
				return nil, err
			}
			if !ctx.Now().Equal(fired) {
				return nil, errors.New("timer did not advance the replay clock")
			}
			return got, nil
		})
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	replay := func(events int, value map[string]string, timerFirst bool) replayResult {
		got, abandoned := replayWorkflow(ctx, history[:events], start, workflowInput, handler(value, timerFirst), nil, nil)
		if abandoned {
			t.Fatal("fixture abandoned its coroutine")
		}
		return got
	}

	scheduled := replay(2, original, false)
	if scheduled.err != nil || scheduled.command == nil || scheduled.command.Type != "schedule_activity" ||
		scheduled.command.Sequence != 1 || scheduled.command.ActivityType != "echo" ||
		scheduled.command.Arguments == nil || scheduled.command.Arguments.Blob != args {
		t.Fatalf("activity schedule = %+v", scheduled)
	}
	pending := replay(4, original, false)
	if pending.err != nil || pending.command != nil {
		t.Fatalf("pending activity emitted a command: %+v", pending)
	}
	timer := replay(5, original, false)
	if timer.err != nil || timer.command == nil || timer.command.Type != "start_timer" || timer.command.Sequence != 2 {
		t.Fatalf("timer after activity = %+v", timer)
	}
	terminal := replay(7, original, false)
	if terminal.err != nil || terminal.command == nil || terminal.command.Type != "complete_workflow" || terminal.command.Result == nil {
		t.Fatalf("workflow completion = %+v", terminal)
	}
	var got map[string]string
	if err := decodeTestResult(terminal.command.Result.Blob, &got); err != nil || !reflect.DeepEqual(got, original) {
		t.Fatalf("workflow result = %v, %v", got, err)
	}

	for _, candidate := range []struct {
		value      map[string]string
		timerFirst bool
		reason     string
	}{
		{value: map[string]string{"1": "changed"}, reason: "activity_identity_mismatch"},
		{value: original, timerFirst: true, reason: "recorded_command_mismatch"},
	} {
		got := replay(7, candidate.value, candidate.timerFirst)
		var refusal *ShapeMismatch
		if got.command != nil || !errors.As(got.err, &refusal) || refusal.reason != candidate.reason {
			t.Fatalf("expected %s with no command, got %+v", candidate.reason, got)
		}
	}
}

func encodeHistoryValue(t *testing.T, value any) string {
	t.Helper()
	frame, err := avro.ValueOf(value)
	if err != nil {
		t.Fatal(err)
	}
	blob, err := avro.EncodeBlob(frame)
	if err != nil {
		t.Fatal(err)
	}
	return blob
}

func historyActivity(sequence int, kind string, recorded time.Time, detail string) historyEvent {
	payload := `{"sequence":1,"activity_execution_id":"activity-1","activity_type":"echo",` + detail[1:]
	return historyEvent{Sequence: sequence, Kind: kind, Recorded: recorded, Payload: json.RawMessage(payload)}
}

func TestWorkflowReceivesRecordedActivityFailure(t *testing.T) {
	start := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	args := encodeHistoryValue(t, []any{durableworkflow.Unit{}})
	details := encodeHistoryValue(t, map[string]string{"0": "preserved"})
	history := []historyEvent{
		{Sequence: 1, Kind: "StartAccepted"},
		{Sequence: 2, Kind: "WorkflowStarted"},
		historyActivity(3, "ActivityScheduled", start, `{"activity":{"arguments":{"codec":"avro","blob":"`+args+`"}}}`),
		historyActivity(4, "ActivityStarted", start, `{"activity_attempt_id":"attempt-1"}`),
		historyActivity(5, "ActivityFailed", start.Add(time.Second), `{"activity_attempt_id":"attempt-1","exception_type":"FixtureDeclined","message":"declined","non_retryable":true,"exception":{"details":{"codec":"avro","blob":"`+details+`"}}}`),
	}
	ref := durableworkflow.Activity[durableworkflow.Unit, string]("echo")
	handler := bindHandler(RegistrationSite{}, func(ctx workflow.Context, input durableworkflow.Unit) (string, error) {
		_, err := workflow.CallActivity(ctx, ref, input)
		var activity *durableworkflow.ActivityError
		var application *durableworkflow.ApplicationError
		if !errors.As(err, &activity) || activity.ActivityType != "echo" || activity.AttemptID != "attempt-1" ||
			!errors.As(err, &application) || application.Type != "FixtureDeclined" || application.Message != "declined" ||
			!application.NonRetryable || !reflect.DeepEqual(application.Details, map[string]any{"0": "preserved"}) {
			t.Errorf("activity failure was not preserved: %#v, %#v", activity, application)
			return "", errors.New("fixture lost activity failure")
		}
		return "handled", nil
	})
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	frame, err := avro.Marshal(durableworkflow.Unit{})
	if err != nil {
		t.Fatal(err)
	}
	result, abandoned := replayWorkflow(ctx, history, start, frame, handler, nil, nil)
	if abandoned || result.err != nil || result.command == nil || result.command.Type != "complete_workflow" {
		t.Fatalf("workflow did not handle activity failure: %+v", result)
	}
}
