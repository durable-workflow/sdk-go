package worker

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/internal/transport"
	"go.durable-workflow.com/sdk/workflow"
)

func TestWorkflowCatchesOnlyTheTerminalActivityFailure(t *testing.T) {
	start := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	failed := start.Add(3 * time.Second)
	fired := failed.Add(time.Second)
	arguments := encodeHistoryValue(t, []any{durableworkflow.Unit{}})
	history := []historyEvent{
		{Sequence: 1, Kind: "StartAccepted"},
		{Sequence: 2, Kind: "WorkflowStarted"},
		historyActivity(3, "ActivityScheduled", start, `{"activity":{"arguments":{"codec":"avro","blob":"`+arguments+`"}}}`),
		historyActivity(4, "ActivityStarted", start, `{"activity_attempt_id":"attempt-1"}`),
		historyActivity(5, "ActivityRetryScheduled", start.Add(time.Second), `{"activity_attempt_id":"attempt-1"}`),
		historyActivity(6, "ActivityStarted", start.Add(2*time.Second), `{"activity_attempt_id":"attempt-2"}`),
		historyActivity(7, "ActivityFailed", failed, `{
			"activity_attempt_id":"attempt-2","failure_id":"failure-1","exception_type":"ledger.period_closed",
			"message":"The ledger period is closed","non_retryable":true,
			"exception":{"details":{"codec":"avro","blob":"wwHioz3/VYAiNwQO"}}
		}`),
		timerEvent(8, "TimerScheduled", 2, "timer-2", 1, failed),
		timerEvent(9, "TimerFired", 2, "timer-2", 1, fired),
	}
	input, err := avro.Marshal(durableworkflow.Unit{})
	if err != nil {
		t.Fatal(err)
	}
	ref := durableworkflow.Activity[durableworkflow.Unit, string]("echo")
	handler := bindHandler(RegistrationSite{}, func(ctx workflow.Context, unit durableworkflow.Unit) (int64, error) {
		_, err := workflow.CallActivity(ctx, ref, unit)
		var activity *durableworkflow.ActivityError
		var application *durableworkflow.ApplicationError
		if !errors.As(err, &activity) || !errors.As(err, &application) {
			if errors.Is(err, errWorkflowSuspended) {
				return 0, err
			}
			return 0, fmt.Errorf("expected a catchable recorded activity failure: %w", err)
		}
		if activity.ActivityType != "echo" || activity.ActivityExecutionID != "activity-1" ||
			activity.AttemptID != "attempt-2" || activity.FailureID != "failure-1" || activity.Cause != application ||
			application.Type != "ledger.period_closed" || application.Message != "The ledger period is closed" ||
			!application.NonRetryable || application.Details != int64(7) || !ctx.Now().Equal(failed) {
			return 0, errors.New("typed activity failure differs from history")
		}
		if err := workflow.Sleep(ctx, time.Second); err != nil {
			return 0, err
		}
		return application.Details.(int64), nil
	})
	replay := func(events []historyEvent) replayResult {
		t.Helper()
		result, abandoned := replayWorkflow(t.Context(), events, start, input, handler, nil)
		if abandoned {
			t.Fatal("activity failure replay abandoned its callback")
		}
		return result
	}
	for _, pending := range []int{4, 5, 6} {
		if got := replay(history[:pending]); got.err != nil || got.command != nil {
			t.Fatalf("unresolved activity at history sequence %d yielded %+v", pending, got)
		}
	}
	if next := replay(history[:7]); next.err != nil || next.command == nil ||
		next.command.Type != "start_timer" || next.command.Sequence != 2 {
		t.Fatalf("workflow did not continue after catching the activity: %+v", next)
	}
	result := replay(history)
	if result.err != nil || result.command == nil || result.command.Type != "complete_workflow" ||
		result.command.Result == nil || !result.observation.Now().Equal(fired) {
		t.Fatalf("workflow did not complete after catch and timer: %+v", result)
	}
	var details int64
	if err := decodeTestResult(result.command.Result.Blob, &details); err != nil || details != 7 {
		t.Fatalf("terminal result = %d, %v", details, err)
	}

	badDetails := append([]historyEvent(nil), history[:7]...)
	badDetails[6].Payload = bytes.Replace(badDetails[6].Payload, []byte("wwHioz3/VYAiNwQO"), []byte("invalid"), 1)
	var decodeFault *workflowHistoryDecodeError
	if got := replay(badDetails); got.command != nil || !errors.As(got.err, &decodeFault) ||
		decodeFault.event != "ActivityFailed" || decodeFault.sequence != 7 {
		t.Fatalf("malformed history details were not refused at the failure event: %+v", got)
	}
}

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
		historyActivity(5, "ActivityHeartbeatRecorded", start.Add(500*time.Millisecond),
			`{"activity_attempt_id":"attempt-1","progress":{"current":0,"total":8}}`),
		historyActivity(6, "ActivityCompleted", completed, `{"activity_attempt_id":"attempt-1","result":{"codec":"avro","blob":"`+result+`"}}`),
		timerEvent(7, "TimerScheduled", 2, "timer-2", 1, completed),
		timerEvent(8, "TimerFired", 2, "timer-2", 1, fired),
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
		got, abandoned := replayWorkflow(ctx, history[:events], start, workflowInput, handler(value, timerFirst), nil)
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
	pending := replay(5, original, false)
	if pending.err != nil || pending.command != nil {
		t.Fatalf("pending activity emitted a command: %+v", pending)
	}
	timer := replay(6, original, false)
	if timer.err != nil || timer.command == nil || timer.command.Type != "start_timer" || timer.command.Sequence != 2 {
		t.Fatalf("timer after activity = %+v", timer)
	}
	terminal := replay(8, original, false)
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
		got := replay(8, candidate.value, candidate.timerFirst)
		var refusal *ShapeMismatch
		if got.command != nil || !errors.As(got.err, &refusal) || refusal.Reason != candidate.reason {
			t.Fatalf("expected %s with no command, got %+v", candidate.reason, got)
		}
	}
	history[4] = historyActivity(5, "ActivityHeartbeatRecorded", start, `{"activity_attempt_id":"other-attempt"}`)
	if got := replay(5, original, false); got.err == nil || got.command != nil {
		t.Fatalf("progress on another attempt should be refused, got %+v", got)
	}
}

func TestActivityFutureGetReusesTheOriginalScheduleAndResult(t *testing.T) {
	type input struct{ Labels map[string]string }
	start := time.Date(2026, 12, 8, 0, 0, 0, 0, time.UTC)
	ref := durableworkflow.Activity[input, string]("echo")
	arguments := encodeHistoryValue(t, []any{input{Labels: map[string]string{"key": "original"}}})
	result := encodeHistoryValue(t, "recorded")
	history := []historyEvent{
		{Sequence: 1, Kind: "StartAccepted"}, {Sequence: 2, Kind: "WorkflowStarted"},
		historyActivity(3, "ActivityScheduled", start, `{"activity":{"arguments":{"codec":"avro","blob":"`+arguments+`"}}}`),
		historyActivity(4, "ActivityStarted", start, `{"activity_attempt_id":"attempt-1"}`),
		historyActivity(5, "ActivityCompleted", start.Add(time.Second), `{"activity_attempt_id":"attempt-1","result":{"codec":"avro","blob":"`+result+`"}}`),
	}
	handler := bindHandler(RegistrationSite{}, func(ctx workflow.Context, _ durableworkflow.Unit) (string, error) {
		labels := map[string]string{"key": "original"}
		future, err := workflow.PrepareActivity(ref, input{Labels: labels})
		if err != nil {
			return "", err
		}
		labels["key"] = "changed"
		value, err := future.Get(ctx)
		if err != nil {
			return "", err
		}
		values, err := workflow.All(ctx, future, future)
		if err != nil || !slices.Equal(values, []string{value, value}) {
			return "", errors.New("All did not return the completed future at both positions")
		}
		return future.Get(ctx)
	})
	unit, err := avro.Marshal(durableworkflow.Unit{})
	if err != nil {
		t.Fatal(err)
	}
	opened, abandoned := replayWorkflow(t.Context(), history[:2], start, unit, handler, nil)
	if abandoned || opened.err != nil || opened.command == nil || opened.command.Type != "schedule_activity" ||
		opened.command.Arguments == nil || opened.command.Arguments.Blob != arguments || len(opened.prefix) != 0 {
		t.Fatalf("future emitted a different original schedule: %+v", opened)
	}
	for _, offline := range []bool{false, true} {
		replayed, abandoned := runWorkflowReplay(t.Context(), history, start, unit, handler, replayOptions{offline: offline})
		if abandoned || replayed.err != nil || replayed.command == nil || replayed.command.Type != "complete_workflow" ||
			replayed.command.Result == nil || replayed.command.Result.Blob != result || len(replayed.prefix) != 0 {
			t.Fatalf("future replay with offline=%t: %+v", offline, replayed)
		}
	}
}

func TestWorkflowActivityResultDecodeFaultRemainsRecoverable(t *testing.T) {
	args := encodeHistoryValue(t, []any{durableworkflow.Unit{}})
	completed := encodeHistoryValue(t, "recorded text")
	start := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	history := []historyEvent{
		{Sequence: 1, Kind: "StartAccepted"},
		{Sequence: 2, Kind: "WorkflowStarted"},
		historyActivity(3, "ActivityScheduled", start, `{"activity":{"arguments":{"codec":"avro","blob":"`+args+`"}}}`),
		historyActivity(4, "ActivityStarted", start, `{"activity_attempt_id":"attempt-1"}`),
		historyActivity(5, "ActivityCompleted", start.Add(time.Second), `{"activity_attempt_id":"attempt-1","result":{"codec":"avro","blob":"`+completed+`"}}`),
	}
	input, err := avro.Marshal(durableworkflow.Unit{})
	if err != nil {
		t.Fatal(err)
	}
	wrongRef := durableworkflow.Activity[durableworkflow.Unit, int64]("echo")
	wrong := bindHandler(RegistrationSite{}, func(ctx workflow.Context, unit durableworkflow.Unit) (string, error) {
		_, _ = workflow.CallActivity(ctx, wrongRef, unit)
		return "the workflow attempted to ignore the codec error", nil
	})
	refused, abandoned := replayWorkflow(context.Background(), history, start, input, wrong, nil)
	var fault *workflowHistoryDecodeError
	if abandoned || refused.command != nil || !errors.As(refused.err, &fault) || fault.event != "ActivityCompleted" || fault.sequence != 5 ||
		!errors.Is(refused.err, &avro.Error{Code: avro.CodeUnsupportedValueType}) {
		t.Fatalf("incompatible result type produced command=%+v fault=%v abandoned=%t", refused.command, refused.err, abandoned)
	}
	const authoredDiagnostic = "FixtureAuthoredDiagnostic"
	wireFault := *fault
	wireFault.cause = fmt.Errorf("%s: %w", authoredDiagnostic, fault.cause)
	assertRecoverablePayloadFault(t, &wireFault, authoredDiagnostic)
	correctRef := durableworkflow.Activity[durableworkflow.Unit, string]("echo")
	correct := bindHandler(RegistrationSite{}, func(ctx workflow.Context, unit durableworkflow.Unit) (string, error) {
		return workflow.CallActivity(ctx, correctRef, unit)
	})
	repaired, abandoned := replayWorkflow(context.Background(), history, start, input, correct, nil)
	if abandoned || repaired.err != nil || repaired.command == nil || repaired.command.Type != "complete_workflow" ||
		repaired.command.Result == nil || repaired.command.Result.Blob != completed {
		t.Fatalf("compatible result type failed to complete the same history: %+v, abandoned=%t", repaired, abandoned)
	}
}

func assertRecoverablePayloadFault(t *testing.T, fault error, diagnostic string) {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			workflowFence
			Failure struct {
				Type       string `json:"type"`
				Message    string `json:"message"`
				Reason     string `json:"reason"`
				Sequence   int    `json:"sequence"`
				StackTrace string `json:"stack_trace"`
			} `json:"failure"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil || r.Method != http.MethodPost ||
			r.URL.Path != "/api/worker/workflow-tasks/task-1/fail" || body.LeaseOwner != "owner" || body.Attempt != 2 ||
			body.Failure.Type != "GoWorkflowPayloadDecodeFailure" || body.Failure.Reason != "payload_type_mismatch" || body.Failure.Sequence != 5 ||
			body.Failure.Message != "Go workflow history payload could not be decoded: "+body.Failure.StackTrace ||
			!strings.Contains(body.Failure.StackTrace, diagnostic) {
			t.Errorf("unexpected payload task failure %s %s %+v, decode error %v", r.Method, r.URL.Path, body, err)
		}
		_, _ = io.WriteString(w, `{"recorded":true}`)
	}))
	defer server.Close()
	client, err := transport.New(transport.Config{Endpoint: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	registration := &Registration{http: client}
	claim := &workflowClaim{workflowFence: workflowFence{LeaseOwner: "owner", Attempt: 2}}
	if err := registration.failWorkflowTask(t.Context(), workflowTaskPath+"/task-1", claim, fault); err != nil {
		t.Fatal(err)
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
