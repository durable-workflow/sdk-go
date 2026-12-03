package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/durable-workflow/sdk-go"
	"github.com/durable-workflow/sdk-go/avro"
	"github.com/durable-workflow/sdk-go/internal/transport"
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
			body.Failure.Message != "Go workflow history payload could not be decoded" ||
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
