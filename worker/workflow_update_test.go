package worker

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	"go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/internal/transport"
	"go.durable-workflow.com/sdk/workflow"
)

func TestRunOneWorkflowReportsOneFencedUpdateOutcome(t *testing.T) {
	type input struct {
		Value   int64
		Comment string
	}
	const expected = 9007199254740993
	claim := newWorkflowClaimFixture(t)
	claim.Events = append(claim.Events,
		timerEvent(3, "TimerScheduled", 1, "timer-1", 1, claim.Clock.Start),
		historyEvent{Sequence: 4, Kind: "UpdateAccepted", Payload: json.RawMessage(`{"workflow_run_id":"run-1",
			"workflow_command_id":"command-1","update_id":"update-1","update_name":"record",
			"arguments":{"codec":"avro","blob":"` + encodeHistoryValue(t, []any{input{Value: expected}}) + `"}}`)},
		historyEvent{Sequence: 5, Kind: "UpdateApplied", Payload: json.RawMessage(`{"update_id":"update-1"}`)})
	claim.LastSequence = 5
	var reports, refusals atomic.Int32
	registration := newWorkflowTaskHTTPWorker(t, func(ctx workflow.Context, _ durableworkflow.Unit) (string, error) {
		return "", workflow.Sleep(ctx, time.Second)
	}, func(w http.ResponseWriter, request *http.Request) {
		switch request.URL.Path {
		case workflowTaskPath + "/poll":
			writeWorkflowClaimFixture(w, claim)
		case workflowFixturePath + "/fail":
			refusals.Add(1)
			var body struct {
				workflowFence
				Failure workflowTaskFailure `json:"failure"`
			}
			if err := json.NewDecoder(request.Body).Decode(&body); err != nil || body.workflowFence != claim.workflowFence ||
				body.Failure.Type != "GoWorkflowTaskFailure" {
				t.Errorf("unnegotiated update produced an invalid fenced task report: %+v, %v", body, err)
			}
			_, _ = io.WriteString(w, `{"recorded":true}`)
		case workflowFixturePath + "/complete":
			report := reports.Add(1)
			var response struct {
				workflowFence
				Commands []workflowCommand `json:"commands"`
			}
			if err := json.NewDecoder(request.Body).Decode(&response); err != nil ||
				response.workflowFence != claim.workflowFence || len(response.Commands) != 1 {
				t.Errorf("update completion lost its claim fence or command: %v", err)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			command := response.Commands[0]
			var value input
			if report == 1 && (command.Type != "complete_update" || command.UpdateID != "update-1" || command.Result == nil ||
				command.Result.Codec != "avro" || decodeTestResult(command.Result.Blob, &value) != nil || value.Value != expected) {
				t.Errorf("update completion lost the admitted ID or exact value: %+v", command)
			}
			if report == 2 && (command.Type != "fail_update" || command.UpdateID != "update-1" ||
				command.Result != nil || command.ExceptionClass != "UpdateResultTooLarge") {
				t.Errorf("completion exceeding the advertised request limit did not produce a bounded failed update: %+v", command)
			}
			_, _ = io.WriteString(w, `{"task_id":"task-1","run_id":"run-1","workflow_task_attempt":2,"recorded":true,"outcome":"completed"}`)
		default:
			t.Errorf("unexpected workflow route %s", request.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	})
	registration.updates = map[string]map[string]registeredHandler[workflow.Context]{claim.Type: {
		"record": bindHandler(RegistrationSite{}, func(_ workflow.Context, got input) (input, error) { return got, nil }),
	}}
	if worked, err := registration.RunOneWorkflow(t.Context()); !worked || err != nil || reports.Load() != 1 {
		t.Fatalf("update claim worked=%t reports=%d err=%v", worked, reports.Load(), err)
	}
	registration.payloadLimits = workerPayloadLimits{PayloadBytes: 1024, CompletionBytes: 512}
	registration.updates[claim.Type]["record"] = bindHandler(RegistrationSite{}, func(_ workflow.Context, got input) (input, error) {
		got.Comment = strings.Repeat("a", 600)
		return got, nil
	})
	if worked, err := registration.RunOneWorkflow(t.Context()); !worked || err != nil || reports.Load() != 2 {
		t.Fatalf("oversized update claim worked=%t reports=%d err=%v", worked, reports.Load(), err)
	}
}

func TestClaimedWorkflowUpdateFailureOutcomes(t *testing.T) {
	type input struct{ Value int64 }
	type narrowInput struct{ Value int8 }
	const private = "fixture callback diagnostics"
	wrap := func(fn func(workflow.Context, input) (string, error)) registeredHandler[workflow.Context] {
		return bindHandler(RegistrationSite{}, fn)
	}
	for _, tc := range []struct {
		name    string
		handler registeredHandler[workflow.Context]
		limit   int
		class   string
		message string
		reason  string
	}{
		{name: "unknown", class: "GoUnknownUpdate", message: "Go update handler is not registered"},
		{name: "input shape", class: "GoUpdateDecodeFailure", message: "Go update arguments could not be decoded",
			reason: "update_argument_decode_failed", handler: bindHandler(RegistrationSite{},
				func(workflow.Context, narrowInput) (string, error) { return "unexpected invocation", nil })},
		{name: "result encoding", class: "GoUpdateEncodeFailure", message: "Go update result could not be encoded",
			handler: bindHandler(RegistrationSite{}, func(workflow.Context, input) (chan int, error) { return make(chan int), nil })},
		{name: "panic", class: "GoUpdateHandlerFailure", message: "Go update handler panicked",
			handler: wrap(func(workflow.Context, input) (string, error) { panic(private) })},
		{name: "ordinary error", class: "GoUpdateHandlerFailure", message: "Go update handler failed",
			handler: wrap(func(workflow.Context, input) (string, error) { return "", errors.New(private) })},
		{name: "durable operation", class: "GoUpdateHandlerFailure", message: "Go update handler failed",
			handler: wrap(func(ctx workflow.Context, _ input) (string, error) { return "", workflow.Sleep(ctx, time.Second) })},
		{name: "payload size", class: "UpdateResultTooLarge", reason: "UpdateResultTooLarge", limit: 4,
			message: "the update's result is 36 bytes and exceeds the Server's limit of 4 bytes",
			handler: wrap(func(workflow.Context, input) (string, error) { return "longer result", nil })},
		{name: "default size", class: "UpdateResultTooLarge", reason: "UpdateResultTooLarge", limit: 2 << 20,
			message: "the update's result is 262164 bytes and exceeds the Server's limit of 262144 bytes",
			handler: wrap(func(workflow.Context, input) (string, error) { return strings.Repeat("x", 196_608), nil })},
		{name: "classified error", class: "InvoiceRejected", message: strings.Repeat("é", 2048),
			handler: wrap(func(workflow.Context, input) (string, error) {
				return "", &durableworkflow.ApplicationError{
					Type: "InvoiceRejected", Message: strings.Repeat("é", 2049), NonRetryable: true,
				}
			})},
		{name: "classified error without a message", class: "InvoiceRejected", message: "InvoiceRejected was returned without a message.",
			handler: wrap(func(workflow.Context, input) (string, error) {
				return "", &durableworkflow.ApplicationError{Type: "InvoiceRejected", Message: " ", NonRetryable: true}
			})},
	} {
		t.Run(tc.name, func(t *testing.T) {
			claim := newWorkflowClaimFixture(t)
			start := claim.Clock.Start
			history := append(claim.Events,
				timerEvent(3, "TimerScheduled", 1, "timer-1", 1, start),
				updateAdmissionFixture(t, input{Value: 300}),
				historyEvent{Sequence: 5, Kind: "UpdateApplied", Payload: json.RawMessage(`{"update_id":"update-1"}`)})
			wf := bindHandler(RegistrationSite{}, func(ctx workflow.Context, _ durableworkflow.Unit) (string, error) {
				return "", workflow.Sleep(ctx, time.Second)
			})
			handlers := make(map[string]registeredHandler[workflow.Context])
			if tc.handler.execute != nil {
				handlers["record"] = tc.handler
			}
			r, abandoned := runWorkflowReplay(t.Context(), history, start,
				workflowUpdateTestInput(t), wf, replayOptions{
					runID: "run-1", updateHandlers: handlers,
					payloadLimits: workerPayloadLimits{PayloadBytes: tc.limit},
				})
			if abandoned || r.err != nil || r.command != nil || len(r.prefix) != 1 || r.prefix[0].Type != "fail_update" ||
				r.prefix[0].UpdateID != "update-1" || r.prefix[0].ExceptionClass != tc.class ||
				r.prefix[0].Message != tc.message || r.prefix[0].ExceptionType != tc.reason || !utf8.ValidString(r.prefix[0].Message) {
				t.Fatalf("claimed update reported %+v, error %v", r.prefix, r.err)
			}
			if (tc.reason != "" || tc.class == "InvoiceRejected") && (r.prefix[0].NonRetryable == nil || !*r.prefix[0].NonRetryable) {
				t.Fatal("failed update lost its non-retryable classification")
			}
		})
	}
}

// The author of the handler decides what the caller gets.
func TestAnUpdateHandlerCanHandleTheErrorOfAMistake(t *testing.T) {
	claim := newWorkflowClaimFixture(t)
	history := append(claim.Events,
		timerEvent(3, "TimerScheduled", 1, "timer-1", 1, claim.Clock.Start),
		updateAdmissionFixture(t, struct{ Value int64 }{Value: 300}),
		historyEvent{Sequence: 5, Kind: "UpdateApplied", Payload: json.RawMessage(`{"update_id":"update-1"}`)})
	flow := bindHandler(RegistrationSite{}, func(ctx workflow.Context, _ durableworkflow.Unit) (string, error) {
		return "", workflow.Sleep(ctx, time.Second)
	})
	update := bindHandler(RegistrationSite{}, func(ctx workflow.Context, _ struct{ Value int64 }) (string, error) {
		if err := workflow.Sleep(ctx, time.Second); err == nil {
			return "slept", nil
		}
		return "went on", nil
	})
	r, abandoned := runWorkflowReplay(t.Context(), history, claim.Clock.Start, workflowUpdateTestInput(t), flow, replayOptions{
		runID: "run-1", updateHandlers: map[string]registeredHandler[workflow.Context]{"record": update},
	})
	if abandoned || r.err != nil || len(r.prefix) != 1 || r.prefix[0].Type != "complete_update" ||
		r.prefix[0].Result.Blob != encodeHistoryValue(t, "went on") {
		t.Fatalf("the update was answered with %+v, error %v", r.prefix, r.err)
	}
}

func TestClaimedUpdateReferenceFailureLeavesAdmissionRecoverable(t *testing.T) {
	const referenceID = "ep_01M6AMBC6WGHS4SECC1QCWFC39"
	const argument = "accepted input"
	blob := encodeHistoryValue(t, []any{argument})
	claim := newWorkflowClaimFixture(t)
	history := append(claim.Events,
		timerEvent(3, "TimerScheduled", 1, "timer-1", 1, claim.Clock.Start),
		historyEvent{Sequence: 4, Kind: "UpdateAccepted", Payload: json.RawMessage(`{
			"workflow_run_id":"run-1","workflow_command_id":"command-1","update_id":"update-1","update_name":"record",
			"arguments":` + string(externalPayloadTestEnvelope(referenceID, blob)) + `}`)},
		historyEvent{Sequence: 5, Kind: "UpdateApplied", Payload: json.RawMessage(`{"update_id":"update-1"}`)})
	wf := bindHandler(RegistrationSite{}, func(ctx workflow.Context, _ durableworkflow.Unit) (string, error) {
		return "", workflow.Sleep(ctx, time.Second)
	})
	var calls atomic.Int32
	update := bindHandler(RegistrationSite{}, func(_ workflow.Context, value string) (string, error) {
		calls.Add(1)
		return value, nil
	})
	for _, corrupt := range []bool{true, false} {
		reader := replayPayloadReader{
			fetchExternal: func(ctx context.Context, ref transport.ExternalPayloadReference) ([]byte, error) {
				if err := ctx.Err(); err != nil {
					return nil, err
				}
				data := []byte(blob)
				if corrupt {
					data[0] ^= 1
				}
				return data, ref.Verify(data)
			},
		}
		result, abandoned := runWorkflowReplay(t.Context(), history, claim.Clock.Start, workflowUpdateTestInput(t), wf,
			replayOptions{reader: reader, runID: "run-1",
				updateHandlers: map[string]registeredHandler[workflow.Context]{"record": update}})
		if abandoned {
			t.Fatal("replay abandoned the fixture")
		}
		if corrupt {
			var failure *payloadReferenceReadError
			if !errors.As(result.err, &failure) || result.command != nil || calls.Load() != 0 {
				t.Fatalf("corrupt input created an update outcome: %+v", result)
			}
			continue
		}
		if result.err != nil || result.command != nil || len(result.prefix) != 1 || result.prefix[0].Type != "complete_update" ||
			result.prefix[0].UpdateID != "update-1" || result.prefix[0].Result == nil ||
			result.prefix[0].Result.Blob != encodeHistoryValue(t, argument) || calls.Load() != 1 {
			t.Fatalf("verified input did not complete the original update: %+v", result)
		}
	}
}

func TestRecordedWorkflowUpdateDecodeFailureKeepsTheRunRecoverable(t *testing.T) {
	type narrow struct{ Value int8 }
	claim := newWorkflowClaimFixture(t)
	start := claim.Clock.Start
	admission := updateAdmissionFixture(t, struct{ Value int64 }{Value: 300})
	history := append(claim.Events,
		timerEvent(3, "TimerScheduled", 1, "timer-1", 1, start),
		admission,
		historyEvent{Sequence: 5, Kind: "UpdateApplied", Payload: admission.Payload},
		updateOutcomeFixture(t, 6, "", encodeHistoryValue(t, "original update result")),
		timerEvent(7, "TimerFired", 1, "timer-1", 1, start.Add(time.Second)))
	workflowHandler := func(ctx workflow.Context, _ durableworkflow.Unit) (string, error) {
		return "run complete", workflow.Sleep(ctx, time.Second)
	}
	var faults atomic.Int32
	claim.Events, claim.LastSequence = history, len(history)
	registration := newWorkflowTaskHTTPWorker(t, workflowHandler, func(w http.ResponseWriter, request *http.Request) {
		switch request.URL.Path {
		case workflowTaskPath + "/poll":
			writeWorkflowClaimFixture(w, claim)
		case workflowFixturePath + "/fail":
			reportNumber := faults.Add(1)
			var report struct {
				workflowFence
				Failure workflowTaskFailure `json:"failure"`
			}
			kind, reason, message := "GoWorkflowPayloadDecodeFailure", "payload_type_mismatch", "Go workflow history payload could not be decoded: decode UpdateAccepted payload at history sequence "
			if reportNumber == 2 {
				kind, reason, message = "GoWorkflowUpdateHandlerUnavailable", updateHandlerUnavailableReason, `Go workflow update handler "record" is not registered`
			}
			if err := json.NewDecoder(request.Body).Decode(&report); err != nil || report.workflowFence != claim.workflowFence ||
				report.Failure.Type != kind || report.Failure.Reason != reason ||
				report.Failure.Sequence != admission.Sequence || !strings.HasPrefix(report.Failure.Message, message) {
				t.Errorf("recorded argument failure did not release the original fenced task: %+v, %v", report, err)
			}
			_, _ = io.WriteString(w, `{"recorded":true}`)
		default:
			t.Errorf("recorded update fault unexpectedly sent %s", request.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	})
	registration.updates = map[string]map[string]registeredHandler[workflow.Context]{claim.Type: {
		"record": bindHandler(RegistrationSite{}, func(workflow.Context, narrow) (string, error) {
			t.Error("handler ran after its argument failed to decode")
			return "", nil
		}),
	}}
	worked, err := registration.RunOneWorkflow(t.Context())
	var decodeFault *workflowHistoryDecodeError
	if !worked || !errors.As(err, &decodeFault) || decodeFault.sequence != admission.Sequence || faults.Load() != 1 {
		t.Fatalf("recorded update worked=%t faults=%d error=%v", worked, faults.Load(), err)
	}
	registration.updates = nil
	worked, err = registration.RunOneWorkflow(t.Context())
	var unavailable *updateHandlerUnavailable
	if !worked || !errors.As(err, &unavailable) || unavailable.sequence != admission.Sequence || faults.Load() != 2 {
		t.Fatalf("worker missing the historical handler worked=%t faults=%d error=%v", worked, faults.Load(), err)
	}
}

func updateAdmissionFixture(t *testing.T, argument any) historyEvent {
	t.Helper()
	return historyEvent{Sequence: 4, Kind: "UpdateAccepted", Payload: json.RawMessage(`{"workflow_run_id":"run-1",
		"workflow_command_id":"command-1","update_id":"update-1","update_name":"record",
		"arguments":{"codec":"avro","blob":"` + encodeHistoryValue(t, []any{argument}) + `"}}`)}
}

func updateOutcomeFixture(t *testing.T, seq int, failureID, blob string) historyEvent {
	t.Helper()
	payload := struct {
		ID        string        `json:"update_id"`
		Command   string        `json:"workflow_command_id"`
		Run       string        `json:"workflow_run_id"`
		Name      string        `json:"update_name"`
		FailureID string        `json:"failure_id,omitempty"`
		Result    *avroEnvelope `json:"result,omitempty"`
	}{ID: "update-1", Command: "command-1", Run: "run-1", Name: "record", FailureID: failureID}
	if failureID == "" {
		payload.Result = &avroEnvelope{Codec: "avro", Blob: blob}
	}
	body, err := json.Marshal(payload)
	if err != nil {
		t.Fatal(err)
	}
	return historyEvent{Sequence: seq, Kind: "UpdateCompleted", Payload: body}
}
