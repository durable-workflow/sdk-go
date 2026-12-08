package worker

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	"go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/internal/transport"
	"go.durable-workflow.com/sdk/payload"
	"go.durable-workflow.com/sdk/workflow"
)

func TestWorkflowUpdateProjectionSeparatesAdmissionFromApplication(t *testing.T) {
	history := []historyEvent{
		{Sequence: 4, Kind: "UpdateAccepted", Payload: json.RawMessage(`{"workflow_run_id":"run-1",
			"workflow_command_id":"command-1","update_id":"update-1","update_name":"approve","arguments":{"codec":"avro","blob":"AA=="}}`)},
		{Sequence: 5, Kind: "UpdateAccepted", Payload: json.RawMessage(`{"workflow_run_id":"run-1",
			"workflow_command_id":"command-2","update_id":"update-2","update_name":"approve","arguments":{"codec":"avro","blob":"AA=="}}`)},
		{Sequence: 6, Kind: "UpdateApplied", Payload: json.RawMessage(`{"workflow_run_id":"run-1",
			"workflow_command_id":"command-1","update_id":"update-1","update_name":"approve","arguments":{"codec":"avro","blob":"AA=="}}`)},
		{Sequence: 7, Kind: "UpdateCompleted", Payload: json.RawMessage(`{"workflow_run_id":"run-1",
			"workflow_command_id":"command-1","update_id":"update-1","update_name":"approve","result":{"codec":"avro","blob":"AA=="}}`)},
		{Sequence: 8, Kind: "MessageCursorAdvanced", Payload: json.RawMessage(`{"stream_key":"instance:invoice","previous_position":0,"new_position":1}`)},
	}
	projected, err := projectWorkflowUpdates(history, "run-1")
	if err != nil {
		t.Fatal(err)
	}
	completed := projected["update-1"]
	waiting := projected["update-2"]
	if len(projected) != 2 || completed == nil || completed.accepted.sequence != 4 ||
		completed.appliedAt != 6 || completed.finishedAt != 7 || completed.result == nil {
		t.Fatalf("applied update lost its durable identity: %+v", completed)
	}
	if waiting == nil || waiting.accepted.sequence != 5 || waiting.appliedAt != 0 ||
		waiting.finishedAt != 0 || waiting.result != nil {
		t.Fatalf("pending admission changed reconstructed state: %+v", waiting)
	}
	if _, err := projectWorkflowUpdates(history, "run-other"); err == nil {
		t.Fatal("history accepted a foreign run's update")
	}
	changed := append([]historyEvent{}, history...)
	changed[2].Payload = json.RawMessage(`{"workflow_run_id":"run-1",
		"workflow_command_id":"command-2","update_id":"update-1","update_name":"approve"}`)
	if _, err := projectWorkflowUpdates(changed, "run-1"); err == nil {
		t.Fatal("an application used another update's command identity")
	}
}

func TestCommittedUpdateReplaysBeforeApplyingAnEarlierSignalReceipt(t *testing.T) {
	type stateKey struct{}
	type input struct{ Amount int }
	start := time.Date(2026, 12, 8, 4, 0, 0, 0, time.UTC)
	signalRef := durableworkflow.Signal[input]("finish")
	signalArgs := inlineSignalTestEnvelope(encodeHistoryValue(t, []any{input{Amount: 7}}))
	signalValue := avroEnvelope{Codec: "avro", Blob: encodeHistoryValue(t, input{Amount: 7})}
	update := acceptedWorkflowUpdate{
		ID: "update-1", CommandID: "command-1", RunID: "run-1", Name: "record",
		Arguments: json.RawMessage(`{"codec":"avro","blob":"` + encodeHistoryValue(t, []any{input{Amount: 42}}) + `"}`),
	}
	event := func(kind string, seq int, fields any) historyEvent {
		t.Helper()
		body, err := json.Marshal(fields)
		if err != nil {
			t.Fatal(err)
		}
		return historyEvent{Kind: kind, Sequence: seq, Recorded: start.Add(time.Duration(seq) * time.Second), Payload: body}
	}
	appliedSignal := func(seq int) historyEvent {
		return event("SignalApplied", seq, map[string]any{
			"sequence": 1, "signal_wait_id": "wait-1", "signal_id": "signal-1", "signal_name": "finish",
			"workflow_command_id": "signal-command", "value": signalValue,
		})
	}
	cursor := func(seq, position int) historyEvent {
		return event("MessageCursorAdvanced", seq, map[string]any{
			"stream_key": "instance:instance-1", "previous_position": position - 1, "new_position": position,
		})
	}
	result := encodeHistoryValue(t, 42)
	opened := []historyEvent{
		{Sequence: 1, Kind: "StartAccepted"},
		{Sequence: 2, Kind: "WorkflowStarted"},
		event("SignalWaitOpened", 3, map[string]any{"sequence": 1, "signal_name": "finish", "signal_wait_id": "wait-1"}),
		event("UpdateAccepted", 4, update),
		event("SignalReceived", 5, map[string]any{
			"signal_id": "signal-1", "signal_name": "finish", "signal_wait_id": "wait-1",
			"workflow_command_id": "signal-command", "workflow_run_id": "run-1",
			"workflow_instance_id": "instance-1", "arguments": signalArgs,
		}),
	}
	history := append(append([]historyEvent{}, opened...), event("UpdateApplied", 6, update), updateOutcomeFixture(t, 7, "", result), cursor(8, 1))
	claim := &claimedSignal{Run: "run-1", Name: "finish", ID: "signal-1", Command: "signal-command", Arguments: signalArgs}
	var updateCalls atomic.Int32
	wf := bindHandler(RegistrationSite{}, func(ctx workflow.Context, _ durableworkflow.Unit) (int, error) {
		state := new(input)
		ctx = workflow.WithValue(ctx, stateKey{}, state)
		answer, err := workflow.AwaitSignal(ctx, signalRef)
		return state.Amount + answer.Amount, err
	})
	updateHandler := bindHandler(RegistrationSite{}, func(ctx workflow.Context, arg input) (int, error) {
		updateCalls.Add(1)
		state := ctx.Value(stateKey{}).(*input)
		state.Amount += arg.Amount
		return state.Amount, nil
	})
	wfInput, err := avro.Marshal(durableworkflow.Unit{})
	if err != nil {
		t.Fatal(err)
	}
	options := replayOptions{runID: "run-1", updateHandlers: map[string]registeredHandler[workflow.Context]{"record": updateHandler}}
	for _, test := range []struct {
		name    string
		history []historyEvent
		signal  *claimedSignal
	}{
		{"live claim", history, claim},
		{"recorded application", append(append([]historyEvent{}, history...), cursor(9, 2), appliedSignal(10)), nil},
	} {
		t.Run(test.name, func(t *testing.T) {
			options.signal = test.signal
			options.offline = test.signal == nil
			updateCalls.Store(0)
			replayed, abandoned := runWorkflowReplay(t.Context(), test.history, start, wfInput, wf, options)
			if abandoned || replayed.err != nil || replayed.command == nil || replayed.command.Result == nil {
				t.Fatalf("expected a replayed completion, got %+v", replayed)
			}
			var output int
			if err := decodeTestResult(replayed.command.Result.Blob, &output); err != nil || output != 49 || updateCalls.Load() != 1 {
				t.Fatalf("completed with result %d after %d update calls: %v", output, updateCalls.Load(), err)
			}
		})
	}
	closed := append(append([]historyEvent{}, opened...), cursor(6, 1), appliedSignal(7),
		event("UpdateApplied", 8, update), updateOutcomeFixture(t, 9, "", result), cursor(10, 2))
	updateCalls.Store(0)
	options.signal = nil
	replayed, _ := runWorkflowReplay(t.Context(), closed, start, wfInput, wf, options)
	if replayed.err == nil || !strings.Contains(replayed.err.Error(), "does not belong to an open durable wait") || updateCalls.Load() != 0 {
		t.Fatalf("recorded application accepted an update after the wait closed: %+v", replayed)
	}
}

func TestWorkflowUpdateInheritsValuesAndReplaysBeforeTimerResolution(t *testing.T) {
	type stateKey struct{}
	type value struct{ Number int64 }
	want := value{Number: 9007199254740993}
	start := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	accepted := acceptedWorkflowUpdate{
		ID: "update-1", CommandID: "command-1", RunID: "run-1", Name: "record",
		Arguments: json.RawMessage(`{"codec":"avro","blob":"` + encodeHistoryValue(t, []any{want}) + `"}`),
	}
	admission, err := json.Marshal(accepted)
	if err != nil {
		t.Fatal(err)
	}
	history := []historyEvent{
		{Sequence: 1, Kind: "StartAccepted"},
		{Sequence: 2, Kind: "WorkflowStarted"},
		{Sequence: 3, Kind: "TimerScheduled", Recorded: start,
			Payload: json.RawMessage(`{"sequence":1,"timer_id":"timer-1","delay_seconds":8}`)},
		{Sequence: 4, Kind: "UpdateAccepted", Recorded: start.Add(time.Second), Payload: admission},
	}
	wf := bindHandler(RegistrationSite{}, func(ctx workflow.Context, _ durableworkflow.Unit) (value, error) {
		ctx.Logger().Info("start")
		state := new(value)
		ctx = workflow.WithValue(ctx, stateKey{}, state)
		err := workflow.Sleep(ctx, 8*time.Second)
		return *state, err
	})
	update := bindHandler(RegistrationSite{}, func(ctx workflow.Context, updated value) (value, error) {
		current, ok := ctx.Value(stateKey{}).(*value)
		if !ok || !ctx.Now().Equal(start) {
			return value{}, errors.New("update lost its replay view")
		}
		ctx.Logger().Info("apply update")
		*current = updated
		return updated, nil
	})
	var logs capturedRecords
	options := replayOptions{
		logger: slog.New(captureHandler{store: &logs}),
		runID:  "run-1", updateHandlers: map[string]registeredHandler[workflow.Context]{"record": update},
	}
	input, err := avro.Marshal(durableworkflow.Unit{})
	if err != nil {
		t.Fatal(err)
	}
	pending, abandoned := runWorkflowReplay(t.Context(), history, start, input, wf, options)
	if abandoned || pending.err != nil || pending.command != nil {
		t.Fatalf("a pending update ran without a claim: %+v", pending)
	}
	options.updateID = accepted.ID
	applied, abandoned := runWorkflowReplay(t.Context(), history, start, input, wf, options)
	if abandoned || applied.err != nil || applied.command == nil || applied.command.Type != "complete_update" || applied.command.UpdateID != accepted.ID {
		t.Fatalf("claimed update did not complete: %+v", applied)
	}
	var result value
	if err := decodeTestResult(applied.command.Result.Blob, &result); err != nil || result != want {
		t.Fatalf("claimed update result = %+v, %v", result, err)
	}
	body, err := json.Marshal(struct {
		acceptedWorkflowUpdate
		Result *avroEnvelope `json:"result"`
	}{acceptedWorkflowUpdate: accepted, Result: applied.command.Result})
	if err != nil {
		t.Fatal(err)
	}
	history = append(history,
		historyEvent{Sequence: 5, Kind: "UpdateApplied", Recorded: start.Add(2 * time.Second), Payload: admission},
		historyEvent{Sequence: 6, Kind: "UpdateCompleted", Recorded: start.Add(2 * time.Second), Payload: body},
		historyEvent{Sequence: 7, Kind: "MessageCursorAdvanced", Payload: json.RawMessage(`{"stream_key":"instance:invoice","previous_position":0,"new_position":1}`)},
		historyEvent{Sequence: 8, Kind: "TimerFired", Recorded: start.Add(8 * time.Second),
			Payload: json.RawMessage(`{"sequence":1,"timer_id":"timer-1","delay_seconds":8}`)},
	)
	options.updateID, options.offline = "", true
	options.payloadLimits = workerPayloadLimits{PayloadBytes: 1}
	completed, abandoned := runWorkflowReplay(t.Context(), history, start, input, wf, options)
	if abandoned || completed.err != nil || completed.command == nil || completed.command.Type != "complete_workflow" {
		t.Fatalf("replayed workflow did not complete: %+v", completed)
	}
	if err := decodeTestResult(completed.command.Result.Blob, &result); err != nil || result != want {
		t.Fatalf("replay did not reconstruct the update: %+v, %v", result, err)
	}
	if len(logs.records) != 1 || logs.records[0]["msg"] != "apply update" {
		t.Fatalf("update logs = %v, want only the live handler", logs.records)
	}

	for _, tc := range []struct {
		name    string
		handler registeredHandler[workflow.Context]
	}{
		{name: "different result", handler: bindHandler(RegistrationSite{}, func(workflow.Context, value) (value, error) {
			return value{Number: 7}, nil
		})},
		{name: "handler error", handler: bindHandler(RegistrationSite{}, func(workflow.Context, value) (value, error) {
			return value{}, errors.New("fixture handler error")
		})},
		{name: "panic", handler: bindHandler(RegistrationSite{}, func(workflow.Context, value) (value, error) {
			panic("fixture panic")
		})},
		{name: "encoding failure", handler: bindHandler(RegistrationSite{}, func(workflow.Context, value) (chan int, error) {
			return make(chan int), nil
		})},
	} {
		t.Run(tc.name, func(t *testing.T) {
			options.updateHandlers["record"] = tc.handler
			changed, abandoned := runWorkflowReplay(t.Context(), history, start, input, wf, options)
			var mismatch *ShapeMismatch
			if abandoned || changed.command != nil || !errors.As(changed.err, &mismatch) || mismatch.Reason != "recorded_command_detail_mismatch" {
				t.Fatalf("a changed update outcome did not stop replay: %+v", changed)
			}
		})
	}
}

func TestRunOneWorkflowReportsOneFencedUpdateOutcome(t *testing.T) {
	type input struct {
		Value   int64
		Comment string
	}
	const expected = 9007199254740993
	claim := newWorkflowClaimFixture(t)
	claim.UpdateID = "update-1"
	claim.Events = append(claim.Events,
		timerEvent(3, "TimerScheduled", 1, "timer-1", 1, claim.Clock.Start),
		historyEvent{Sequence: 4, Kind: "UpdateAccepted", Payload: json.RawMessage(`{"workflow_run_id":"run-1",
			"workflow_command_id":"command-1","update_id":"update-1","update_name":"record",
			"arguments":{"codec":"avro","blob":"` + encodeHistoryValue(t, []any{input{Value: expected}}) + `"}}`)})
	claim.LastSequence = 4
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
			if report == 1 && (command.Type != "complete_update" || command.UpdateID != claim.UpdateID || command.Result == nil ||
				command.Result.Codec != "avro" || decodeTestResult(command.Result.Blob, &value) != nil || value.Value != expected) {
				t.Errorf("update completion lost the admitted ID or exact value: %+v", command)
			}
			if report == 2 && (command.Type != "fail_update" || command.UpdateID != claim.UpdateID ||
				command.Result != nil || command.ExceptionClass != "GoUpdateResultTooLarge") {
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
	if worked, err := registration.RunOneWorkflow(t.Context()); !worked || err == nil ||
		err.Error() != "workflow update delivery requires Server negotiation" || reports.Load() != 0 || refusals.Load() != 1 {
		t.Fatalf("unnegotiated update worked=%t reports=%d refusals=%d err=%v", worked, reports.Load(), refusals.Load(), err)
	}
	registration.serveUpdates = true
	if worked, err := registration.RunOneWorkflow(t.Context()); !worked || err != nil || reports.Load() != 1 {
		t.Fatalf("update claim worked=%t reports=%d err=%v", worked, reports.Load(), err)
	}
	registration.payloadLimits = workerPayloadLimits{PayloadBytes: 1024, CompletionBytes: 256}
	registration.updates[claim.Type]["record"] = bindHandler(RegistrationSite{}, func(_ workflow.Context, got input) (input, error) {
		got.Comment = strings.Repeat("a", 256)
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
		{name: "payload size", class: "GoUpdateResultTooLarge", message: "Go update result exceeds the Server limit", limit: 4,
			handler: wrap(func(workflow.Context, input) (string, error) { return "longer result", nil })},
		{name: "classified error", class: "InvoiceRejected", message: strings.Repeat("é", 2048),
			handler: wrap(func(workflow.Context, input) (string, error) {
				return "", &durableworkflow.ApplicationError{
					Type: "InvoiceRejected", Message: strings.Repeat("é", 2049), NonRetryable: true,
				}
			})},
	} {
		t.Run(tc.name, func(t *testing.T) {
			claim := newWorkflowClaimFixture(t)
			start := claim.Clock.Start
			history := append(claim.Events,
				timerEvent(3, "TimerScheduled", 1, "timer-1", 1, start),
				updateAdmissionFixture(t, input{Value: 300}))
			wf := bindHandler(RegistrationSite{}, func(ctx workflow.Context, _ durableworkflow.Unit) (string, error) {
				return "", workflow.Sleep(ctx, time.Second)
			})
			handlers := make(map[string]registeredHandler[workflow.Context])
			if tc.handler.execute != nil {
				handlers["record"] = tc.handler
			}
			r, abandoned := runWorkflowReplay(t.Context(), history, start,
				workflowUpdateTestInput(t), wf, replayOptions{
					runID: "run-1", updateID: "update-1", updateHandlers: handlers,
					payloadLimits: workerPayloadLimits{PayloadBytes: tc.limit},
				})
			if abandoned || r.err != nil || r.command == nil || r.command.Type != "fail_update" ||
				r.command.UpdateID != "update-1" || r.command.ExceptionClass != tc.class ||
				r.command.Message != tc.message || r.command.ExceptionType != tc.reason || !utf8.ValidString(r.command.Message) {
				t.Fatalf("claimed update reported %+v, error %v", r.command, r.err)
			}
			if (tc.reason != "" || tc.class == "InvoiceRejected") && (r.command.NonRetryable == nil || !*r.command.NonRetryable) {
				t.Fatal("failed update lost its non-retryable classification")
			}
		})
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
			"arguments":` + string(externalPayloadTestEnvelope(referenceID, blob)) + `}`)})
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
			replayOptions{reader: reader, runID: "run-1", updateID: "update-1",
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
		if result.err != nil || result.command == nil || result.command.Type != "complete_update" ||
			result.command.UpdateID != "update-1" || result.command.Result == nil ||
			result.command.Result.Blob != encodeHistoryValue(t, argument) || calls.Load() != 1 {
			t.Fatalf("verified input did not complete the original update: %+v", result)
		}
	}
}

func TestProtectedReferencedUpdateResultIsVerifiedBeforeReplayingHandlers(t *testing.T) {
	const referenceID = "ep_01M6AMBC6WGHS4SECC1QCWFC39"
	const argument = "accepted input"
	claim := newWorkflowClaimFixture(t)
	admission := updateAdmissionFixture(t, argument)
	protector := replayFixtureProtector{frames: make(map[payload.Boundary][]byte)}
	blob := protector.frame(t, payload.UpdateResult, encodeHistoryValue(t, argument))
	history := append(claim.Events,
		timerEvent(3, "TimerScheduled", 1, "timer-1", 1, claim.Clock.Start),
		admission,
		historyEvent{Sequence: 5, Kind: "UpdateApplied", Payload: admission.Payload},
		historyEvent{Sequence: 6, Kind: "UpdateCompleted", Payload: json.RawMessage(`{
			"workflow_run_id":"run-1","workflow_command_id":"command-1","update_id":"update-1","update_name":"record",
			"result":` + string(externalPayloadTestEnvelope(referenceID, blob)) + `}`)},
		timerEvent(7, "TimerFired", 1, "timer-1", 1, claim.Clock.Start.Add(time.Second)))
	var workflows, updates atomic.Int32
	wf := bindHandler(RegistrationSite{}, func(ctx workflow.Context, _ durableworkflow.Unit) (string, error) {
		workflows.Add(1)
		return "completed", workflow.Sleep(ctx, time.Second)
	})
	update := bindHandler(RegistrationSite{}, func(_ workflow.Context, value string) (string, error) {
		updates.Add(1)
		return value, nil
	})
	for _, corrupt := range []bool{true, false} {
		reader := replayPayloadReader{
			codec: payload.Codec{Protector: &protector, AllowPlainRead: true}, namespace: replayFixtureNamespace,
			fetchExternal: func(_ context.Context, ref transport.ExternalPayloadReference) ([]byte, error) {
				data := []byte(blob)
				if corrupt {
					data[0] ^= 1
				}
				return data, ref.Verify(data)
			},
		}
		result, abandoned := runWorkflowReplay(t.Context(), history, claim.Clock.Start, workflowUpdateTestInput(t), wf,
			replayOptions{reader: reader, runID: "run-1", offline: true,
				updateHandlers: map[string]registeredHandler[workflow.Context]{"record": update}})
		if abandoned {
			t.Fatal("replay abandoned the fixture")
		}
		if corrupt {
			var fault *workflowHistoryDecodeError
			if !errors.As(result.err, &fault) || fault.event != "UpdateCompleted" || fault.sequence != 6 ||
				result.command != nil || workflows.Load() != 0 || updates.Load() != 0 {
				t.Fatalf("corrupt update result reached a handler: %+v", result)
			}
			continue
		}
		if result.err != nil || result.command == nil || result.command.Type != "complete_workflow" ||
			workflows.Load() != 1 || updates.Load() != 1 {
			t.Fatalf("verified update result did not replay: %+v", result)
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
			kind, reason, message := "GoWorkflowPayloadDecodeFailure", "payload_type_mismatch", "Go workflow history payload could not be decoded"
			if reportNumber == 2 {
				kind, reason, message = "GoWorkflowUpdateHandlerUnavailable", updateHandlerUnavailableReason, "Go workflow update handler is not registered"
			}
			if err := json.NewDecoder(request.Body).Decode(&report); err != nil || report.workflowFence != claim.workflowFence ||
				report.Failure.Type != kind || report.Failure.Reason != reason ||
				report.Failure.Sequence != admission.Sequence || report.Failure.Message != message {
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

func TestWorkflowUpdateDoesNotRunWithoutAClaimedWait(t *testing.T) {
	start := newWorkflowClaimFixture(t).Clock.Start
	admission := updateAdmissionFixture(t, durableworkflow.Unit{})
	for _, tc := range []struct {
		name        string
		step        historyEvent
		tail        []historyEvent
		updateID    string
		errorText   string
		wantCommand string
	}{
		{name: "failed outcome is not replayed", step: timerEvent(3, "TimerScheduled", 1, "timer-1", 1, start), tail: []historyEvent{
			updateOutcomeFixture(t, 5, "failed-update", ""), timerEvent(6, "TimerFired", 1, "timer-1", 1, start.Add(time.Second)),
		}, wantCommand: "complete_workflow"},
		{name: "new command would be authored", step: historyEvent{Sequence: 3, Kind: "UpdateRejected", Payload: json.RawMessage(`{}`)},
			updateID: "update-1", errorText: "workflow update requires a recorded open durable wait"},
		{name: "no open wait for committed application", step: historyEvent{Sequence: 3, Kind: "UpdateRejected", Payload: json.RawMessage(`{}`)},
			tail: []historyEvent{
				{Sequence: 5, Kind: "UpdateApplied", Payload: admission.Payload},
				updateOutcomeFixture(t, 6, "", encodeHistoryValue(t, "previous outcome")),
			}, errorText: "workflow update application does not belong to an open durable wait"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			claim := newWorkflowClaimFixture(t)
			history := append(claim.Events, tc.step, admission)
			history = append(history, tc.tail...)
			wf := bindHandler(RegistrationSite{}, func(ctx workflow.Context, _ durableworkflow.Unit) (string, error) {
				return "complete", workflow.Sleep(ctx, time.Second)
			})
			update := bindHandler(RegistrationSite{}, func(workflow.Context, durableworkflow.Unit) (string, error) {
				t.Error("the update handler ran outside a claimed or recorded application")
				return "", nil
			})
			result, abandoned := runWorkflowReplay(t.Context(), history, start, workflowUpdateTestInput(t), wf,
				replayOptions{runID: "run-1", updateID: tc.updateID, updateHandlers: map[string]registeredHandler[workflow.Context]{"record": update}})
			if abandoned || (tc.errorText != "" && (result.err == nil || result.err.Error() != tc.errorText || result.command != nil)) ||
				(tc.wantCommand != "" && (result.err != nil || result.command == nil || result.command.Type != tc.wantCommand)) {
				t.Fatalf("unexpected replay result: %+v, abandoned=%t", result, abandoned)
			}
		})
	}
}

func workflowUpdateTestInput(t *testing.T) []byte {
	t.Helper()
	input, err := avro.Marshal(durableworkflow.Unit{})
	if err != nil {
		t.Fatal(err)
	}
	return input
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
