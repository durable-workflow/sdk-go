package worker

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/durable-workflow/sdk-go"
	"github.com/durable-workflow/sdk-go/avro"
	"github.com/durable-workflow/sdk-go/workflow"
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
		*current = updated
		return updated, nil
	})
	options := replayOptions{
		runID: "run-1", updateHandlers: map[string]registeredHandler[workflow.Context]{"record": update},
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
	options.updateHandlers["record"] = bindHandler(RegistrationSite{}, func(_ workflow.Context, _ value) (value, error) {
		return value{Number: 7}, nil
	})
	changed, abandoned := runWorkflowReplay(t.Context(), history, start, input, wf, options)
	var mismatch *ShapeMismatch
	if abandoned || changed.command != nil || !errors.As(changed.err, &mismatch) || mismatch.Reason != "recorded_command_detail_mismatch" {
		t.Fatalf("a changed update outcome did not stop replay: %+v", changed)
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
	var reports atomic.Int32
	registration := newWorkflowTaskHTTPWorker(t, func(ctx workflow.Context, _ durableworkflow.Unit) (string, error) {
		return "", workflow.Sleep(ctx, time.Second)
	}, func(w http.ResponseWriter, request *http.Request) {
		switch request.URL.Path {
		case workflowTaskPath + "/poll":
			writeWorkflowClaimFixture(w, claim)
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
	registration.serveUpdates = true
	registration.updates = map[string]map[string]registeredHandler[workflow.Context]{claim.Type: {
		"record": bindHandler(RegistrationSite{}, func(_ workflow.Context, got input) (input, error) { return got, nil }),
	}}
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
