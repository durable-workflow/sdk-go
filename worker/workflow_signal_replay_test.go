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

func TestWorkflowSignalNeedsTheClaimOrItsAppliedHistory(t *testing.T) {
	type signalInput struct{ Value int64 }
	start := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	receive := start.Add(time.Second)
	input := signalInput{Value: 9007199254740993}
	args := avroEnvelope{Codec: "avro", Blob: encodeHistoryValue(t, []any{input})}
	value := avroEnvelope{Codec: "avro", Blob: encodeHistoryValue(t, input)}
	event := func(kind string, i int, at time.Time, payload any) historyEvent {
		t.Helper()
		b, err := json.Marshal(payload)
		if err != nil {
			t.Fatal(err)
		}
		return historyEvent{Sequence: i, Kind: kind, Recorded: at, Payload: b}
	}
	history := []historyEvent{
		{Sequence: 1, Kind: "StartAccepted"},
		{Sequence: 2, Kind: "WorkflowStarted"},
		event("SignalWaitOpened", 3, start, map[string]any{"sequence": 1, "signal_name": "advance", "signal_wait_id": "wait-1"}),
		event("SignalReceived", 4, receive, map[string]any{
			"signal_id": "signal-1", "signal_name": "advance", "signal_wait_id": "wait-1", "workflow_command_id": "command-1",
			"workflow_run_id": "run-1", "workflow_instance_id": "instance-1", "arguments": args,
		}),
		event("MessageCursorAdvanced", 5, receive.Add(time.Second), map[string]any{
			"stream_key": "instance:instance-1", "previous_position": 0, "new_position": 1,
		}),
		event("SignalApplied", 6, receive.Add(time.Second), map[string]any{
			"sequence": 1, "signal_id": "signal-1", "signal_name": "advance", "signal_wait_id": "wait-1",
			"workflow_command_id": "command-1", "value": value,
		}),
	}

	ref := durableworkflow.Signal[signalInput]("advance")
	wfInput, err := avro.Marshal(durableworkflow.Unit{})
	if err != nil {
		t.Fatal(err)
	}
	handler := bindHandler(RegistrationSite{}, func(ctx workflow.Context, _ durableworkflow.Unit) (signalInput, error) {
		got, err := workflow.AwaitSignal(ctx, ref)
		if err == nil && !ctx.Now().Equal(receive) {
			return signalInput{}, errors.New("signal incorrectly changed its replay time")
		}
		return got, err
	})
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	replay := func(events []historyEvent, signal *claimedSignal) replayResult {
		got, abandoned := runWorkflowReplay(ctx, events, start, wfInput, handler, replayOptions{signal: signal})
		if abandoned {
			t.Fatal("fixture abandoned its coroutine")
		}
		return got
	}
	opened := replay(history[:2], nil)
	if opened.err != nil || opened.command == nil || opened.command.Type != "open_signal_wait" || opened.command.SignalName != "advance" {
		t.Fatalf("first wait produced %+v", opened)
	}
	unclaimed := replay(history[:4], nil)
	if unclaimed.err != nil || unclaimed.command != nil {
		t.Fatalf("received signal without claim advanced the workflow: %+v", unclaimed)
	}
	claim := &claimedSignal{Run: "run-1", Name: "advance", ID: "signal-1", Command: "command-1", Arguments: args}
	live := replay(history[:4], claim)
	offline := replay(history, nil)
	if live.err != nil || offline.err != nil || live.command == nil || !reflect.DeepEqual(live.command, offline.command) {
		t.Fatalf("live and offline results differ: %+v and %+v", live, offline)
	}
	var got signalInput
	if err := decodeTestResult(live.command.Result.Blob, &got); err != nil || got != input {
		t.Fatalf("signal input = %+v, %v", got, err)
	}
	wrongRef := durableworkflow.Signal[struct{ Value string }]("advance")
	wrong := bindHandler(RegistrationSite{}, func(ctx workflow.Context, _ durableworkflow.Unit) (string, error) {
		_, _ = workflow.AwaitSignal(ctx, wrongRef)
		return "ignored the conversion failure", nil
	})
	refused, abandoned := runWorkflowReplay(ctx, history[:4], start, wfInput, wrong, replayOptions{signal: claim})
	var fault *workflowHistoryDecodeError
	if abandoned || refused.command != nil || !errors.As(refused.err, &fault) || fault.reason != "payload_type_mismatch" || fault.sequence != 4 {
		t.Fatalf("wrong Go signal destination produced %+v, abandoned=%t", refused, abandoned)
	}
	claim.ID = "unrelated-signal"
	if bad := replay(history[:4], claim); bad.err == nil || bad.command != nil {
		t.Fatalf("mismatched claim advanced the workflow: %+v", bad)
	}
}
