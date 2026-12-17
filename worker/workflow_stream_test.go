package worker

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/workflow"
)

func TestWorkflowStreamEmitsRecordSideEffectDirectives(t *testing.T) {
	type token struct {
		Text string `json:"text"`
	}
	server, err := runLocalWorkflow(t, &localServer{}, false, func(ctx workflow.Context) (string, error) {
		if err := workflow.AppendStreamWithOptions(ctx, "tokens", workflow.StreamAppendOptions{MaxPendingItems: 50},
			workflow.StreamItem{Payload: token{Text: "hi"}, ItemType: "token", ContentType: "application/json"},
			workflow.StreamItem{PayloadReference: "s3://bucket/item"},
		); err != nil {
			return "", err
		}
		if err := workflow.CloseStream(ctx, "tokens", time.Hour); err != nil {
			return "", err
		}
		if err := workflow.FailStream(ctx, "progress", "stopped", 0); err != nil {
			return "", err
		}
		return "done", nil
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	commands := localCommands(t, server.completion)
	if len(commands) != 4 {
		t.Fatalf("commands = %v", commands)
	}
	directive := func(index int) map[string]any {
		t.Helper()
		command := commands[index]
		result, _ := command["result"].(map[string]any)
		value, err := avro.DecodeBlob(result["blob"].(string))
		if command["type"] != "record_side_effect" || err != nil || !value.Equal(avro.Null()) {
			t.Fatalf("command %d = %v", index, command)
		}
		return command["workflow_stream"].(map[string]any)
	}
	appendDirective := directive(0)
	if appendDirective["operation"] != "append" || appendDirective["stream_name"] != "tokens" ||
		appendDirective["command_identity"] != "task-1" || appendDirective["command_ordinal"] != 0.0 ||
		appendDirective["max_pending_items"] != 50.0 {
		t.Errorf("append = %v", appendDirective)
	}
	items := appendDirective["items"].([]any)
	first, second := items[0].(map[string]any), items[1].(map[string]any)
	payload := first["payload"].(map[string]any)
	value, err := avro.DecodeBlob(payload["blob"].(string))
	if err != nil || first["payload_codec"] != "avro" || first["idempotency_key"] != "dw-stream:task-1:0:0" ||
		first["item_type"] != "token" || first["content_type"] != "application/json" {
		t.Errorf("first item = %v, %v", first, err)
	}
	var decoded token
	if err := value.Decode(&decoded); err != nil || decoded.Text != "hi" {
		t.Errorf("first payload = %v, %v", decoded, err)
	}
	if second["payload_reference"] != "s3://bucket/item" || second["payload"] != nil || second["idempotency_key"] != "dw-stream:task-1:0:1" {
		t.Errorf("second item = %v", second)
	}
	if closeDirective := directive(1); closeDirective["operation"] != "close" || closeDirective["command_ordinal"] != 1.0 ||
		closeDirective["retention_seconds"] != 3600.0 || closeDirective["items"] != nil {
		t.Errorf("close = %v", closeDirective)
	}
	if errorDirective := directive(2); errorDirective["operation"] != "error" || errorDirective["error_reason"] != "stopped" ||
		errorDirective["stream_name"] != "progress" || errorDirective["command_ordinal"] != 2.0 || errorDirective["retention_seconds"] != nil {
		t.Errorf("error = %v", errorDirective)
	}
}

func TestWorkflowStreamReplaysRecordedSideEffectsWithoutEmitting(t *testing.T) {
	start := time.Date(2026, 12, 17, 12, 0, 0, 0, time.UTC)
	null := encodeHistoryValue(t, nil)
	history := []historyEvent{
		{Sequence: 1, Kind: "StartAccepted"}, {Sequence: 2, Kind: "WorkflowStarted"},
		{Sequence: 3, Kind: "SideEffectRecorded", Recorded: start, Payload: json.RawMessage(`{"sequence":1,"result":{"codec":"avro","blob":"` + null + `"}}`)},
	}
	result := replayLocal(t, history, start, func(ctx workflow.Context) (string, error) {
		if err := workflow.AppendStream(ctx, "tokens", workflow.StreamItem{Payload: "a"}); err != nil {
			return "", err
		}
		return "replayed", nil
	})
	if result.err != nil || result.command == nil || result.command.Type != "complete_workflow" || len(result.prefix) != 0 {
		t.Fatalf("replay = %+v, prefix %v, %v", result.command, result.prefix, result.err)
	}
	// A timer where history has the stream's side effect is a mismatch.
	mismatched := replayLocal(t, history, start, func(ctx workflow.Context) (string, error) {
		return "", workflow.Sleep(ctx, time.Second)
	})
	var mismatch *ShapeMismatch
	if !errors.As(mismatched.err, &mismatch) {
		t.Errorf("timer on stream history = %v", mismatched.err)
	}
}

func TestWorkflowStreamNeedsADurableIdentityAndRefusesBadInput(t *testing.T) {
	start := time.Date(2026, 12, 17, 12, 0, 0, 0, time.UTC)
	history := []historyEvent{{Sequence: 1, Kind: "StartAccepted"}, {Sequence: 2, Kind: "WorkflowStarted"}}
	emit := bindHandler(RegistrationSite{}, func(ctx workflow.Context, _ durableworkflow.Unit) (string, error) {
		return "", workflow.AppendStream(ctx, "tokens", workflow.StreamItem{Payload: "a"})
	})
	input, err := avro.Marshal(durableworkflow.Unit{})
	if err != nil {
		t.Fatal(err)
	}
	result, _ := runWorkflowReplay(t.Context(), history, start, input, emit, replayOptions{runID: "run-1"})
	if !errors.Is(result.err, errStreamDirectivesUnavailable) {
		t.Errorf("emit without the Server capability = %v", result.err)
	}
	result, _ = runWorkflowReplay(t.Context(), history, start, input, emit, replayOptions{runID: "run-1", streamDirectives: true})
	if !errors.Is(result.err, errStreamIdentityMissing) {
		t.Errorf("emit without identity = %v", result.err)
	}
	for name, invalid := range map[string]func(workflow.Context) error{
		"bad name": func(ctx workflow.Context) error {
			return workflow.AppendStream(ctx, "-tokens", workflow.StreamItem{Payload: 1})
		},
		"no items": func(ctx workflow.Context) error { return workflow.AppendStream(ctx, "tokens") },
		"both": func(ctx workflow.Context) error {
			return workflow.AppendStream(ctx, "t", workflow.StreamItem{Payload: 1, PayloadReference: "r"})
		},
		"retention":    func(ctx workflow.Context) error { return workflow.CloseStream(ctx, "t", 1500*time.Millisecond) },
		"empty reason": func(ctx workflow.Context) error { return workflow.FailStream(ctx, "t", "", 0) },
		"long reason":  func(ctx workflow.Context) error { return workflow.FailStream(ctx, "t", strings.Repeat("x", 192), 0) },
	} {
		result := replayLocal(t, history, start, func(ctx workflow.Context) (string, error) {
			if err := invalid(ctx); err == nil || errors.Is(err, errStreamIdentityMissing) || errors.Is(err, errStreamDirectivesUnavailable) {
				return "", errors.New("accepted invalid stream input")
			}
			return "refused", nil
		})
		if result.err != nil {
			t.Errorf("%s: %v", name, result.err)
		}
	}
}

func TestWorkflowStreamRefusesAServerThatWouldDropIt(t *testing.T) {
	server, err := runLocalWorkflow(t, &localServer{dropsStreams: true}, false, func(ctx workflow.Context) (string, error) {
		return "", workflow.AppendStream(ctx, "tokens", workflow.StreamItem{Payload: "a"})
	}, nil)
	if !errors.Is(err, errStreamDirectivesUnavailable) || server.completion != nil || server.failure == nil {
		t.Fatalf("error = %v, completion = %v, failure = %v", err, server.completion, server.failure)
	}
}
