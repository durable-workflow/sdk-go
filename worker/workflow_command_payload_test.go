package worker

import (
	"encoding/base64"
	"errors"
	"slices"
	"testing"

	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/payload"
	"go.durable-workflow.com/sdk/worker/internal/failure"
)

type commandPayloadProtector struct {
	contexts []payload.Context
}

func (p *commandPayloadProtector) Seal(ctx payload.Context, _ []byte) (avro.ProtectedValue, error) {
	p.contexts = append(p.contexts, ctx)
	return avro.ProtectedValue{KeyID: string(ctx.Boundary), Nonce: make([]byte, 24), Ciphertext: make([]byte, 16)}, nil
}

func (*commandPayloadProtector) Open(payload.Context, avro.ProtectedValue) ([]byte, error) {
	return nil, payload.ErrAuthenticationFailed
}

func TestPrepareWorkflowCommandsPreservesReplayFrames(t *testing.T) {
	blob, err := avro.EncodeBlob(avro.Long(42))
	if err != nil {
		t.Fatal(err)
	}
	plain := &avroEnvelope{Codec: "avro", Blob: blob}
	replay := []workflowCommand{
		{Type: "schedule_activity", Arguments: plain},
		{Type: "start_child_workflow", Arguments: plain},
		{Type: "continue_as_new", Arguments: plain},
		{Type: "record_side_effect", Result: plain},
		{Type: "complete_workflow", Result: plain},
		{Type: "complete_update", Result: plain},
		{Type: "start_timer"},
	}
	boundaries := []payload.Boundary{payload.ActivityInput, payload.WorkflowInput, payload.WorkflowInput,
		payload.SideEffectResult, payload.WorkflowResult, payload.UpdateResult}
	protector := &commandPayloadProtector{}
	r := Registration{namespace: "Registered.Namespace", payloadCodec: payload.Codec{Protector: protector}}
	request := slices.Clone(replay)
	if err := r.prepareWorkflowCommands(request); err != nil {
		t.Fatal(err)
	}
	if len(protector.contexts) != len(boundaries) {
		t.Fatalf("coded %d commands, want %d", len(protector.contexts), len(boundaries))
	}
	for i, boundary := range boundaries {
		ctx := payload.Context{Namespace: "Registered.Namespace", Boundary: boundary}
		if got := protector.contexts[i]; got != ctx {
			t.Errorf("command %s context = %+v, want %+v", replay[i].Type, got, ctx)
		}
		original, transformed := replay[i].Arguments, request[i].Arguments
		if original == nil {
			original, transformed = replay[i].Result, request[i].Result
		}
		if original.Blob != blob || transformed == original || transformed.Codec != "avro" {
			t.Fatalf("command %s transformed an original replay envelope", replay[i].Type)
		}
		raw, err := base64.StdEncoding.DecodeString(transformed.Blob)
		frame, frameErr := avro.DecodeProtectedValue(raw)
		if err != nil || frameErr != nil || frame.KeyID != string(boundary) {
			t.Errorf("command %s has incorrect %s frame: %v, %v", replay[i].Type, boundary, err, frameErr)
		}
	}
	if timer := request[len(request)-1]; timer.Arguments != nil || timer.Result != nil {
		t.Fatal("timer command acquired a payload")
	}
}

func TestPrepareWorkflowCommandsRefusesUnmappedAndOversizedFrames(t *testing.T) {
	blob, err := avro.EncodeBlob(avro.Long(42))
	if err != nil {
		t.Fatal(err)
	}
	plain := &avroEnvelope{Codec: "avro", Blob: blob}
	protector := &commandPayloadProtector{}
	r := Registration{namespace: "Registered.Namespace", payloadCodec: payload.Codec{Protector: protector},
		payloadLimits: workerPayloadLimits{PayloadBytes: len(blob)}}
	unsupported := [][]workflowCommand{
		{{Type: "start_timer", Arguments: plain}},
		{{Type: "fail_workflow", Exception: &failure.Application{Details: &failure.Details{Codec: "avro", Blob: blob}}}},
	}
	for _, commands := range unsupported {
		if err := r.prepareWorkflowCommands(commands); !errors.Is(err, &avro.Error{Code: avro.CodePayloadEnvelopeUnsupported}) {
			t.Errorf("unmapped command payload accepted: %v", err)
		}
	}
	if len(protector.contexts) != 0 {
		t.Fatal("unmapped payload reached the protector")
	}
	var oversized *workflowPayloadTooLarge
	if err := r.prepareWorkflowCommands([]workflowCommand{{Type: "complete_workflow", Result: plain}}); !errors.As(err, &oversized) || oversized.limit != len(blob) || oversized.bytes <= oversized.limit {
		t.Fatalf("protected output did not account for frame growth: %v", err)
	}
}
