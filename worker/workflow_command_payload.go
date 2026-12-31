package worker

import (
	"context"
	"encoding/json"

	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/internal/framelimit"
	"go.durable-workflow.com/sdk/internal/transport"
	"go.durable-workflow.com/sdk/internal/workflowcontext"
	"go.durable-workflow.com/sdk/payload"
)

// prepareWorkflowCommands transforms new commands on the completion request's
// copy. The replay matcher keeps its original frames for comparing history.
func (r *Registration) prepareWorkflowCommands(commands []workflowCommand) error {
	for i := range commands {
		if err := r.checkCommandValues(&commands[i]); err != nil {
			return err
		}
	}
	if r.payloadCodec.Protector == nil {
		return nil
	}
	for i := range commands {
		command := &commands[i]
		if command.Type == externalSignalCommand {
			// Native admits external signal arguments only as plain Avro.
			return &avro.Error{Code: avro.CodePayloadEnvelopeUnsupported, Message: "external signals do not support payload protection"}
		}
		if command.Type == serviceOperationCommand {
			// The request crosses namespaces, whose workers can't open this
			// namespace's protected payloads.
			return &avro.Error{Code: avro.CodePayloadEnvelopeUnsupported, Message: "service operations do not support payload protection"}
		}
		if command.Type == scopeRequestCommand && command.Reason != nil {
			// The reason comes from workflow code and would be readable.
			command.Reason = nil
			r.reasonLeftOut.Do(func() {
				r.logger.Warn("Go worker sent a scope cancellation without its reason, because payload protection doesn't cover the text",
					"worker_id", r.workerID)
			})
		}
		arguments, result := workflowCommandBoundaries(command.Type)
		if command.Exception != nil && command.Exception.Details != nil {
			failed := *command.Exception
			failed.Details = nil
			command.Exception = &failed
			r.leaveOutDetails()
		}
		if (command.Arguments != nil && arguments == "") || (command.Result != nil && result == "") {
			return &avro.Error{Code: avro.CodePayloadEnvelopeUnsupported, Message: "workflow command has an unsupported payload boundary"}
		}
		var err error
		command.Arguments, err = r.sealPayload(arguments, command.Arguments)
		if err != nil {
			return err
		}
		command.Result, err = r.sealPayload(result, command.Result)
		if err != nil {
			return err
		}
	}
	return nil
}

// checkCommandValues refuses a value of the workflow's code that no worker
// could read back from the history.
func (r *Registration) checkCommandValues(command *workflowCommand) error {
	values := []*avroEnvelope{command.Arguments, command.Result, command.Entries}
	if command.serviceOperationFields != nil {
		values = append(values, command.Request)
	}
	if command.WorkflowStream != nil {
		for _, item := range command.WorkflowStream.Items {
			values = append(values, item.Payload)
		}
	}
	for _, value := range values {
		if value == nil || len(value.External) != 0 {
			continue
		}
		if err := framelimit.CheckBlob(r.payloadCodec.DecodeOptions, value.Blob); err != nil {
			return &workflowcontext.UnencodableValue{Use: "a value of the command " + command.Type, Cause: err}
		}
	}
	return nil
}

// leaveOutDetails logs once that failures are reported without their details,
// which would be readable on the Server.
func (r *Registration) leaveOutDetails() {
	r.detailsLeftOut.Do(func() {
		r.logger.Warn("Go worker reported a failure without its details, because payload protection doesn't cover them",
			"worker_id", r.workerID)
	})
}

func (r *Registration) leaveOutHeartbeatDetails() {
	r.progressLeftOut.Do(func() {
		r.logger.Warn("Go worker sent an activity heartbeat without its details, because payload protection doesn't cover them",
			"worker_id", r.workerID)
	})
}

// storeWorkflowPayloads replaces the values that go to the namespace's
// storage with references, and refuses those that are too large. Some
// requests take every value inline.
func (r *Registration) storeWorkflowPayloads(ctx context.Context, claim *workflowClaim, commands []workflowCommand, inline bool) error {
	store := r.workflowPayloadStore(claim)
	type value struct {
		part     string
		envelope **avroEnvelope
	}
	var values []value
	store.optional = true
	for i := range commands {
		command := &commands[i]
		store.once = store.once || command.Type == localActivityCommand && i < len(commands)-1
		for _, value := range []value{{"the input", &command.Arguments}, {"the result", &command.Result}} {
			if *value.envelope == nil {
				continue
			}
			value.part += " of the command " + command.Type
			size := len((*value.envelope).Blob)
			_, err := r.payloadLimits.inline(ctx, value.part, size)
			if inline || !r.storesValuesOf(command.Type) {
				if err != nil {
					return err
				}
				continue
			}
			store.optional = store.optional && err == nil
			values = append(values, value)
		}
	}
	for _, value := range values {
		placed, err := store.place(ctx, value.part, **value.envelope)
		if err != nil {
			return err
		}
		*value.envelope = &placed
	}
	return nil
}

func (r *Registration) workflowPayloadStore(claim *workflowClaim) payloadStore {
	return payloadStore{r: r, attrs: (&claimedTask{workflow: claim}).attrs(), upload: func(ctx context.Context, capability transport.ExternalPayloadTransport, blob string) (json.RawMessage, error) {
		_, reference, err := r.http.UploadExternalPayload(ctx, capability, blob)
		return reference, err
	}}
}

// storesValuesOf reports whether the Server takes the arguments and the
// result of this command by reference.
func (r *Registration) storesValuesOf(command string) bool {
	switch command {
	case "complete_workflow", "complete_update", "record_side_effect", localActivityCommand, "schedule_activity":
		return true
	}
	return r.payloadCodec.Protector != nil
}

func workflowCommandBoundaries(kind string) (arguments, result payload.Boundary) {
	switch kind {
	case "schedule_activity":
		return payload.ActivityInput, ""
	case "start_child_workflow", "continue_as_new":
		return payload.WorkflowInput, ""
	case "record_side_effect":
		return "", payload.SideEffectResult
	case "complete_workflow":
		return "", payload.WorkflowResult
	case "complete_update":
		return "", payload.UpdateResult
	default:
		return "", ""
	}
}

func (r *Registration) sealPayload(boundary payload.Boundary, envelope *avroEnvelope) (*avroEnvelope, error) {
	if envelope == nil {
		return nil, nil
	}
	if envelope.Codec != "avro" || len(envelope.External) != 0 {
		return nil, &avro.Error{Code: avro.CodePayloadEnvelopeUnsupported, Message: "protected payload requires the Avro codec"}
	}
	blob, err := r.payloadCodec.Commit(payload.Context{Namespace: r.namespace, Boundary: boundary}, envelope.Blob)
	if err != nil {
		return nil, err
	}
	return &avroEnvelope{Codec: envelope.Codec, Blob: blob}, nil
}
