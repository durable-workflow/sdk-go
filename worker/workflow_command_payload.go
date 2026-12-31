package worker

import (
	"context"
	"encoding/json"

	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/internal/framelimit"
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
		command.Arguments, err = r.commitPayload(arguments, command.Arguments)
		if err != nil {
			return err
		}
		command.Result, err = r.sealPayload(result, command.Result)
		if err != nil {
			return err
		}
		if !r.offloadsWorkflowResult(command.Type, command.Result) {
			if err := r.checkInlinePayload(result, command.Result); err != nil {
				return err
			}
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
		if value == nil {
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

func (r *Registration) offloadsWorkflowResult(kind string, result *avroEnvelope) bool {
	storage := r.payloadStorage.Storage
	if r.payloadCodec.Protector == nil && !r.storesUnprotectedResult(kind) {
		return false
	}
	if result == nil || !r.payloadStorage.AvailableFor(r.namespace) || storage.ThresholdBytes == nil || *storage.ThresholdBytes < 0 {
		return false
	}
	// A local activity has run already. If the storage is away for too long,
	// it runs again, so a result that fits doesn't depend on the storage.
	overThreshold := kind != localActivityCommand && int64(len(result.Blob)) > *storage.ThresholdBytes
	return overThreshold || len(result.Blob) > r.payloadLimits.payload()
}

// storesUnprotectedResult reports whether the Server stores an unprotected
// result of this command kind by reference.
func (r *Registration) storesUnprotectedResult(kind string) bool {
	return kind == "complete_workflow" || kind == "complete_update" || kind == "record_side_effect" || kind == localActivityCommand
}

func (r *Registration) uploadWorkflowResults(ctx context.Context, claim *workflowClaim, commands []workflowCommand) error {
	for i := range commands {
		result := commands[i].Result
		if !r.offloadsWorkflowResult(commands[i].Type, result) {
			continue
		}
		var reference json.RawMessage
		err := r.deliverReport(ctx, "upload workflow result", (&claimedTask{workflow: claim}).attrs(), func(ctx context.Context, _ bool) (err error) {
			_, reference, err = r.http.UploadExternalPayload(ctx, r.payloadStorage.Storage.Transport, result.Blob)
			return err
		})
		if err != nil {
			return err
		}
		commands[i].Result = &avroEnvelope{Codec: result.Codec, External: reference}
	}
	return nil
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

func (r *Registration) commitPayload(boundary payload.Boundary, envelope *avroEnvelope) (*avroEnvelope, error) {
	sealed, err := r.sealPayload(boundary, envelope)
	if err != nil {
		return nil, err
	}
	if err := r.checkInlinePayload(boundary, sealed); err != nil {
		return nil, err
	}
	return sealed, nil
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

func (r *Registration) checkInlinePayload(boundary payload.Boundary, envelope *avroEnvelope) error {
	if limit := r.payloadLimits.payload(); envelope != nil && len(envelope.Blob) > limit {
		return &workflowPayloadTooLarge{part: string(boundary), bytes: len(envelope.Blob), limit: limit}
	}
	return nil
}
