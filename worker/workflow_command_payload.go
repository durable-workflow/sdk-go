package worker

import (
	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/payload"
)

// prepareWorkflowCommands transforms new commands on the completion request's
// copy. The replay matcher keeps its original frames for comparing history.
func (r *Registration) prepareWorkflowCommands(commands []workflowCommand) error {
	if r.payloadCodec.Protector == nil {
		return nil
	}
	for i := range commands {
		command := &commands[i]
		arguments, result := workflowCommandBoundaries(command.Type)
		if (command.Arguments != nil && arguments == "") || (command.Result != nil && result == "") ||
			(command.Exception != nil && command.Exception.Details != nil) {
			return &avro.Error{Code: avro.CodePayloadEnvelopeUnsupported, Message: "workflow command has an unsupported payload boundary"}
		}
		var err error
		command.Arguments, err = r.commitPayload(arguments, command.Arguments)
		if err != nil {
			return err
		}
		command.Result, err = r.commitPayload(result, command.Result)
		if err != nil {
			return err
		}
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
	if envelope == nil {
		return nil, nil
	}
	if envelope.Codec != "avro" {
		return nil, &avro.Error{Code: avro.CodePayloadEnvelopeUnsupported, Message: "workflow command payload requires the Avro codec"}
	}
	blob, err := r.payloadCodec.Commit(payload.Context{Namespace: r.namespace, Boundary: boundary}, envelope.Blob)
	if err != nil {
		return nil, err
	}
	if limit := r.payloadLimits.payload(); len(blob) > limit {
		return nil, &workflowPayloadTooLarge{part: string(boundary), bytes: len(blob), limit: limit}
	}
	return &avroEnvelope{Codec: envelope.Codec, Blob: blob}, nil
}
