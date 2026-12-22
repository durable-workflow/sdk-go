package worker

import (
	"context"
	"encoding/json"
	"strconv"
	"strings"

	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/payload"
)

// prepareWorkflowCommands transforms new commands on the completion request's
// copy. The replay matcher keeps its original frames for comparing history.
func (r *Registration) prepareWorkflowCommands(commands []workflowCommand) error {
	if r.sessions == nil {
		for _, command := range commands {
			if command.WorkerSession != nil {
				// Native accepts session commands only from a worker that
				// declares worker sessions.
				return errWorkerSessionsNotNegotiated
			}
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

func (r *Registration) offloadsWorkflowResult(kind string, result *avroEnvelope) bool {
	storage := r.payloadStorage.Storage
	// Native 3.57.0 admits a reference to an unprotected result only on
	// complete_workflow. Native 3.58.0 (server#1805) also admits one on
	// complete_update and record_side_effect.
	if r.payloadCodec.Protector == nil && !r.storesUnprotectedResult(kind) {
		return false
	}
	return result != nil && r.offloadsResults() && r.payloadStorage.AvailableFor(r.namespace) &&
		storage.ThresholdBytes != nil && *storage.ThresholdBytes >= 0 &&
		(int64(len(result.Blob)) > *storage.ThresholdBytes || len(result.Blob) > r.payloadLimits.payload())
}

// storesUnprotectedResult reports whether the Server stores an unprotected
// result of this command kind by reference.
func (r *Registration) storesUnprotectedResult(kind string) bool {
	switch kind {
	case "complete_workflow":
		return true
	case "complete_update", "record_side_effect":
		return r.resultReferences
	default:
		return false
	}
}

// unprotectedResultReferences is the first Native release that stores an
// unprotected update or side-effect result by reference (server#1805).
var unprotectedResultReferences = [3]int{3, 58, 0}

// serverAtLeast reports whether a Server release version, as GET
// /api/cluster/info reports it, is at least the given release. A pre-release
// of that release, an unparsable version and an empty one are older.
func serverAtLeast(version string, release [3]int) bool {
	version, _, _ = strings.Cut(version, "+")
	core, prerelease, _ := strings.Cut(version, "-")
	parts := strings.Split(core, ".")
	if len(parts) != 3 {
		return false
	}
	for i, part := range parts {
		n, err := strconv.Atoi(part)
		if err != nil || n < 0 || strconv.Itoa(n) != part {
			return false
		}
		if n != release[i] {
			return n > release[i]
		}
	}
	return prerelease == ""
}

// offloadsResults reports whether results may be stored by reference.
func (r *Registration) offloadsResults() bool {
	return r.offloadResults || r.payloadCodec.Protector != nil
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
