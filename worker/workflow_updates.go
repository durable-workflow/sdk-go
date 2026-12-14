package worker

import (
	"encoding/base64"
	"errors"
	"fmt"
	"strings"

	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/internal/workflowcontext"
	"go.durable-workflow.com/sdk/payload"
	"go.durable-workflow.com/sdk/worker/internal/failure"
	"go.durable-workflow.com/sdk/workflow"
)

const updateHandlerUnavailableReason = "update_handler_unavailable"

type updateHandlerUnavailable struct {
	name     string
	sequence int
}

func (err *updateHandlerUnavailable) Error() string {
	return fmt.Sprintf("workflow update handler %q is unavailable at history sequence %d", err.name, err.sequence)
}

type updateCommand struct {
	UpdateID       string `json:"update_id,omitempty"`
	Message        string `json:"message,omitempty"`
	ExceptionClass string `json:"exception_class,omitempty"`
	ExceptionType  string `json:"exception_type,omitempty"`
	NonRetryable   *bool  `json:"non_retryable,omitempty"`
}

func oversizedUpdateResult(id string) *workflowCommand {
	return &workflowCommand{
		Type: "fail_update",
		updateCommand: updateCommand{
			UpdateID: id, Message: "Go update result exceeds the Server limit", ExceptionClass: "GoUpdateResultTooLarge",
		},
	}
}

func (r *workflowReplay) applyWorkflowUpdate(update acceptedWorkflowUpdate, limit int, live bool) (command *workflowCommand, decodeFault *workflowHistoryDecodeError) {
	failed := &workflowCommand{
		Type: "fail_update",
		updateCommand: updateCommand{
			UpdateID: update.ID, Message: "Go update handler failed", ExceptionClass: "GoUpdateHandlerFailure",
		},
	}
	defer func() {
		if recover() != nil {
			failed.Message = "Go update handler panicked"
			command = failed
		}
	}()
	handler, found := r.updateHandlers[update.Name]
	if !found {
		failed.ExceptionClass, failed.Message = "GoUnknownUpdate", "Go update handler is not registered"
		return failed, nil
	}
	input, err := r.reader.handlerArgument(r.taskContext, payload.UpdateInput, "avro", update.Arguments, r.embeddedHistory && !live && handler.unitInput)
	if err != nil {
		return failedUpdateArguments(failed, update, err)
	}
	ctx, stop := r.handlerContext(workflowcontext.ReadOnlyContext(r.operationContext), live)
	defer stop()
	var requests []workflowCommand
	ctx = workflowcontext.WithScopeRuntime(ctx, r.handlerScopeRuntime(live, &requests))
	output, err := handler.execute(workflow.Context(ctx), input, r.watch.run)
	if r.fault != nil {
		return failed, nil
	}
	if err != nil {
		var inputError *handlerInputError
		var outputError *handlerOutputError
		switch {
		case errors.As(err, &inputError):
			return failedUpdateArguments(failed, update, err)
		case errors.As(err, &outputError):
			failed.ExceptionClass, failed.Message = "GoUpdateEncodeFailure", "Go update result could not be encoded"
		default:
			classified, nonRetryable := failure.ClassifyApplication(err)
			if classified != nil {
				class := strings.TrimSpace(boundedHandlerText(classified.Type, 255))
				message := strings.TrimSpace(boundedHandlerText(classified.Message, 4096))
				if class != "" && message != "" {
					failed.ExceptionClass, failed.Message = class, message
					failed.NonRetryable = &nonRetryable
				}
			}
		}
		return failed, nil
	}
	if limit > 0 && base64.StdEncoding.EncodedLen(len(output)) > limit {
		return oversizedUpdateResult(update.ID), nil
	}
	// Scope cancellations the handler requested ride in its completion.
	r.updateRequests = requests
	return &workflowCommand{
		Type: "complete_update", updateCommand: updateCommand{UpdateID: update.ID},
		Result: &avroEnvelope{Codec: "avro", Blob: base64.StdEncoding.EncodeToString(output)},
	}, nil
}

func failedUpdateArguments(command *workflowCommand, update acceptedWorkflowUpdate, cause error) (*workflowCommand, *workflowHistoryDecodeError) {
	command.ExceptionClass = "GoUpdateDecodeFailure"
	command.ExceptionType = "update_argument_decode_failed"
	command.Message = "Go update arguments could not be decoded"
	nonRetryable := true
	command.NonRetryable = &nonRetryable
	return command, &workflowHistoryDecodeError{
		event: "UpdateAccepted", sequence: update.sequence, reason: "payload_type_mismatch", cause: cause,
	}
}

func (r *workflowReplay) applyRecordedUpdates() error {
	if r.cursor >= len(r.steps) {
		return nil
	}
	for _, recorded := range r.steps[r.cursor].updates {
		handler, registered := r.updateHandlers[recorded.accepted.Name]
		if !registered {
			r.fault = &updateHandlerUnavailable{name: recorded.accepted.Name, sequence: recorded.accepted.sequence}
			return r.fault
		}
		source := workflowcontext.Source{File: handler.site.File, Line: handler.site.Line}
		// The original completion already passed admission. A later worker's
		// response budget cannot change successful recorded outcomes.
		outcome, decodeFault := r.applyWorkflowUpdate(recorded.accepted, 0, false)
		if r.fault != nil {
			return r.fault
		}
		if decodeFault != nil {
			r.fault = decodeFault
			return r.fault
		}
		if outcome.Result == nil {
			r.fault = shapeMismatch(r.cursor+1, "failed update", "successful update", "recorded_command_detail_mismatch",
				"workflow update no longer reproduces its recorded success", source)
			return r.fault
		}
		actual, err := avro.DecodeBlob(outcome.Result.Blob)
		if err != nil {
			r.fault = &workflowHistoryDecodeError{
				event: "UpdateCompleted", sequence: recorded.finishedAt, reason: "payload_type_mismatch", cause: err,
			}
			return r.fault
		}
		if !recorded.value.Equal(actual) {
			r.fault = shapeMismatch(r.cursor+1, "update outcome", "recorded update outcome",
				"recorded_command_detail_mismatch", "workflow update did not reproduce its recorded result", source)
			return r.fault
		}
	}
	return nil
}
