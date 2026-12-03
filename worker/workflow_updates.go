package worker

import (
	"encoding/base64"
	"errors"

	"github.com/durable-workflow/sdk-go/avro"
	"github.com/durable-workflow/sdk-go/internal/workflowcontext"
)

type updateCommand struct {
	UpdateID       string `json:"update_id,omitempty"`
	Message        string `json:"message,omitempty"`
	ExceptionClass string `json:"exception_class,omitempty"`
}

func oversizedUpdateResult(id string) *workflowCommand {
	return &workflowCommand{
		Type: "fail_update",
		updateCommand: updateCommand{
			UpdateID: id, Message: "Go update result exceeds the Server limit", ExceptionClass: "GoUpdateResultTooLarge",
		},
	}
}

func (r *workflowReplay) applyWorkflowUpdate(update acceptedWorkflowUpdate, limit int) (command *workflowCommand) {
	failure := &workflowCommand{
		Type: "fail_update",
		updateCommand: updateCommand{
			UpdateID: update.ID, Message: "Go update handler failed", ExceptionClass: "GoUpdateHandlerFailure",
		},
	}
	defer func() {
		if recover() != nil {
			failure.Message = "Go update handler panicked"
			command = failure
		}
	}()
	handler, found := r.updateHandlers[update.Name]
	if !found {
		failure.ExceptionClass, failure.Message = "GoUnknownUpdate", "Go update handler is not registered"
		return failure
	}
	input, err := decodeSingleArgument("avro", update.Arguments)
	if err != nil {
		failure.ExceptionClass, failure.Message = "GoUpdateDecodeFailure", "Go update arguments could not be decoded"
		return failure
	}
	output, err := handler.execute(workflowcontext.HandlerContext(r.updateContext), input, r.watch.run)
	if err != nil {
		var inputError *handlerInputError
		var outputError *handlerOutputError
		switch {
		case errors.As(err, &inputError):
			failure.ExceptionClass, failure.Message = "GoUpdateDecodeFailure", "Go update arguments could not be decoded"
		case errors.As(err, &outputError):
			failure.ExceptionClass, failure.Message = "GoUpdateEncodeFailure", "Go update result could not be encoded"
		}
		return failure
	}
	if limit > 0 && base64.StdEncoding.EncodedLen(len(output)) > limit {
		return oversizedUpdateResult(update.ID)
	}
	return &workflowCommand{
		Type: "complete_update", updateCommand: updateCommand{UpdateID: update.ID},
		Result: &avroEnvelope{Codec: "avro", Blob: base64.StdEncoding.EncodeToString(output)},
	}
}

func (r *workflowReplay) applyRecordedUpdates() error {
	if r.cursor >= len(r.steps) {
		return nil
	}
	for _, recorded := range r.steps[r.cursor].updates {
		// The original completion already passed admission. A later worker's
		// response budget cannot change successful recorded outcomes.
		outcome := r.applyWorkflowUpdate(recorded.accepted, 0)
		handler := r.updateHandlers[recorded.accepted.Name]
		source := workflowcontext.Source{File: handler.site.File, Line: handler.site.Line}
		if outcome.Result == nil || !sameUpdateResult(recorded.result, outcome.Result) {
			r.fault = shapeMismatch(r.cursor+1, "update outcome", "recorded update outcome",
				"recorded_command_detail_mismatch", "workflow update did not reproduce its recorded result", source)
			return r.fault
		}
	}
	return nil
}

func sameUpdateResult(want, got *avroEnvelope) bool {
	if want == nil || got == nil || want.Codec != "avro" || got.Codec != "avro" {
		return false
	}
	if want.Blob == got.Blob {
		return true
	}
	expected, expectedErr := avro.DecodeBlob(want.Blob)
	actual, actualErr := avro.DecodeBlob(got.Blob)
	return expectedErr == nil && actualErr == nil && expected.Equal(actual)
}
