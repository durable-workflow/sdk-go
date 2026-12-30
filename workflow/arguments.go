package workflow

import (
	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/internal/workflowcontext"
)

// encodeInput encodes the input struct of a step. use names it in the error,
// which [workflowcontext.Refuse] turns into a failed workflow task.
func encodeInput(use string, input any) (string, error) {
	arguments, err := avro.ValueOf([]any{input})
	if err == nil {
		var blob string
		if blob, err = avro.EncodeBlob(arguments); err == nil {
			return blob, nil
		}
	}
	return "", &workflowcontext.UnencodableValue{Use: use, Cause: err}
}
