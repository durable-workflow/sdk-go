package worker

import (
	"errors"

	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/internal/names"
	"go.durable-workflow.com/sdk/internal/workflowcontext"
	"go.durable-workflow.com/sdk/workflow"
)

// ReplayChildWorkflow supplies positional arguments for a child call with
// the default cancellation policy during offline replay. Like
// [workflow.CallChildWorkflow], it reads the child identity and outcome
// from parent history. The child run's export retains its input arguments.
func ReplayChildWorkflow(ctx workflow.Context, name string, arguments ...avro.Value) (avro.Value, error) {
	defer workflowcontext.Pause(ctx)()
	name = names.TrimWire(name)
	if !names.Valid(name) || len(name) > 191 {
		return avro.Null(), errors.New("child replay requires a valid workflow name of at most 191 bytes")
	}
	blob, err := avro.EncodeBlob(avro.Array(arguments...))
	if err != nil {
		return avro.Null(), err
	}
	var result avro.Value
	err = workflowcontext.ReplayChildWorkflow(ctx, name, blob, &result, workflowcontext.Caller())
	return result, err
}
