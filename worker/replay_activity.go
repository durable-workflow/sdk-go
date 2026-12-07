package worker

import (
	"errors"

	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/internal/names"
	"go.durable-workflow.com/sdk/internal/workflowcontext"
	"go.durable-workflow.com/sdk/workflow"
)

// ReplayActivity matches an activity by name and its positional Avro
// arguments during offline replay. It returns the recorded result or
// failure. Call it from a workflow registered for [ReplayExport] or
// [ReplayDirectory]. Pass no arguments for an activity recorded with an
// empty argument list.
func ReplayActivity(ctx workflow.Context, name string, arguments ...avro.Value) (avro.Value, error) {
	defer workflowcontext.Pause(ctx)()
	name = names.TrimWire(name)
	if !names.Valid(name) {
		return avro.Null(), errors.New("activity replay requires a valid activity name")
	}
	blob, err := avro.EncodeBlob(avro.Array(arguments...))
	if err != nil {
		return avro.Null(), err
	}
	var result avro.Value
	err = workflowcontext.ReplayActivity(ctx, name, blob, &result, workflowcontext.Caller())
	return result, err
}
