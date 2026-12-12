package workflow

import (
	"errors"
	"reflect"

	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/internal/workflowcontext"
)

// ContinueAsNew closes the current run and starts a fresh run of the same
// workflow type on the same queue with input. Return the error from the
// workflow callback so the worker can join it before recording the command.
func ContinueAsNew[In any](ctx Context, input In) error {
	defer workflowcontext.Pause(ctx.state())()
	if reflect.TypeFor[In]().Kind() != reflect.Struct {
		return errors.New("continue-as-new requires one input struct")
	}
	args, err := avro.ValueOf([]any{input})
	if err != nil {
		return err
	}
	blob, err := avro.EncodeBlob(args)
	if err != nil {
		return err
	}
	return workflowcontext.ContinueAsNew(ctx.state(), blob, workflowcontext.Caller())
}
