package workflow

import (
	"errors"
	"reflect"

	"go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/internal/names"
	"go.durable-workflow.com/sdk/internal/workflowcontext"
)

// CallChildWorkflow starts a child on the parent's task queue and waits for its
// terminal result. Closing the parent leaves the child running. A recorded
// child failure returns a *durableworkflow.ChildWorkflowError.
// Replay uses the child identity and outcome in parent history. The child
// run's export contains its input arguments.
// Return a suspension error promptly so the worker can join the coroutine.
func CallChildWorkflow[In, Out any](ctx Context, ref durableworkflow.WorkflowRef[In, Out], input In) (Out, error) {
	defer workflowcontext.Pause(ctx)()
	var result Out
	name := names.TrimWire(ref.Name())
	if !names.Valid(name) || len(name) > 191 || reflect.TypeFor[In]().Kind() != reflect.Struct {
		return result, errors.New("child workflow requires a name of at most 191 bytes and one input struct")
	}
	arguments, err := avro.ValueOf([]any{input})
	if err != nil {
		return result, err
	}
	blob, err := avro.EncodeBlob(arguments)
	if err != nil {
		return result, err
	}
	err = workflowcontext.CallChildWorkflow(ctx, name, blob, &result, workflowcontext.Caller())
	return result, err
}
