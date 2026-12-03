package workflow

import (
	"errors"
	"reflect"

	"go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/internal/workflowcontext"
)

// CallActivity schedules one remote activity and waits for its result. Input
// must be a struct. Return a suspension error promptly so the worker can join
// the coroutine at the task boundary.
// A terminal failure recorded by the Server returns a *durableworkflow.ActivityError.
func CallActivity[In, Out any](ctx Context, ref durableworkflow.ActivityRef[In, Out], input In) (Out, error) {
	defer workflowcontext.Pause(ctx)()
	var out Out
	if ref.Name() == "" || reflect.TypeFor[In]().Kind() != reflect.Struct {
		return out, errors.New("workflow activity requires a name and one input struct")
	}
	args, err := avro.ValueOf([]any{input})
	if err != nil {
		return out, err
	}
	blob, err := avro.EncodeBlob(args)
	if err != nil {
		return out, err
	}
	err = workflowcontext.CallActivity(ctx, ref.Name(), blob, &out, workflowcontext.Caller())
	return out, err
}
