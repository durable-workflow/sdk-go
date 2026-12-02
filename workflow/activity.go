package workflow

import (
	"errors"
	"reflect"

	"github.com/durable-workflow/sdk-go"
	"github.com/durable-workflow/sdk-go/avro"
	"github.com/durable-workflow/sdk-go/internal/workflowcontext"
)

// CallActivity schedules one remote activity and waits for its result. Input
// must be a struct. Return a suspension error promptly so the worker can join
// the coroutine at the task boundary.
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
	result, err := workflowcontext.CallActivity(ctx, ref.Name(), blob, workflowcontext.Caller())
	if err != nil {
		return out, err
	}
	err = result.Decode(&out)
	return out, err
}
