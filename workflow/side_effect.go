package workflow

import (
	"errors"

	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/internal/workflowcontext"
)

// SideEffect records the result of a nondeterministic observation, such as
// generating a random value. Replay uses the recorded value without calling
// callback. An uncommitted workflow task can run the callback again. Keep it
// free of external writes and durable workflow operations.
// The recorded value does not advance the workflow clock.
func SideEffect[T any](ctx Context, callback func() (T, error)) (T, error) {
	var result T
	if callback == nil {
		return result, errors.New("side effect requires a callback")
	}
	compute := func() (avro.Value, error) {
		value, err := callback()
		if err != nil {
			return avro.Value{}, err
		}
		defer workflowcontext.Pause(ctx)()
		return avro.ValueOf(value)
	}
	err := workflowcontext.SideEffect(ctx, compute, &result, workflowcontext.Caller())
	return result, err
}
