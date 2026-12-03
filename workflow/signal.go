package workflow

import (
	"errors"
	"reflect"

	"github.com/durable-workflow/sdk-go"
	"github.com/durable-workflow/sdk-go/internal/names"
	"github.com/durable-workflow/sdk-go/internal/workflowcontext"
)

// AwaitSignal waits for the next input of the given signal. Return any error
// promptly so the worker can join the coroutine at a task boundary.
// Declare the signal with worker.RegisterSignal before starting the worker so
// the Server can admit it. The sequential worker delivers input through this call.
func AwaitSignal[In any](ctx Context, ref durableworkflow.SignalRef[In]) (In, error) {
	defer workflowcontext.Pause(ctx)()
	var input In
	name := ref.Name()
	if !names.Valid(name) || reflect.TypeFor[In]().Kind() != reflect.Struct {
		return input, errors.New("await signal requires a valid wire name and an input struct")
	}
	err := workflowcontext.AwaitSignal(ctx, name, &input, workflowcontext.Caller())
	return input, err
}
