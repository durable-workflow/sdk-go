package workflow

import (
	"reflect"

	"go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/internal/names"
	"go.durable-workflow.com/sdk/internal/workflowcontext"
)

// AwaitSignal waits for the next input of the given signal. Return any error
// promptly so the worker can join the coroutine at a task boundary.
// Declare the signal with worker.RegisterSignal: the Server refuses a signal
// that the worker doesn't declare. A new wait for one fails the workflow task
// with an error that names the signal, and the run goes on once a worker
// declares it.
// A signal that arrived earlier, while the workflow waited on an activity,
// timer or child, returns at once in arrival order without opening a wait,
// unless a condition came in between. Inside a cancellation scope the wait joins the scope. The scope's cancellation returns a *CancellationError. See
// WithCancellationScope.
func AwaitSignal[In any](ctx Context, ref durableworkflow.SignalRef[In]) (In, error) {
	defer workflowcontext.Pause(ctx.state())()
	var input In
	name := names.TrimWire(ref.Name())
	if !names.Valid(name) || reflect.TypeFor[In]().Kind() != reflect.Struct {
		return input, workflowcontext.Refuse(ctx.state(), workflowcontext.Wrong("await signal requires an input struct, and a name of 1–255 bytes of UTF-8 without NUL", ref.Name()))
	}
	if names.Reserved(name) {
		return input, workflowcontext.Refuse(ctx.state(), workflowcontext.Wrong("await signal requires a name that the workflow runtime doesn't reserve", name))
	}
	err := workflowcontext.AwaitSignal(ctx.state(), name, &input, workflowcontext.Caller())
	return input, err
}
