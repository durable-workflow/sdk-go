package workflow

import (
	"errors"
	"reflect"
	"unicode/utf8"

	"github.com/durable-workflow/sdk-go"
	"github.com/durable-workflow/sdk-go/internal/workflowcontext"
)

// AwaitSignal waits for the next input of the given signal. Return any error
// promptly so the worker can join the coroutine at a task boundary.
func AwaitSignal[In any](ctx Context, ref durableworkflow.SignalRef[In]) (In, error) {
	defer workflowcontext.Pause(ctx)()
	var input In
	name := ref.Name()
	if name == "" || len(name) > 255 || !utf8.ValidString(name) || reflect.TypeFor[In]().Kind() != reflect.Struct {
		return input, errors.New("await signal requires a valid wire name and an input struct")
	}
	value, err := workflowcontext.AwaitSignal(ctx, name, workflowcontext.Caller())
	if err == nil {
		err = value.Decode(&input)
	}
	return input, err
}
