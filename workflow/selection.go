package workflow

import (
	"errors"
	"time"

	"go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/internal/workflowcontext"
)

// ErrSelectionTimerWon means the timer won the selection and Get has no
// activity result to return.
var ErrSelectionTimerWon = errors.New("workflow selection timer won")

// Selection is the recorded winner of an activity and a timer.
type Selection[T any] struct {
	outcome workflowcontext.Selection
	result  T
}

// ActivityWon reports whether the activity finished first, including failure
// or timeout.
func (selection Selection[T]) ActivityWon() bool {
	return selection.outcome.ActivityWon
}

// Get returns the activity result or its recorded error when it won.
// It returns ErrSelectionTimerWon when the timer won.
func (selection Selection[T]) Get() (T, error) {
	if !selection.ActivityWon() {
		return selection.result, ErrSelectionTimerWon
	}
	return selection.result, selection.outcome.Failure
}

// CancelLoser asks the Server to cancel the original open losing operation.
// Repeating the call has no effect. A loser that settled keeps its outcome.
func (selection Selection[T]) CancelLoser() error {
	if selection.outcome.Cancel == nil {
		return errors.New("workflow selection did not reach a recorded winner")
	}
	return selection.outcome.Cancel(workflowcontext.Caller())
}

// Select starts a remote activity and a durable timer together and waits for
// the Server to record a winner. An activity retry keeps the selection open.
// The caller can inspect the result and explicitly cancel the loser.
// Return a suspension error promptly so the worker can join the workflow
// coroutine at the task boundary.
func Select[In, Out any](ctx Context, ref durableworkflow.ActivityRef[In, Out], input In, delay time.Duration, options ...ActivityOptions) (Selection[Out], error) {
	defer workflowcontext.Pause(ctx)()
	var result Selection[Out]
	var prepared workflowcontext.ActivityOptions
	if len(options) > 1 {
		return result, errors.New("workflow selection accepts at most one activity options value")
	}
	if len(options) == 1 {
		var err error
		prepared, err = options[0].prepare()
		if err != nil {
			return result, err
		}
	}
	name, arguments, err := activityArguments(ref, input)
	if err != nil {
		return result, err
	}
	result.outcome, err = workflowcontext.Select(ctx, name, arguments, prepared, delay, &result.result, workflowcontext.Caller())
	return result, err
}
