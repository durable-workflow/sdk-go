package workflow

import (
	"errors"

	"go.durable-workflow.com/sdk/internal/workflowcontext"
)

// ErrSelectionLost is returned by Get on a future that lost a Select.
//
// Experimental: a later v1 release may let Get wait for the outcome of an
// operation that lost a selection and was not cancelled.
var ErrSelectionLost = errors.New("workflow future lost its selection")

// Selection is the recorded winner of a Select call.
type Selection struct {
	index  int
	cancel func(workflowcontext.Source) error
}

// Index is the position of the winning future in the Select call.
func (selection Selection) Index() int {
	return selection.index
}

// CancelLosers asks the Server to cancel the losing operations that are
// still open. Repeating the call has no effect. A loser that already
// settled keeps its outcome.
func (selection Selection) CancelLosers() error {
	if selection.cancel == nil {
		return errors.New("workflow selection did not reach a recorded winner")
	}
	return selection.cancel(workflowcontext.Caller())
}

// Select starts the futures together and waits for the Server to record
// the first one to finish. Read the winner's result or failure with its
// Get method. Get on a losing future returns ErrSelectionLost. An activity
// retry keeps the selection open. Return a suspension error promptly so the
// worker can join the workflow coroutine at the task boundary.
//
// When the run receives cooperative cancellation while the selection waits,
// the Server cancels both members and Select returns the
// *CancellationError. A selection that resolved before the request returns
// its winner, and the cancellation reaches the next wait.
//
// An update that arrives while the selection waits runs at the selection,
// before Select returns.
//
// This release selects between one activity future followed by one timer
// future and needs Native 3.49.0 or later. Other combinations return an
// error before any operation starts. Later releases accept more members without changing
// this signature.
func Select(ctx Context, futures ...Awaitable) (Selection, error) {
	defer workflowcontext.Pause(ctx.state())()
	if len(futures) != 2 || futures[0] == nil || futures[1] == nil ||
		futures[0].prepared().kind != activityOperation || futures[1].prepared().kind != timerOperation {
		return Selection{}, errors.New("workflow selection supports one activity future followed by one timer future")
	}
	activity, timer := futures[0], futures[1]
	if err := activity.claimSelection(); err != nil {
		return Selection{}, err
	}
	if err := timer.claimSelection(); err != nil {
		activity.release()
		return Selection{}, err
	}
	prepared := activity.prepared()
	outcome, err := workflowcontext.Select(ctx.state(), prepared.name, prepared.arguments, prepared.options,
		timer.prepared().delay, activity.destination(), workflowcontext.Caller())
	if err != nil {
		activity.release()
		timer.release()
		return Selection{}, err
	}
	activity.settle(outcome.ActivityWon, outcome.Failure)
	timer.settle(!outcome.ActivityWon, nil)
	selection := Selection{cancel: outcome.Cancel}
	if !outcome.ActivityWon {
		selection.index = 1
	}
	return selection, nil
}
