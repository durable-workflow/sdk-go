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
// settled keeps its outcome. The Server cancels only activity and timer
// losers: on a selection with a child or signal member, CancelLosers
// returns an error.
func (selection Selection) CancelLosers() error {
	if selection.cancel == nil {
		return errors.New("workflow selection did not reach a recorded winner")
	}
	return selection.cancel(workflowcontext.Caller())
}

// Select starts the futures together and waits for the Server to record
// the first one to finish. Read the winner's result or failure with its
// Get method. Get on a losing future returns ErrSelectionLost. An activity
// retry keeps the selection open, and replay consumes the same recorded
// winner. Return a suspension error promptly so the worker can join the
// workflow coroutine at the task boundary.
//
// Select takes two futures, in either order, from these pairs:
//
//   - an activity and a timer (Native 3.49.0 or later);
//   - a child workflow and a signal;
//   - two signals with different names.
//
// Other combinations return an error before any operation starts. Later
// releases accept more members without changing this signature.
//
// A losing child keeps running under its parent-close policy. A losing
// signal wait stays open: the next AwaitSignal of that name receives the
// next input of that signal.
//
// When the run receives cooperative cancellation while an activity/timer
// selection waits, the Server cancels both members and Select returns the
// *CancellationError. A selection that resolved before the request returns
// its winner, and the cancellation reaches the next wait. Selections with
// a child or signal member require a workflow without cancellation delivery.
//
// An update that arrives while the selection waits runs at the selection,
// before Select returns.
func Select(ctx Context, futures ...Awaitable) (Selection, error) {
	defer workflowcontext.Pause(ctx.state())()
	if len(futures) != 2 || futures[0] == nil || futures[1] == nil || !selectablePair(futures[0].prepared(), futures[1].prepared()) {
		return Selection{}, errors.New("workflow selection takes an activity and a timer, a child workflow and a signal, or two signals with different names")
	}
	for i, future := range futures {
		if err := future.claimSelection(); err != nil {
			for _, claimed := range futures[:i] {
				claimed.release()
			}
			return Selection{}, err
		}
	}
	members := make([]workflowcontext.SelectMember, len(futures))
	for i, future := range futures {
		operation := future.prepared()
		members[i] = workflowcontext.SelectMember{
			Kind: operation.kind.String(), Name: operation.name, Arguments: operation.arguments,
			Activity: operation.options, Child: operation.child, Delay: operation.delay, Destination: future.destination(),
		}
	}
	outcome, err := workflowcontext.Select(ctx.state(), members, workflowcontext.Caller())
	if err != nil {
		for _, future := range futures {
			future.release()
		}
		return Selection{}, err
	}
	for i, future := range futures {
		var failure error
		if i == outcome.Winner {
			failure = outcome.Failure
		}
		future.settle(i == outcome.Winner, failure)
	}
	return Selection{index: outcome.Winner, cancel: outcome.Cancel}, nil
}

func selectablePair(first, second preparedOperation) bool {
	switch [2]operationKind{first.kind, second.kind} {
	case [2]operationKind{activityOperation, timerOperation}, [2]operationKind{timerOperation, activityOperation},
		[2]operationKind{childOperation, signalOperation}, [2]operationKind{signalOperation, childOperation}:
		return true
	case [2]operationKind{signalOperation, signalOperation}:
		return first.name != second.name
	}
	return false
}
