package workflow

import (
	"time"

	"go.durable-workflow.com/sdk/internal/workflowcontext"
)

// ConditionOptions names a durable condition and its predicate revision.
type ConditionOptions struct {
	// Key is a stable label of at most 191 characters.
	Key string
	// Revision uses the same spelling as an authored workflow revision.
	// Change it when the predicate's replay behavior changes.
	Revision string
	// Timeout limits the wait. It is rounded up to whole seconds. With a
	// negative one the wait ends at once if the predicate isn't true. Zero
	// means no limit.
	Timeout time.Duration
}

// AwaitCondition waits until predicate is true. It returns false if the timeout
// expires first. The worker checks predicate each time the workflow goes on,
// after the handlers of the signals and updates that have arrived, in their
// order of arrival. Return its error from the workflow, so the worker can
// suspend it.
//
// Predicate must be deterministic and read only workflow state. Inside a
// cancellation scope the wait and its timeout join the scope, and the scope's
// cancellation returns a *CancellationError. See WithCancellationScope.
func AwaitCondition(ctx Context, options ConditionOptions, predicate func() bool) (bool, error) {
	return workflowcontext.AwaitCondition(ctx.state(), workflowcontext.Condition(options), predicate, workflowcontext.Caller())
}
