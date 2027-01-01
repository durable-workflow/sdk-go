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
}

// AwaitCondition waits until predicate is true. The worker checks predicate
// each time the workflow goes on, after the handlers of the signals and updates
// that have arrived, in their order of arrival. Return its error from the
// workflow, so the worker can suspend it.
//
// Predicate must be deterministic and read only workflow state. Inside a
// cancellation scope the wait joins the scope, and the scope's cancellation
// returns a *CancellationError. See WithCancellationScope.
func AwaitCondition(ctx Context, options ConditionOptions, predicate func() bool) error {
	_, err := workflowcontext.AwaitCondition(ctx.state(), options.condition(nil), predicate, workflowcontext.Caller())
	return err
}

// AwaitConditionFor waits like AwaitCondition, but not longer than limit. It
// returns false if predicate isn't true by then. The limit is rounded up to
// whole seconds. With 0 or less the wait ends at once.
func AwaitConditionFor(ctx Context, limit time.Duration, options ConditionOptions, predicate func() bool) (bool, error) {
	return workflowcontext.AwaitCondition(ctx.state(), options.condition(&limit), predicate, workflowcontext.Caller())
}

func (options ConditionOptions) condition(limit *time.Duration) workflowcontext.Condition {
	return workflowcontext.Condition{Key: options.Key, Revision: options.Revision, Limit: limit}
}
