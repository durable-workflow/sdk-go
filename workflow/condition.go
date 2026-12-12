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
	// Timeout is a positive whole-second duration, or zero for an untimed wait.
	Timeout time.Duration
}

// AwaitCondition re-evaluates predicate when a declared signal handler returns
// or the condition timer fires. Return its error from the workflow to let the
// runtime suspend execution. The boolean is false if the timeout expires while
// the predicate remains false.
// Predicate must be deterministic and read only workflow state.
// Native history shows a false wake as ConditionWaitSatisfied followed by a
// physical reopen of the same logical occurrence.
func AwaitCondition(ctx Context, options ConditionOptions, predicate func() bool) (bool, error) {
	return workflowcontext.AwaitCondition(ctx.state(), workflowcontext.Condition(options), predicate, workflowcontext.Caller())
}
