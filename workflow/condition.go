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
// or the condition timer fires. Before it first checks predicate, it runs the
// handlers of signals the Server delivered while the workflow waited on
// something else, such as an activity or timer, in arrival order. Return its error from the workflow to let the
// runtime suspend execution. The boolean is false if the timeout expires while
// the predicate remains false.
// Predicate must be deterministic and read only workflow state.
// Native history shows a false wake as ConditionWaitSatisfied followed by a
// physical reopen of the same logical occurrence.
// Inside a cancellation scope the wait and its timeout join the scope, which
// needs a Server that lists condition_wait as a scope member (Native 3.63.0
// and later). The scope's cancellation returns a *CancellationError. Update
// handlers don't settle a scoped wait. See WithCancellationScope.
func AwaitCondition(ctx Context, options ConditionOptions, predicate func() bool) (bool, error) {
	return workflowcontext.AwaitCondition(ctx.state(), workflowcontext.Condition(options), predicate, workflowcontext.Caller())
}
