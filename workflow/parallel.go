package workflow

import (
	"errors"

	"go.durable-workflow.com/sdk/internal/workflowcontext"
)

// Parallel executes branches in authored order up to their durable waits. When
// all waits have completed, it resumes the branches in authored order and
// returns their results in that order. Return its error promptly so the worker
// can unwind the workflow at a task boundary.
//
// Each branch may call one activity, sleep once, await one condition, or return
// immediately. All waits in a group must be of the same kind. Activity retries
// stay inside the barrier. A terminal activity failure returns the first
// recorded activity error without continuing the parked branches.
// Parallel groups require a workflow without update handlers or cancellation
// delivery. Use the branch context supplied to each callback.
func Parallel[T any](ctx Context, branches ...func(Context) (T, error)) ([]T, error) {
	return parallel(ctx, workflowcontext.Caller(), branches)
}

func parallel[T any](ctx Context, source workflowcontext.Source, branches []func(Context) (T, error)) ([]T, error) {
	results := make([]T, len(branches))
	callbacks := make([]func(workflowcontext.Context) error, len(branches))
	for index, branch := range branches {
		if branch == nil {
			return nil, errors.New("parallel workflow branch must be a function")
		}
		callbacks[index] = func(branchContext workflowcontext.Context) error {
			var err error
			results[index], err = branch(Context(branchContext))
			return err
		}
	}
	if err := workflowcontext.Parallel(ctx.state(), callbacks, source); err != nil {
		return nil, err
	}
	return results, nil
}
