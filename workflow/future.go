package workflow

import (
	"errors"
	"sync"

	"go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/internal/workflowcontext"
)

// Future is one remote activity prepared in the current workflow execution.
// Keep the pointer returned by PrepareActivity within that workflow execution.
type Future[T any] struct {
	name      string
	arguments string
	options   workflowcontext.ActivityOptions

	mu        sync.Mutex
	resolving bool
	resolved  bool
	result    T
	err       error
}

// PrepareActivity snapshots the activity arguments and options. The first Get
// or All call schedules the activity at that point in workflow history.
func PrepareActivity[In, Out any](ref durableworkflow.ActivityRef[In, Out], input In, options ...ActivityOptions) (*Future[Out], error) {
	if len(options) > 1 {
		return nil, errors.New("workflow activity future accepts at most one activity options value")
	}
	var prepared workflowcontext.ActivityOptions
	if len(options) == 1 {
		var err error
		prepared, err = options[0].prepare()
		if err != nil {
			return nil, err
		}
	}
	name, arguments, err := activityArguments(ref, input)
	if err != nil {
		return nil, err
	}
	return &Future[Out]{name: name, arguments: arguments, options: prepared}, nil
}

// Get waits for the activity and reuses the result of any earlier successful
// or failed resolution of this future. Return suspension errors promptly so
// the worker can join the coroutine at the task boundary.
func (future *Future[T]) Get(ctx Context) (T, error) {
	value, claimed, err := future.claim()
	if !claimed {
		return value, err
	}
	defer future.release()
	value, err = future.call(ctx, workflowcontext.Caller())
	future.finish(value, err)
	return value, err
}

// All schedules the still-pending activities as one durable group and returns
// results in input order, including repeated references to the same future.
// A terminal activity failure ends the group and is retained on each future
// scheduled by that call. Retries leave the group pending. The same activity
// group restrictions as Parallel apply.
func All[T any](ctx Context, futures ...*Future[T]) ([]T, error) {
	positions := make(map[*Future[T]]int, len(futures))
	results := make([]T, len(futures))
	var pending []*Future[T]
	var callbacks []func(Context) (T, error)
	source := workflowcontext.Caller()
	defer func() {
		for _, future := range pending {
			future.release()
		}
	}()
	for i, future := range futures {
		if _, seen := positions[future]; seen {
			continue
		}
		positions[future] = i
		value, claimed, err := future.claim()
		if err != nil {
			return nil, err
		}
		if claimed {
			pending = append(pending, future)
			callbacks = append(callbacks, func(ctx Context) (T, error) { return future.call(ctx, source) })
		} else {
			results[i] = value
		}
	}
	if len(pending) != 0 {
		values, err := parallel(ctx, source, callbacks)
		for i, future := range pending {
			var value T
			if err == nil {
				value = values[i]
				results[positions[future]] = value
			}
			future.finish(value, err)
		}
		if err != nil {
			return nil, err
		}
	}
	for i, future := range futures {
		results[i] = results[positions[future]]
	}
	return results, nil
}

func (future *Future[T]) call(ctx Context, source workflowcontext.Source) (T, error) {
	defer workflowcontext.Pause(ctx)()
	var out T
	err := workflowcontext.CallActivity(ctx, future.name, future.arguments, future.options, &out, source)
	return out, err
}

func (future *Future[T]) claim() (T, bool, error) {
	var zero T
	if future == nil || future.name == "" {
		return zero, false, errors.New("workflow activity future is uninitialized")
	}
	future.mu.Lock()
	defer future.mu.Unlock()
	if future.resolved {
		return future.result, false, future.err
	}
	if future.resolving {
		return zero, false, errors.New("workflow activity future already has a waiter")
	}
	future.resolving = true
	return zero, true, nil
}

func (future *Future[T]) finish(value T, err error) {
	future.mu.Lock()
	defer future.mu.Unlock()
	future.result, future.err, future.resolved = value, err, true
}

func (future *Future[T]) release() {
	future.mu.Lock()
	defer future.mu.Unlock()
	future.resolving = false
}
