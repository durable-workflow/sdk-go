package workflow

import (
	"errors"
	"reflect"

	"go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/internal/names"
	"go.durable-workflow.com/sdk/internal/workflowcontext"
)

// ChildWorkflowOptions controls cancellation while the parent waits.
// A zero policy leaves the child running independently.
type ChildWorkflowOptions struct {
	CancellationPolicy ChildCancellationPolicy
}

// ChildCancellationPolicy controls cancellation while the parent waits.
type ChildCancellationPolicy string

const (
	// ChildCancellationAbandon leaves the child running independently.
	ChildCancellationAbandon ChildCancellationPolicy = "abandon"
	// ChildCancellationTryCancel asks the child to stop and resumes the parent.
	ChildCancellationTryCancel ChildCancellationPolicy = "try_cancel"
	// ChildCancellationWaitForCompletion resumes the parent after the child closes.
	ChildCancellationWaitForCompletion ChildCancellationPolicy = "wait_cancellation_completed"
)

// CallChildWorkflow starts a child on the parent's task queue and waits for its
// terminal result. Closing the parent leaves the child running. A recorded
// child failure returns a *durableworkflow.ChildWorkflowError.
// Replay uses the child identity and outcome in parent history. The child
// run's export contains its input arguments.
// Return a suspension error promptly so the worker can join the coroutine.
func CallChildWorkflow[In, Out any](ctx Context, ref durableworkflow.WorkflowRef[In, Out], input In) (Out, error) {
	return callChildWorkflow(ctx, ref, input, ChildWorkflowOptions{}, workflowcontext.Caller())
}

// CallChildWorkflowWithOptions starts a child with an explicit cancellation
// policy and waits for its terminal result.
func CallChildWorkflowWithOptions[In, Out any](ctx Context, ref durableworkflow.WorkflowRef[In, Out], input In, options ChildWorkflowOptions) (Out, error) {
	return callChildWorkflow(ctx, ref, input, options, workflowcontext.Caller())
}

func callChildWorkflow[In, Out any](ctx Context, ref durableworkflow.WorkflowRef[In, Out], input In, options ChildWorkflowOptions, source workflowcontext.Source) (Out, error) {
	defer workflowcontext.Pause(ctx.state())()
	var result Out
	switch options.CancellationPolicy {
	case "", ChildCancellationAbandon, ChildCancellationTryCancel, ChildCancellationWaitForCompletion:
	default:
		return result, errors.New("invalid child workflow cancellation policy")
	}
	name := names.TrimWire(ref.Name())
	if !names.Valid(name) || len(name) > 191 || reflect.TypeFor[In]().Kind() != reflect.Struct {
		return result, errors.New("child workflow requires a name of at most 191 bytes and one input struct")
	}
	arguments, err := avro.ValueOf([]any{input})
	if err != nil {
		return result, err
	}
	blob, err := avro.EncodeBlob(arguments)
	if err != nil {
		return result, err
	}
	err = workflowcontext.CallChildWorkflow(ctx.state(), name, blob, workflowcontext.ChildWorkflowOptions{
		CancellationPolicy: string(options.CancellationPolicy),
	}, &result, source)
	return result, err
}
