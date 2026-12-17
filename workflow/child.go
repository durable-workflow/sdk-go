package workflow

import (
	"errors"
	"reflect"

	"go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/internal/names"
	"go.durable-workflow.com/sdk/internal/workflowcontext"
)

// ChildWorkflowOptions controls cancellation while the parent waits and what
// happens to the child when the parent closes. Zero policies leave the child
// running independently.
type ChildWorkflowOptions struct {
	CancellationPolicy ChildCancellationPolicy
	// ParentClosePolicy applies when the parent run closes, by completing,
	// failing, being cancelled, terminated or timing out, while the child is
	// still open. It is recorded with the child and checked on replay.
	ParentClosePolicy ParentClosePolicy
}

// ParentClosePolicy controls an open child when its parent run closes.
type ParentClosePolicy string

const (
	// ParentCloseAbandon leaves the child running. It is the default.
	ParentCloseAbandon ParentClosePolicy = "abandon"
	// ParentCloseRequestCancel cancels the child at once, without cooperative
	// cleanup, and records it as cancelled.
	ParentCloseRequestCancel ParentClosePolicy = "request_cancel"
	// ParentCloseRequestCancellation asks the child to cancel cooperatively,
	// under the parent's cancellation lineage and cleanup deadline. The
	// child's waits return a *CancellationError so it can clean up. It needs
	// a worker that negotiated cooperative cancellation.
	ParentCloseRequestCancellation ParentClosePolicy = "request_cancellation"
	// ParentCloseTerminate terminates the child at once.
	ParentCloseTerminate ParentClosePolicy = "terminate"
)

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
// terminal result. Closing the parent leaves the child running; use
// CallChildWorkflowWithOptions to choose a ParentClosePolicy. A recorded
// child failure returns a *durableworkflow.ChildWorkflowError.
// Replay uses the child identity and outcome in parent history. The child
// run's export contains its input arguments.
// Return a suspension error promptly so the worker can join the coroutine.
func CallChildWorkflow[In, Out any](ctx Context, ref durableworkflow.WorkflowRef[In, Out], input In) (Out, error) {
	return callChildWorkflow(ctx, ref, input, ChildWorkflowOptions{}, workflowcontext.Caller())
}

// CallChildWorkflowWithOptions starts a child with explicit cancellation and
// parent-close policies and waits for its terminal result.
func CallChildWorkflowWithOptions[In, Out any](ctx Context, ref durableworkflow.WorkflowRef[In, Out], input In, options ChildWorkflowOptions) (Out, error) {
	return callChildWorkflow(ctx, ref, input, options, workflowcontext.Caller())
}

func callChildWorkflow[In, Out any](ctx Context, ref durableworkflow.WorkflowRef[In, Out], input In, options ChildWorkflowOptions, source workflowcontext.Source) (Out, error) {
	defer workflowcontext.Pause(ctx.state())()
	var result Out
	name, blob, prepared, err := childCall(ref, input, options)
	if err != nil {
		return result, err
	}
	err = workflowcontext.CallChildWorkflow(ctx.state(), name, blob, prepared, &result, source)
	return result, err
}

// childCall validates a child call and encodes its input.
func childCall[In, Out any](ref durableworkflow.WorkflowRef[In, Out], input In, options ChildWorkflowOptions) (string, string, workflowcontext.ChildWorkflowOptions, error) {
	var prepared workflowcontext.ChildWorkflowOptions
	switch options.CancellationPolicy {
	case "", ChildCancellationAbandon, ChildCancellationTryCancel, ChildCancellationWaitForCompletion:
	default:
		return "", "", prepared, errors.New("invalid child workflow cancellation policy")
	}
	switch options.ParentClosePolicy {
	case "", ParentCloseAbandon, ParentCloseRequestCancel, ParentCloseRequestCancellation, ParentCloseTerminate:
	default:
		return "", "", prepared, errors.New("invalid child workflow parent-close policy")
	}
	name := names.TrimWire(ref.Name())
	if !names.Valid(name) || len(name) > 191 || reflect.TypeFor[In]().Kind() != reflect.Struct {
		return "", "", prepared, errors.New("child workflow requires a name of at most 191 bytes and one input struct")
	}
	arguments, err := avro.ValueOf([]any{input})
	if err != nil {
		return "", "", prepared, err
	}
	blob, err := avro.EncodeBlob(arguments)
	if err != nil {
		return "", "", prepared, err
	}
	prepared.CancellationPolicy, prepared.ParentClosePolicy = string(options.CancellationPolicy), string(options.ParentClosePolicy)
	return name, blob, prepared, nil
}
