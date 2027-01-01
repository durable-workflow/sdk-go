package workflow

import (
	"errors"
	"reflect"
	"regexp"
	"strconv"
	"time"

	"go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/internal/names"
	"go.durable-workflow.com/sdk/internal/workflowcontext"
)

// ChildWorkflowOptions controls cancellation while the parent waits, what
// happens to the child when the parent closes, and the child's ID, task
// queue, retries and timeouts. With zero options, the child is cancelled with
// the call that waits for it, goes on if the parent closes, and runs on the
// parent's task queue with a Server-assigned ID.
type ChildWorkflowOptions struct {
	// CancellationPolicy says what happens to the child if the parent, the
	// cancellation scope or the group that waits for it is cancelled. Empty
	// is ChildCancellationTryCancel. To let the child go on, set
	// ChildCancellationAbandon.
	CancellationPolicy ChildCancellationPolicy
	// ParentClosePolicy applies when the parent run closes, by completing,
	// failing, being cancelled, terminated or timing out, while the child is
	// still open. It is recorded with the child and checked on replay.
	ParentClosePolicy ParentClosePolicy
	// WorkflowID names the child instead of a Server-assigned ID: 1 to 128
	// ASCII letters, digits or ._:-, and not "." or "..". The Server
	// records it as the child's requested ID, and replay checks it. An ID that another workflow in the
	// namespace holds is refused with child_workflow_id_unavailable.
	WorkflowID string
	// TaskQueue runs the child on another task queue, 1 to 191 bytes. An
	// empty queue runs it on the parent's.
	TaskQueue string
	// RetryPolicy starts a new run of the child after a failed run, up to
	// MaxAttempts runs in all. Nil runs the child once.
	RetryPolicy *ChildWorkflowRetryPolicy
	// ExecutionTimeout and RunTimeout bound the child's execution across
	// runs and each run. They are whole seconds from one second, and
	// RunTimeout can't exceed ExecutionTimeout. Zero leaves a timeout unset.
	ExecutionTimeout time.Duration
	RunTimeout       time.Duration
	// TimeoutCleanup reserves cleanup time before the child's hard timeout,
	// as client.StartOptions.TimeoutCleanup does for a start. It needs
	// ExecutionTimeout or RunTimeout, must be whole seconds from one second
	// to 86400 seconds and shorter than each timeout that is set. The Server
	// refuses it unless a live worker that runs workflows polls the child's
	// task queue.
	TimeoutCleanup time.Duration
}

// ChildWorkflowRetryPolicy controls new runs of a child after a failed run.
// Zero MaxAttempts uses one run. Backoff entries are nonnegative whole
// seconds between runs, and the Server reuses the last entry. A failure
// whose type is listed in NonRetryableErrorTypes isn't retried.
type ChildWorkflowRetryPolicy struct {
	MaxAttempts            int
	Backoff                []time.Duration
	NonRetryableErrorTypes []string
}

// childWorkflowIDPattern is the Server's pattern for a requested child ID.
var childWorkflowIDPattern = regexp.MustCompile(`^[A-Za-z0-9._:-]{1,128}$`)

// maxChildTimeoutCleanup is the Server's largest cleanup allowance, in
// seconds.
const maxChildTimeoutCleanup = 86_400

// prepare checks the child's identity, queue, retry and timeout options.
func (options ChildWorkflowOptions) prepare(prepared *workflowcontext.ChildWorkflowOptions) error {
	if id := options.WorkflowID; id != "" {
		if !childWorkflowIDPattern.MatchString(id) || id == "." || id == ".." {
			return workflowcontext.Wrong("child workflow ID must use 1 to 128 ASCII letters, digits, or ._:-", id)
		}
		prepared.WorkflowID = id
	}
	if queue := options.TaskQueue; queue != "" {
		trimmed := names.TrimWire(queue)
		if trimmed != queue || !names.Valid(queue) || len(queue) > 191 {
			return workflowcontext.Wrong("child workflow task queue must be 1 to 191 bytes of UTF-8 without surrounding spaces and without NUL", queue)
		}
		prepared.TaskQueue = queue
	}
	if options.RetryPolicy != nil {
		policy, err := ActivityRetryPolicy(*options.RetryPolicy).prepare()
		if err != nil {
			return err
		}
		policy.MaxAttempts = max(1, policy.MaxAttempts)
		prepared.RetryPolicy = &policy
	}
	for _, timeout := range []struct {
		duration time.Duration
		seconds  *int64
	}{{options.ExecutionTimeout, &prepared.ExecutionTimeoutSeconds}, {options.RunTimeout, &prepared.RunTimeoutSeconds}} {
		if timeout.duration == 0 {
			continue
		}
		if timeout.duration < time.Second || timeout.duration%time.Second != 0 {
			return workflowcontext.Wrong("child workflow timeouts must be whole seconds from one second", timeout.duration)
		}
		*timeout.seconds = int64(timeout.duration / time.Second)
	}
	if execution, run := prepared.ExecutionTimeoutSeconds, prepared.RunTimeoutSeconds; execution != 0 && run > execution {
		return errors.New("child workflow run timeout can't exceed its execution timeout")
	}
	if cleanup := options.TimeoutCleanup; cleanup != 0 {
		if cleanup < time.Second || cleanup%time.Second != 0 || cleanup/time.Second > maxChildTimeoutCleanup {
			return workflowcontext.Wrong("child workflow timeout cleanup must be whole seconds from 1 to 86400", cleanup)
		}
		prepared.TimeoutCleanupSeconds = int64(cleanup / time.Second)
		if prepared.ExecutionTimeoutSeconds == 0 && prepared.RunTimeoutSeconds == 0 {
			return errors.New("child workflow timeout cleanup needs an execution or run timeout")
		}
		for _, timeout := range []int64{prepared.ExecutionTimeoutSeconds, prepared.RunTimeoutSeconds} {
			if timeout != 0 && prepared.TimeoutCleanupSeconds >= timeout {
				return errors.New("child workflow timeout cleanup must be shorter than each timeout")
			}
		}
	}
	return nil
}

// ParentClosePolicy controls an open child when its parent run closes.
type ParentClosePolicy string

const (
	// ParentCloseAbandon leaves the child running. It is the default.
	ParentCloseAbandon ParentClosePolicy = "abandon"
	// ParentCloseRequestCancellation asks the child to cancel, under
	// the parent's cancellation lineage and cleanup deadline. The child's
	// waits return a *CancellationError so it can clean up.
	ParentCloseRequestCancellation ParentClosePolicy = "request_cancellation"
	// ParentCloseTerminate terminates the child at once.
	ParentCloseTerminate ParentClosePolicy = "terminate"
)

// ChildCancellationPolicy controls cancellation while the parent waits.
type ChildCancellationPolicy string

const (
	// ChildCancellationAbandon leaves the child running independently.
	ChildCancellationAbandon ChildCancellationPolicy = "abandon"
	// ChildCancellationTryCancel asks the child to stop and resumes the
	// parent. The child can clean up. It is the default.
	ChildCancellationTryCancel ChildCancellationPolicy = "try_cancel"
	// ChildCancellationWaitForCompletion resumes the parent after the child
	// closes. A child in a group or a race can't have it.
	ChildCancellationWaitForCompletion ChildCancellationPolicy = "wait_cancellation_completed"
)

// CallChildWorkflow starts a child on the parent's task queue and waits for its
// terminal result. If the parent is cancelled while it waits, the child is
// cancelled too; use CallChildWorkflowWithOptions with ChildCancellationAbandon
// to let it go on. Closing the parent in another way leaves the child running,
// unless you choose a ParentClosePolicy. A recorded
// child failure returns a *durableworkflow.ChildWorkflowError.
// Replay uses the child identity and outcome in parent history. The child
// run's export contains its input arguments.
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
		return result, workflowcontext.Refuse(ctx.state(), err)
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
		return "", "", prepared, workflowcontext.Wrong("child workflow cancellation policy must be one of the ChildCancellation constants", options.CancellationPolicy)
	}
	switch options.ParentClosePolicy {
	case "", ParentCloseAbandon, ParentCloseRequestCancellation, ParentCloseTerminate:
	default:
		return "", "", prepared, workflowcontext.Wrong("child workflow parent-close policy must be one of the ParentClose constants", options.ParentClosePolicy)
	}
	name := names.TrimWire(ref.Name())
	if !names.Valid(name) || len(name) > 191 || reflect.TypeFor[In]().Kind() != reflect.Struct {
		return "", "", prepared, workflowcontext.Wrong("child workflow requires one input struct, and a name of 1–191 bytes of UTF-8 without NUL", ref.Name())
	}
	blob, err := encodeInput("the input of child workflow "+strconv.Quote(name), input)
	if err != nil {
		return "", "", prepared, err
	}
	prepared.CancellationPolicy, prepared.ParentClosePolicy = string(options.CancellationPolicy), string(options.ParentClosePolicy)
	if err := options.prepare(&prepared); err != nil {
		return "", "", workflowcontext.ChildWorkflowOptions{}, err
	}
	return name, blob, prepared, nil
}
