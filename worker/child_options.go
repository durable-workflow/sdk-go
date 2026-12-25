package worker

import (
	"errors"

	"go.durable-workflow.com/sdk/internal/workflowcontext"
)

// childTimeouts are a start_child_workflow command's timeouts, in seconds.
type childTimeouts struct {
	ExecutionTimeoutSeconds int64 `json:"execution_timeout_seconds,omitempty"`
	RunTimeoutSeconds       int64 `json:"run_timeout_seconds,omitempty"`
	TimeoutCleanupSeconds   int64 `json:"timeout_cleanup_seconds,omitempty"`
}

// errGroupedChildWait refuses a policy that a Server doesn't take for a member
// of a group with ParallelCancelRemaining.
var errGroupedChildWait = errors.New("a child workflow in a group or a race can't have ChildCancellationWaitForCompletion: " +
	"use ChildCancellationTryCancel or ChildCancellationAbandon there")

// childWorkflowCommand is the start_child_workflow command for a child call.
// Without a policy of its own, a child is cancelled with its parent, its scope
// or its group, as an activity is. The command always names the policy,
// because a Server takes a missing one for "abandon".
func childWorkflowCommand(name, arguments string, options workflowcontext.ChildWorkflowOptions, source workflowcontext.Source) workflowCommand {
	policy := options.CancellationPolicy
	if policy == "" {
		policy = "try_cancel"
	}
	return workflowCommand{
		Type: "start_child_workflow", WorkflowType: name, Arguments: &avroEnvelope{Codec: "avro", Blob: arguments},
		CancellationPolicy: policy, ParentClosePolicy: options.ParentClosePolicy,
		TargetWorkflowID: options.WorkflowID, TaskQueue: options.TaskQueue, RetryPolicy: options.RetryPolicy,
		childTimeouts: childTimeouts{
			ExecutionTimeoutSeconds: options.ExecutionTimeoutSeconds, RunTimeoutSeconds: options.RunTimeoutSeconds,
			TimeoutCleanupSeconds: options.TimeoutCleanupSeconds,
		},
		source: source,
	}
}
