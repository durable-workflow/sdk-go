package worker

import (
	"encoding/json"
	"errors"

	"go.durable-workflow.com/sdk/internal/workflowcontext"
)

// childCapabilities records the child workflow options that the Server
// advertises.
type childCapabilities struct {
	// explicitID is set when the Server advertises
	// child_workflow_explicit_id, so a child can be started with a
	// requested workflow ID.
	explicitID bool
	// timeoutCleanup is set when the Server advertises timeout_cleanup
	// version 1, so a child can reserve timeout cleanup time.
	timeoutCleanup bool
}

// childExplicitIDAdvertised reads child_workflow_explicit_id, which Native
// advertises as true. An object with "supported": true is accepted too, as
// the Rust SDK does.
func childExplicitIDAdvertised(raw json.RawMessage) bool {
	var flag bool
	if json.Unmarshal(raw, &flag) == nil {
		return flag
	}
	return supportedDescriptor(raw)
}

// childTimeouts are a start_child_workflow command's timeouts, in seconds.
type childTimeouts struct {
	ExecutionTimeoutSeconds int64 `json:"execution_timeout_seconds,omitempty"`
	RunTimeoutSeconds       int64 `json:"run_timeout_seconds,omitempty"`
	TimeoutCleanupSeconds   int64 `json:"timeout_cleanup_seconds,omitempty"`
}

// childWorkflowCommand is the start_child_workflow command for a child call.
func childWorkflowCommand(name, arguments string, options workflowcontext.ChildWorkflowOptions, source workflowcontext.Source) workflowCommand {
	return workflowCommand{
		Type: "start_child_workflow", WorkflowType: name, Arguments: &avroEnvelope{Codec: "avro", Blob: arguments},
		CancellationPolicy: options.CancellationPolicy, ParentClosePolicy: options.ParentClosePolicy,
		TargetWorkflowID: options.WorkflowID, TaskQueue: options.TaskQueue, RetryPolicy: options.RetryPolicy,
		childTimeouts: childTimeouts{
			ExecutionTimeoutSeconds: options.ExecutionTimeoutSeconds, RunTimeoutSeconds: options.RunTimeoutSeconds,
			TimeoutCleanupSeconds: options.TimeoutCleanupSeconds,
		},
		source: source,
	}
}

// checkChildOptions refuses, before the command is sent, a child option that
// the Server doesn't advertise. The workflow task fails, so the run waits
// for a worker of a Server that supports it. Offline replay checks history
// only.
func (r *workflowReplay) checkChildOptions(options workflowcontext.ChildWorkflowOptions) error {
	if r.offline {
		return nil
	}
	switch {
	case options.WorkflowID != "" && !r.children.explicitID:
		r.fault = errors.New("child_workflow_explicit_id_unavailable: the Server doesn't advertise child_workflow_explicit_id, so a child can't be started with a workflow ID")
	case options.TimeoutCleanupSeconds != 0 && !r.children.timeoutCleanup:
		r.fault = errors.New("timeout_cleanup_unavailable: the Server doesn't advertise timeout_cleanup, so a child can't reserve timeout cleanup time")
	default:
		return nil
	}
	return r.fault
}
