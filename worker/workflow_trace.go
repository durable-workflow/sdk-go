package worker

import (
	"context"

	"go.durable-workflow.com/sdk/tracecontext"
)

// WorkflowTrace contains trace metadata attached to one live workflow claim.
// TraceParent is the run origin. CommandTraceParent links the signal or update
// applied by this task when the Server supplies it.
type WorkflowTrace struct {
	Namespace          string
	TaskID             string
	RunID              string
	WorkflowType       string
	TraceParent        string
	CommandID          string
	CommandTraceParent string
}

func (r *Registration) traceClaim(ctx context.Context, claim *workflowClaim) (context.Context, func()) {
	if r.workflowTrace == nil || ctx.Err() != nil {
		return ctx, nil
	}
	trace := WorkflowTrace{
		Namespace: r.http.Namespace(), TaskID: claim.TaskID, RunID: claim.RunID, WorkflowType: claim.Type,
		TraceParent: r.traceCapability.Origin(claim.TraceOrigin),
	}
	if claim.ResumeKind == "workflow_signal" || claim.ResumeKind == "workflow_update" {
		trace.CommandTraceParent = r.traceCapability.CommandParent(claim.TraceLinks, trace.Namespace, trace.RunID, trace.TaskID, claim.Command)
		if trace.CommandTraceParent != "" {
			trace.CommandID = claim.Command
		}
	}
	if trace.TraceParent == "" && trace.CommandTraceParent == "" {
		return ctx, nil
	}
	if trace.TraceParent != "" {
		claim.traceParent = trace.TraceParent
		ctx = tracecontext.WithTraceParent(ctx, trace.TraceParent)
	}
	return ctx, startWorkflowTrace(ctx, r.workflowTrace, trace)
}

func startWorkflowTrace(ctx context.Context, callback func(context.Context, WorkflowTrace) func(), trace WorkflowTrace) (end func()) {
	defer func() { _ = recover() }()
	return callback(ctx, trace)
}

func endWorkflowTrace(callback func()) {
	defer func() { _ = recover() }()
	callback()
}
