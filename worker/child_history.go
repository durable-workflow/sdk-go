package worker

import (
	"context"
	"encoding/json"
	"errors"
	"slices"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/internal/workflowcontext"
	payloadcodec "go.durable-workflow.com/sdk/payload"
)

type childHistory struct {
	CallID          string `json:"child_call_id"`
	LinkID          string `json:"workflow_link_id"`
	InstanceID      string `json:"child_workflow_instance_id"`
	ChildRunID      string `json:"child_workflow_run_id"`
	WorkflowType    string `json:"child_workflow_type"`
	RunNumber       int    `json:"child_run_number"`
	RetryOf         string `json:"retry_of_child_workflow_run_id"`
	RequestedID     string `json:"requested_child_id"`
	ParentClose     string `json:"parent_close_policy"`
	Cancellation    string `json:"cancellation_policy"`
	Status          string `json:"child_status"`
	ClosedReason    string `json:"closed_reason"`
	FailureCategory string `json:"failure_category"`
}

type childStep struct {
	identity       childHistory
	result         avro.Value
	resultSequence int
	failure        *dw.ChildWorkflowError
	terminalKind   string
	failureHandled bool
	requestedStop  *childCancellationEvent
	resolvedStop   bool
}

func recordedChildStep(payload stepEvent) (replayStep, error) {
	identity := payload.childHistory
	if identity.CallID == "" || identity.LinkID == "" || identity.InstanceID == "" ||
		identity.ChildRunID == "" || identity.WorkflowType == "" || identity.RunNumber != 0 {
		return replayStep{}, errors.New("invalid recorded child workflow schedule")
	}
	return replayStep{child: &childStep{identity: identity}}, nil
}

func (step *replayStep) recordChild(ctx context.Context, event historyEvent, payload stepEvent, reader replayPayloadReader) error {
	child, next := step.child, payload.childHistory
	if child == nil || event.Recorded.IsZero() || !step.resolved.IsZero() {
		return errors.New("invalid child lifecycle event or duplicate resolution")
	}
	active := &child.identity
	if next.CallID != active.CallID || next.InstanceID != active.InstanceID || next.WorkflowType != active.WorkflowType {
		return errors.New("child lifecycle event differs from its scheduled call")
	}
	if event.Kind == "ChildRunStarted" {
		if next.RunNumber != active.RunNumber+1 || next.ChildRunID == "" || next.LinkID == "" ||
			(next.RetryOf != "" && (active.RunNumber == 0 || next.RetryOf != active.ChildRunID)) {
			return errors.New("child start has invalid run lineage")
		}
		if active.RunNumber == 0 {
			if next.ChildRunID != active.ChildRunID || next.LinkID != active.LinkID {
				return errors.New("child start differs from the scheduled run")
			}
		} else if next.ChildRunID == active.ChildRunID || next.LinkID == active.LinkID {
			return errors.New("child replacement repeats its previous run")
		}
		active.ChildRunID, active.LinkID, active.RunNumber = next.ChildRunID, next.LinkID, next.RunNumber
		return nil
	}
	if active.RunNumber == 0 || next.RunNumber != active.RunNumber || next.ChildRunID != active.ChildRunID || next.LinkID != active.LinkID {
		return errors.New("child outcome differs from its active run")
	}
	var status string
	switch event.Kind {
	case "ChildRunCompleted":
		status = "completed"
	case "ChildRunFailed":
		status = "failed"
	case "ChildRunCancelled":
		status = "cancelled"
	case "ChildRunTerminated":
		status = "terminated"
	}
	if next.Status != status || (next.ClosedReason != status && (status != "failed" || next.ClosedReason != "timed_out")) {
		return errors.New("child outcome disagrees with its terminal status")
	}
	if status == "completed" {
		result, err := reader.readEnvelope(ctx, payloadcodec.WorkflowResult, payload.Result)
		if err != nil {
			return &workflowHistoryDecodeError{event: event.Kind, sequence: event.Sequence, reason: "payload_type_mismatch", cause: err}
		}
		child.result, child.resultSequence = result, event.Sequence
	} else {
		if payload.FailureID == "" {
			return errors.New("child outcome is missing its recorded failure ID")
		}
		terminal := &dw.ChildWorkflowError{
			WorkflowType: next.WorkflowType, InstanceID: next.InstanceID, RunID: next.ChildRunID,
			CallID: next.CallID, FailureID: payload.FailureID, ClosedReason: dw.ClosedReason(next.ClosedReason),
		}
		if next.FailureCategory == "application" {
			cause, err := recordedApplicationFailure(event, payload, "child workflow", reader)
			if err != nil {
				return err
			}
			terminal.Cause = cause
		}
		child.failure = terminal
	}
	step.resolved, step.resolvedAt = event.Recorded, event.Sequence
	child.terminalKind = event.Kind
	return nil
}

// The embedded engine records when workflow code catches a child's failure.
// The child resolution already delivers the failure to Go. Preserve the event
// position and check that the handling record refers to that same resolution.
func (step *replayStep) recordEmbeddedChildFailureHandled(event historyEvent, failureID string) error {
	child := step.child
	var marker struct {
		SourceKind      string `json:"source_kind"`
		SourceID        string `json:"source_id"`
		PropagationKind string `json:"propagation_kind"`
		Handled         bool   `json:"handled"`
	}
	if child == nil || child.terminalKind != "ChildRunFailed" || child.failure == nil || child.failureHandled ||
		json.Unmarshal(event.Payload, &marker) != nil || !marker.Handled ||
		marker.SourceKind != "child_workflow_run" || marker.PropagationKind != "child" ||
		marker.SourceID != child.failure.RunID || failureID != child.failure.FailureID {
		return errors.New("embedded handled failure differs from its recorded child failure")
	}
	child.failureHandled = true
	return nil
}

func (r *workflowReplay) callChildWorkflow(name, arguments string, options workflowcontext.ChildWorkflowOptions, destination any, source workflowcontext.Source) error {
	if err := r.canRun(); err != nil {
		return err
	}
	scope := r.takeScope()
	if err := r.scopeMember(scope, "child_workflow"); err != nil {
		return err
	}
	if err := r.scopePolicy(scope, "child", options.CancellationPolicy); err != nil {
		return err
	}
	if err := r.beforeSchedule("child", scope, source); err != nil {
		return err
	}
	if r.cursor == len(r.steps) {
		// Native needs a cooperative claim for these policies.
		if (childPolicy(options.CancellationPolicy) != "abandon" || options.ParentClosePolicy == "request_cancellation") &&
			!r.cooperativeCancellation && !r.offline {
			r.fault = errors.New("child workflow cancellation policy requires a negotiated cooperative worker")
			return r.fault
		}
		if err := r.checkChildOptions(options); err != nil {
			return err
		}
		command := childWorkflowCommand(name, arguments, options, source)
		command.Sequence, command.scopeCommand = r.nextSequence(), memberScope(scope)
		return r.yield(&command)
	}
	step := r.steps[r.cursor]
	if step.child == nil {
		return r.wrongCommand("child workflow", step.kind(), source)
	}
	if err := r.sameScope(step, scope, "child workflow", source); err != nil {
		return err
	}
	child := step.child
	identity := child.identity
	if identity.WorkflowType != name || identity.RequestedID != options.WorkflowID ||
		childPolicy(identity.ParentClose) != childPolicy(options.ParentClosePolicy) ||
		childPolicy(identity.Cancellation) != childPolicy(options.CancellationPolicy) {
		r.fault = shapeMismatch(r.cursor+1, "child workflow", "child workflow", "recorded_command_detail_mismatch",
			"workflow changed the child type or options", source)
		return r.fault
	}
	if err := r.atWait(step, "child", source); err != nil {
		return err
	}
	if step.resolved.IsZero() {
		return r.yield(nil)
	}
	if child.failure != nil {
		if err := r.advance(step.resolved); err != nil {
			return err
		}
		return child.failure
	}
	if err := child.result.Decode(destination); err != nil {
		r.fault = &workflowHistoryDecodeError{
			event: "ChildRunCompleted", sequence: child.resultSequence, reason: "payload_type_mismatch", cause: err,
		}
		return r.fault
	}
	return r.advance(step.resolved)
}

func childPolicy(policy string) string {
	if policy == "" {
		return "abandon"
	}
	return policy
}

// withoutParentCloseRecords drops the records Native appends after a run's
// outcome. ParentClosePolicyApplied and ParentClosePolicyFailed record the
// parent-close policies of its children, and ParentCloseCancellationRequested
// the cancellation it asked of an open child. ActivityCancellationAcknowledged
// records an activity worker that acknowledged a cancellation only after the
// run had closed. StartRejected records a duplicate start refused after the
// run closed, and WorkflowArchived that the run was archived. An activity under
// the abandon policy can also run on after the close, and Native records its
// events there. The workflow authored none of
// them, so replay ends at the outcome. An activity's event is dropped only
// when the run's outcome precedes it. At least one event
// always remains. The message stream cursor advances of the completion that
// closed the run, the rejections of signals no wait took and the refusals of
// late updates follow its outcome too, and are dropped with them.
func withoutParentCloseRecords[E any](history []E, kind func(E) string) []E {
	history = withoutClosingStreamCursors(history, kind)
	end := len(history)
	activity := false
	for end > 1 {
		switch kind(history[end-1]) {
		case "ParentClosePolicyApplied", "ParentClosePolicyFailed", "ParentCloseCancellationRequested", "StartRejected",
			"ArchiveRequested", "WorkflowArchived":
			end--
			continue
		case "ActivityCancellationAcknowledged", "ActivityStarted", "ActivityHeartbeatRecorded", "ActivityRetryScheduled",
			"ActivityCompleted", "ActivityFailed", "ActivityTimedOut":
			end--
			activity = true
			continue
		}
		break
	}
	if activity && !workflowOutcomeEvent(kind(history[end-1])) {
		return withoutParentClosePolicies(history, kind)
	}
	return history[:end]
}

// withoutClosingStreamCursors drops the MessageCursorAdvanced events, the
// SignalRejected events of signals no wait took and the UpdateRejected events
// of late updates, among the records after a run's outcome. A run that is still open keeps them.
func withoutClosingStreamCursors[E any](history []E, kind func(E) string) []E {
	outcome := -1
scan:
	for i := len(history) - 1; i > 0; i-- {
		switch event := kind(history[i]); event {
		case "MessageCursorAdvanced", "SignalRejected", "UpdateRejected", "ParentClosePolicyApplied", "ParentClosePolicyFailed", "StartRejected",
			"ParentCloseCancellationRequested", "ArchiveRequested", "WorkflowArchived",
			"ActivityCancellationAcknowledged", "ActivityStarted", "ActivityHeartbeatRecorded",
			"ActivityRetryScheduled", "ActivityCompleted", "ActivityFailed", "ActivityTimedOut":
			continue
		default:
			if workflowOutcomeEvent(event) {
				outcome = i
			}
			break scan
		}
	}
	if outcome < 0 || outcome == len(history)-1 {
		return history
	}
	kept := slices.Clone(history[:outcome+1])
	for _, record := range history[outcome+1:] {
		switch kind(record) {
		case "MessageCursorAdvanced", "SignalRejected", "UpdateRejected":
		default:
			kept = append(kept, record)
		}
	}
	return kept
}

func withoutParentClosePolicies[E any](history []E, kind func(E) string) []E {
	end := len(history)
	for end > 1 {
		switch kind(history[end-1]) {
		case "ParentClosePolicyApplied", "ParentClosePolicyFailed", "ParentCloseCancellationRequested":
			end--
			continue
		}
		break
	}
	return history[:end]
}

func workflowOutcomeEvent(kind string) bool {
	switch kind {
	case "WorkflowCompleted", "WorkflowFailed", "WorkflowCancelled", "WorkflowTerminated",
		"WorkflowTimedOut", "WorkflowContinuedAsNew":
		return true
	}
	return false
}
