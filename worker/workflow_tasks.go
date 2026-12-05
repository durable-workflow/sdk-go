package worker

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"time"

	"go.durable-workflow.com/sdk/internal/transport"
)

const workflowTaskPath = "/api/worker/workflow-tasks"

var errWorkflowSlotRetired = errors.New("workflow execution slot is retired")

type workflowFence struct {
	LeaseOwner string `json:"lease_owner"`
	Attempt    int    `json:"workflow_task_attempt"`
}

type workflowHistoryPage struct {
	Events []historyEvent `json:"history_events"`
	Next   string         `json:"next_history_page_token"`
}

type replayClock struct {
	Schema string    `json:"schema"`
	Source string    `json:"source"`
	RunID  string    `json:"workflow_run_id"`
	Start  time.Time `json:"started_at"`
}

func (clock replayClock) validFor(runID string) bool {
	return clock.Schema == "durable-workflow.worker-replay-clock/v1" && clock.Source == "run_started_at" &&
		clock.RunID == runID && !clock.Start.IsZero()
}

type workflowClaim struct {
	workflowFence
	workflowHistoryPage
	claimedSignal
	TaskID       string          `json:"task_id"`
	Kind         string          `json:"task_kind"`
	RunID        string          `json:"run_id"`
	Type         string          `json:"workflow_type"`
	UpdateID     string          `json:"workflow_update_id"`
	OpenWaitID   string          `json:"open_wait_id"`
	EventType    string          `json:"workflow_event_type"`
	LeaseExpires time.Time       `json:"lease_expires_at"`
	PayloadCodec string          `json:"payload_codec"`
	Arguments    json.RawMessage `json:"arguments"`
	ReadyAgeMS   json.RawMessage `json:"ready_age_ms"`
	Cancellation json.RawMessage `json:"cancellation_request"`
	LastSequence int             `json:"last_history_sequence"`
	Clock        replayClock     `json:"replay_clock"`
}

// RunOneWorkflow polls for one workflow task and cold-replays its history.
// This prototype supports sequential durable timers, remote activities, side
// effects, signal and condition waits, and continuation.
func (r *Registration) RunOneWorkflow(ctx context.Context) (bool, error) {
	return r.runOneWorkflow(ctx, ctx, nil)
}

// runOneWorkflow records the claim in task, when task is non-nil, so the
// poll loop can log the task's identity without its error text.
func (r *Registration) runOneWorkflow(pollContext, taskParent context.Context, task *claimedTask) (worked bool, err error) {
	if r == nil || r.http == nil {
		return false, errors.New("worker is not registered")
	}
	if err := enterSlot(pollContext, r.workflowSlot); err != nil {
		return false, err
	}
	defer func() { <-r.workflowSlot }()
	if r.closing.Load() {
		return false, errors.New("worker registration is closing")
	}
	if r.workflowRetired {
		return false, errWorkflowSlotRetired
	}
	if len(r.workflows) == 0 {
		return false, errors.New("worker has no registered workflows")
	}

	poll := struct {
		WorkerID       string `json:"worker_id"`
		TaskQueue      string `json:"task_queue"`
		TimeoutSeconds int    `json:"timeout_seconds"`
	}{WorkerID: r.workerID, TaskQueue: r.taskQueue, TimeoutSeconds: r.pollTimeoutSeconds()}
	var response struct {
		Task *workflowClaim `json:"task"`
	}
	pollStart := time.Now()
	err = r.pollTransport().Request(pollContext, "poll workflow", http.MethodPost, workflowTaskPath+"/poll", protocolHeader, protocolVersion, poll, &response)
	r.recordPoll(pollContext, "workflow", pollStart, response.Task != nil, err)
	if err != nil {
		return false, err
	}
	claim := response.Task
	if claim == nil {
		return false, nil
	}
	if task != nil {
		task.workflow = claim
	}
	if claim.TaskID == "" || claim.Kind != "workflow" || claim.RunID == "" || claim.Attempt < 1 ||
		claim.LeaseOwner != r.workerID || claim.LeaseExpires.IsZero() {
		return true, &transport.Error{Operation: "poll workflow", Endpoint: r.http.Endpoint(), Code: "invalid_workflow_claim"}
	}
	if err := pollContext.Err(); err != nil {
		return true, err
	}

	taskContext, cancel := context.WithDeadline(taskParent, claim.LeaseExpires)
	defer cancel()
	if r.metrics != nil && taskContext.Err() == nil {
		r.recordReadyAge(taskContext, "workflow", claim.ReadyAgeMS)
		taskStart := time.Now()
		defer func() { r.recordTask(taskContext, "workflow", taskStart, "completed", err) }()
	}
	path := workflowTaskPath + "/" + url.PathEscape(claim.TaskID)
	replay, abandoned := r.replayClaim(taskContext, path, claim)
	if abandoned {
		// The user callback may still be running. No further workflow tasks
		// can use this slot while activity polling and deregistration continue.
		r.workflowRetired = true
		attrs := []any{"workflow_type", claim.Type, "run_id", claim.RunID, "worker_id", r.workerID,
			"retired_workflow_slots", 1}
		r.logger.WarnContext(taskParent, "Retired Go workflow execution slot",
			append(attrs, failureAttrs(replay.err)...)...)
		if errors.Is(context.Cause(taskParent), ErrWorkerShutdown) {
			return true, replay.err
		}
	}
	reportDeadline := claim.LeaseExpires
	if budget := time.Now().Add(5 * time.Second); budget.Before(reportDeadline) {
		reportDeadline = budget
	}
	reportContext, stop := context.WithDeadline(context.WithoutCancel(taskParent), reportDeadline)
	defer stop()
	if err := reportContext.Err(); err != nil {
		return true, errors.Join(replay.err, err)
	}
	if replay.err != nil {
		return true, errors.Join(replay.err, r.failWorkflowTask(reportContext, path, claim, replay.err))
	}
	if replay.command == nil && len(replay.prefix) == 0 {
		// The workflow reached an unresolved durable wait. Acknowledge that
		// it needs more history so the Server can release the claim.
		return true, r.reportWorkflowTaskFailure(reportContext, path, claim, workflowTaskFailure{
			Type: "WorkflowTaskWaitingForHistory", Message: "Workflow task waiting for scheduled history.",
		})
	}
	return true, r.completeWorkflowTask(reportContext, path, claim, replay)
}

func (r *Registration) replayClaim(ctx context.Context, path string, claim *workflowClaim) (replayResult, bool) {
	handler, registered := r.workflows[claim.Type]
	if !registered {
		return replayResult{err: errors.New("workflow type is not registered")}, false
	}
	clock := claim.Clock
	if !clock.validFor(claim.RunID) {
		return replayResult{err: errors.New("workflow task requires a canonical replay clock")}, false
	}
	if len(claim.Cancellation) != 0 && string(claim.Cancellation) != "null" {
		return replayResult{err: errors.New("cooperative cancellation is unsupported by sequential replay")}, false
	}
	if claim.UpdateID != "" && !r.serveUpdates {
		return replayResult{err: errors.New("workflow update delivery requires Server negotiation")}, false
	}
	input, err := decodeHandlerArgument(claim.PayloadCodec, claim.Arguments, handler.unitInput)
	if err != nil {
		return replayResult{err: err}, false
	}
	history, err := r.loadWorkflowHistory(ctx, path, claim)
	if err != nil {
		return replayResult{err: err}, false
	}
	if err := ctx.Err(); err != nil {
		return replayResult{err: err}, false
	}
	watch := newWorkflowWatch(ctx, r.logger, r.warningAfter, claim.Type, claim.RunID)
	options := replayOptions{
		watch: watch, payloadLimits: r.payloadLimits,
		updateHandlers: r.updates[claim.Type], updateID: claim.UpdateID, runID: claim.RunID,
		signalHandlers: r.signals[claim.Type], anchorConditions: r.anchorWaits,
		fetchExternal: r.fetchExternalPayload,
	}
	if claim.ResumeKind == "workflow_signal" {
		signal := claim.claimedSignal
		signal.Run = claim.RunID
		options.signal = &signal
	}
	if r.settleOnUpdate && claim.ResumeKind == "condition_input" && claim.EventType == "UpdateApplied" {
		if claim.OpenWaitID == "" {
			return replayResult{err: errors.New("condition input claim is missing its open wait")}, false
		}
		options.conditionUpdateWait = claim.OpenWaitID
	}
	return runWorkflowReplay(ctx, history, clock.Start, input, handler, options)
}

func (r *Registration) fetchExternalPayload(ctx context.Context, ref transport.ExternalPayloadReference) ([]byte, error) {
	return r.http.FetchExternalPayload(ctx, r.externalPayload, ref)
}

func (r *Registration) loadWorkflowHistory(ctx context.Context, path string, claim *workflowClaim) ([]historyEvent, error) {
	history := claim.Events
	for next := claim.Next; next != ""; {
		request := struct {
			workflowFence
			Token string `json:"next_history_page_token"`
		}{workflowFence: claim.workflowFence, Token: next}
		var page workflowHistoryPage
		if err := r.http.Request(ctx, "get workflow history page", http.MethodPost, path+"/history", protocolHeader, protocolVersion, request, &page); err != nil {
			return nil, err
		}
		if len(page.Events) == 0 || len(page.Events) > claim.LastSequence-len(history) || page.Next == next {
			return nil, errors.New("workflow history pagination did not advance within the claim")
		}
		history = append(history, page.Events...)
		next = page.Next
	}
	if len(history) != claim.LastSequence {
		return nil, errors.New("workflow history does not reach the end of the claim")
	}
	return history, nil
}

func (r *Registration) completeWorkflowTask(ctx context.Context, path string, claim *workflowClaim, replay replayResult) error {
	request := struct {
		workflowFence
		Commands []workflowCommand `json:"commands"`
	}{workflowFence: claim.workflowFence, Commands: append([]workflowCommand{}, replay.prefix...)}
	if replay.command != nil {
		request.Commands = append(request.Commands, *replay.command)
	}
	var body any = request
	if len(replay.prefix) != 0 || claim.UpdateID != "" {
		frame, err := json.Marshal(request)
		if err != nil {
			return err
		}
		limit := r.payloadLimits.completion()
		if len(frame) > limit && claim.UpdateID != "" && len(request.Commands) == 1 && request.Commands[0].Type == "complete_update" {
			request.Commands[0] = *oversizedUpdateResult(claim.UpdateID)
			frame, err = json.Marshal(request)
			if err != nil {
				return err
			}
		}
		if len(frame) > limit {
			fault := &workflowPayloadTooLarge{part: "workflow task completion", bytes: len(frame), limit: limit}
			return errors.Join(fault, r.failWorkflowTask(ctx, path, claim, fault))
		}
		body = json.RawMessage(frame)
	}
	var receipt struct {
		TaskID   string `json:"task_id"`
		RunID    string `json:"run_id"`
		Attempt  int    `json:"workflow_task_attempt"`
		Outcome  string `json:"outcome"`
		Recorded bool   `json:"recorded"`
	}
	const operation = "complete workflow task"
	if err := r.http.Request(ctx, operation, http.MethodPost, path+"/complete", protocolHeader, protocolVersion, body, &receipt); err != nil {
		return err
	}
	if receipt.TaskID != claim.TaskID || receipt.RunID != claim.RunID || receipt.Attempt != claim.Attempt || receipt.Outcome != "completed" || !receipt.Recorded {
		return &transport.Error{Operation: operation, Endpoint: r.http.Endpoint(), Code: "invalid_workflow_receipt"}
	}
	return nil
}

type workflowTaskFailure struct {
	Type       string `json:"type"`
	Message    string `json:"message"`
	Reason     string `json:"reason,omitempty"`
	Sequence   int    `json:"sequence,omitempty"`
	StackTrace string `json:"stack_trace,omitempty"`
}

func (r *Registration) failWorkflowTask(ctx context.Context, path string, claim *workflowClaim, fault error) error {
	// Keep the protocol's type and message independent of application data.
	// The original fault remains available in diagnostics and to the caller.
	failure := workflowTaskFailure{
		Type: "GoWorkflowTaskFailure", Message: "Go workflow task failed", StackTrace: fault.Error(),
	}
	var mismatch *ShapeMismatch
	if errors.As(fault, &mismatch) {
		failure.Reason = mismatch.Reason
		failure.Message = "Go workflow command does not match history"
		failure.Sequence = mismatch.HistorySequence
	}
	var entryFailure *handlerInputError
	if errors.As(fault, &entryFailure) {
		failure.Type = "GoWorkflowPayloadDecodeFailure"
		failure.Message = "Go workflow entry arguments could not be decoded"
		failure.Reason = "payload_type_mismatch"
	}
	var decodeFailure *workflowHistoryDecodeError
	if errors.As(fault, &decodeFailure) {
		failure.Type = "GoWorkflowPayloadDecodeFailure"
		failure.Message = "Go workflow history payload could not be decoded"
		failure.Reason = decodeFailure.reason
		failure.Sequence = decodeFailure.sequence
	}
	var unavailable *updateHandlerUnavailable
	if errors.As(fault, &unavailable) {
		failure.Type = "GoWorkflowUpdateHandlerUnavailable"
		failure.Message = "Go workflow update handler is not registered"
		failure.Reason = updateHandlerUnavailableReason
		failure.Sequence = unavailable.sequence
	}
	var panicFailure *workflowPanicError
	if errors.As(fault, &panicFailure) {
		failure.Message = "Go workflow handler panicked"
		failure.StackTrace += "\n" + panicFailure.stack
	}
	var oversized *workflowPayloadTooLarge
	if errors.As(fault, &oversized) {
		failure.Message = "Go workflow payload exceeds the Server limit"
		failure.Reason = "payload_too_large"
	}
	var signalFault *conditionSignalFault
	if errors.As(fault, &signalFault) {
		failure.Type = "GoWorkflowSignalHandlerFailure"
		failure.Message = signalFault.message
		failure.Reason = signalFault.reason
		failure.Sequence = signalFault.sequence
		failure.StackTrace = boundedHandlerText(fault.Error(), 4096)
	}
	var conditionClock *UnsupportedConditionClockError
	if errors.As(fault, &conditionClock) {
		failure.Type = "GoWorkflowConditionClockUnsupported"
		failure.Message = "Recorded workflow condition requires a compatible resolution clock"
		failure.Reason = unsupportedConditionClockReason
		failure.Sequence = conditionClock.Sequence
	}
	return r.reportWorkflowTaskFailure(ctx, path, claim, failure)
}

func (r *Registration) reportWorkflowTaskFailure(ctx context.Context, path string, claim *workflowClaim, failure workflowTaskFailure) error {
	request := struct {
		workflowFence
		Failure workflowTaskFailure `json:"failure"`
	}{
		workflowFence: claim.workflowFence,
		Failure:       failure,
	}
	var receipt json.RawMessage
	return r.http.Request(ctx, "fail workflow task", http.MethodPost, path+"/fail", protocolHeader, protocolVersion, request, &receipt)
}
