package worker

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"slices"
	"time"

	"go.durable-workflow.com/sdk/internal/transport"
)

const queryTaskPath = "/api/worker/query-tasks"

func (r *Registration) queryProtocol() string {
	if r.flagReader {
		return workflowTurnsProtocol
	}
	return protocolVersion
}

var errQuerySlotRetired = errors.New("query execution slot is retired")
var errQueryResultTooLarge = errors.New("query result exceeds payload limit")

type queryFailure struct {
	Type    string `json:"type"`
	Reason  string `json:"reason"`
	Message string `json:"message"`
	cause   error
}

func newQueryFailure(reason, message string, cause error) *queryFailure {
	return &queryFailure{Type: "GoQueryFailure", Reason: reason, Message: message, cause: cause}
}

func (err *queryFailure) Error() string { return err.Message }
func (err *queryFailure) Unwrap() error { return err.cause }

type queryFence struct {
	LeaseOwner string `json:"lease_owner"`
	Attempt    int    `json:"query_task_attempt"`
}

type queryClaim struct {
	queryFence
	workflowTurnProjection
	ID                string          `json:"query_task_id"`
	Run               string          `json:"run_id"`
	Workflow          string          `json:"workflow_type"`
	Name              string          `json:"query_name"`
	Codec             string          `json:"payload_codec"`
	WorkflowArguments json.RawMessage `json:"workflow_arguments"`
	QueryArguments    json.RawMessage `json:"query_arguments"`
	History           []historyEvent  `json:"history_events"`
	LastSequence      int             `json:"last_history_sequence"`
	Clock             replayClock     `json:"replay_clock"`
	Deadline          time.Time       `json:"query_deadline_at"`
	Lease             time.Time       `json:"lease_expires_at"`
}

// RunOneQuery polls one query, observes its frozen history, and reports its result.
func (r *Registration) RunOneQuery(ctx context.Context) (bool, error) {
	return r.runOneQuery(ctx, ctx, nil)
}

func (r *Registration) runOneQuery(pollContext, taskParent context.Context, claimed *claimedTask) (worked bool, err error) {
	if r == nil || r.http == nil {
		return false, errors.New("worker is not registered")
	}
	if err := enterSlot(pollContext, r.querySlot); err != nil {
		return false, err
	}
	defer func() { <-r.querySlot }()
	if r.closing.Load() {
		return false, errors.New("worker registration is closing")
	}
	if r.queryRetired {
		return false, errQuerySlotRetired
	}
	if len(r.queries) == 0 {
		return false, errors.New("worker has no registered queries")
	}
	request := struct {
		WorkerID       string `json:"worker_id"`
		TaskQueue      string `json:"task_queue"`
		TimeoutSeconds int    `json:"timeout_seconds"`
	}{WorkerID: r.workerID, TaskQueue: r.taskQueue, TimeoutSeconds: r.pollTimeoutSeconds()}
	var response struct {
		Task *queryClaim `json:"task"`
	}
	pollStart := time.Now()
	err = r.pollTransport().Request(pollContext, "poll query", http.MethodPost, queryTaskPath+"/poll", protocolHeader, r.queryProtocol(), request, &response)
	r.recordPoll(pollContext, "query", pollStart, response.Task != nil, err)
	if err != nil {
		return false, err
	}
	task := response.Task
	if task == nil {
		return false, nil
	}
	r.queryBusy.Store(true)
	defer func() { r.queryBusy.Store(r.queryRetired) }()
	if claimed != nil {
		claimed.query = task
	}
	if task.ID == "" || task.Run == "" || task.Attempt < 1 || task.LeaseOwner != r.workerID || task.Deadline.IsZero() || task.Lease.IsZero() {
		return true, &transport.Error{Operation: "poll query", Endpoint: r.http.Endpoint(), Code: "invalid_query_claim"}
	}
	if err := pollContext.Err(); err != nil {
		return true, err
	}
	deadline := task.Deadline
	if task.Lease.Before(deadline) {
		deadline = task.Lease
	}
	ctx, cancel := context.WithDeadline(taskParent, deadline)
	defer cancel()
	if r.metrics != nil && ctx.Err() == nil {
		taskStart := time.Now()
		defer func() { r.recordTask(ctx, "query", taskStart, "completed", err) }()
	}
	frame, fault, abandoned := r.executeQuery(ctx, task)
	if abandoned {
		r.queryRetired = true
		identity := (&claimedTask{query: task}).attrs()
		r.logger.WarnContext(taskParent, "Retired Go query execution slot", append(identity, "retired_query_slots", 1)...)
	}
	if err := ctx.Err(); err != nil {
		if fault != nil {
			return true, errors.Join(fault, err)
		}
		return true, err
	}
	return true, r.reportQuery(ctx, task, frame, fault)
}

func (r *Registration) executeQuery(ctx context.Context, task *queryClaim) ([]byte, *queryFailure, bool) {
	handler, found := r.queries[task.Workflow][task.Name]
	if !found {
		return nil, newQueryFailure("rejected_unknown_query", "Go query is not registered", nil), false
	}
	workflowHandler, registered := r.workflows[task.Workflow]
	if !registered {
		return nil, queryReplayFailure(errors.New("workflow type is not registered")), false
	}
	if len(task.History) == 0 || task.History[len(task.History)-1].Sequence != task.LastSequence || !task.Clock.validFor(task.Run) {
		return nil, queryReplayFailure(errors.New("query task requires a complete history snapshot and its replay clock")), false
	}
	queryArgs, err := decodeSingleArgument(task.Codec, task.QueryArguments)
	if err != nil {
		return nil, queryInputFailure(err), false
	}
	workflowArgs, err := decodeHandlerArgument(task.Codec, task.WorkflowArguments, workflowHandler.unitInput)
	if err != nil {
		return nil, queryReplayFailure(err), false
	}
	prefix := task.History
	if !task.Clock.matchesHistory(prefix) {
		return nil, queryReplayFailure(errors.New("query history does not match its canonical replay clock")), false
	}
	var turns *replayTurnPlan
	var flags *replayBehaviorFlags
	tail := prefix[len(prefix)-1]
	flagSnapshot := r.flagReader && slices.ContainsFunc(prefix, func(event historyEvent) bool {
		return event.Kind == sdkBehaviorFlagActivation
	})
	if task.Turns != nil || task.Inputs != nil || flagSnapshot {
		childInputs := r.childTurnInputs && task.workflowTurnProjection.hasChildInputs(prefix, nil)
		parallelInputs := r.turnHistory && hasParallelWaits(prefix)
		if (!r.stagedPatches && !childInputs && !flagSnapshot && !parallelInputs) || len(task.Turns) == 0 || task.Inputs == nil {
			return nil, queryReplayFailure(errors.New("query requires a negotiated logical turn snapshot")), false
		}
		if err := r.checkRecordedStagedPatches(prefix); err != nil {
			return nil, queryReplayFailure(err), false
		}
		flags, err = task.workflowTurnProjection.snapshotBehaviorFlags(prefix, true)
		if err != nil {
			return nil, queryReplayFailure(err), false
		}
		turns = &replayTurnPlan{projection: task.workflowTurnProjection, readOnly: true}
	} else {
		switch prefix[len(prefix)-1].Kind {
		case "WorkflowCompleted", "WorkflowFailed", "WorkflowContinuedAsNew", "WorkflowTerminated", "WorkflowTimedOut", "WorkflowCancelled":
			prefix = prefix[:len(prefix)-1]
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, queryReplayFailure(err), false
	}
	replay, abandoned := runWorkflowReplay(ctx, prefix, task.Clock.Start, workflowArgs, workflowHandler, replayOptions{
		offline: true, updateHandlers: r.updates[task.Workflow], runID: task.Run,
		signalHandlers: r.signals[task.Workflow],
		fetchExternal:  r.fetchExternalPayload, turnPlan: turns, behaviorFlags: flags,
		observeContext:       true,
		selectionClosingTask: selectionClosingTask(tail.Kind, tail.TaskID),
	})
	if replay.err != nil {
		return nil, queryReplayFailure(replay.err), abandoned
	}
	type result struct {
		frame []byte
		fault *queryFailure
	}
	done := make(chan result, 1)
	go func() {
		answer := result{fault: newQueryFailure("query_rejected", "Go query handler ended without returning", nil)}
		defer func() {
			if recover() != nil {
				answer = result{fault: newQueryFailure("query_rejected", "Go query handler panicked", nil)}
			}
			done <- answer
		}()
		frame, err := handler.call(replay.observation, queryArgs)
		answer = result{frame: frame, fault: queryCallbackFailure(err)}
	}()
	select {
	case answer := <-done:
		return answer.frame, answer.fault, false
	case <-ctx.Done():
		return nil, newQueryFailure("query_rejected", "Go query did not finish before its deadline", ctx.Err()), true
	}
}

func queryReplayFailure(err error) *queryFailure {
	return newQueryFailure("query_rejected", "Go query could not replay workflow history", err)
}

func queryInputFailure(err error) *queryFailure {
	return newQueryFailure("query_payload_decode_failed", "Go query arguments could not be decoded", err)
}

func queryCallbackFailure(err error) *queryFailure {
	if err == nil {
		return nil
	}
	var input *handlerInputError
	var output *handlerOutputError
	switch {
	case errors.As(err, &input):
		return queryInputFailure(err)
	case errors.As(err, &output):
		return newQueryFailure("query_rejected", "Go query result could not be encoded", err)
	}
	message := boundedHandlerText(err.Error(), 4096)
	if message == "" {
		return newQueryFailure("query_rejected", "Go query handler failed", err)
	}
	return newQueryFailure("query_rejected", message, err)
}

type queryReport struct {
	queryFence
	Result  *avroEnvelope `json:"result_envelope,omitempty"`
	Failure *queryFailure `json:"failure,omitempty"`
}

func (r *Registration) reportQuery(ctx context.Context, task *queryClaim, result []byte, fault *queryFailure) error {
	var unsupported *unsupportedStagedPatch
	if fault != nil && errors.As(fault, &unsupported) {
		request := struct {
			queryFence
			RegistrationToken string `json:"registration_token"`
			Failure           struct {
				queryFailure
				ChangeID        string `json:"change_id"`
				RecordedVersion int    `json:"recorded_version"`
			} `json:"failure"`
		}{queryFence: task.queryFence, RegistrationToken: r.token}
		request.Failure.queryFailure = queryFailure{
			Type: "worker_incompatibility", Message: "Worker lacks support for this patch.", Reason: unsupportedStagedPatchReason,
		}
		request.Failure.ChangeID = unsupported.changeID
		request.Failure.RecordedVersion = unsupported.version
		return r.sendQueryReport(ctx, task, "fail", "released", request)
	}
	request := queryReport{queryFence: task.queryFence}
	if fault == nil {
		err := r.completeQuery(ctx, task, request, result)
		var refusal *transport.Error
		if !errors.Is(err, errQueryResultTooLarge) &&
			(!errors.As(err, &refusal) || refusal.StatusCode != http.StatusRequestEntityTooLarge) {
			return err
		}
		fault = newQueryFailure("query_result_exceeds_budget", "Go query result exceeds the Server limit", err)
	}
	request.Failure = fault
	return errors.Join(fault, r.sendQueryReport(ctx, task, "fail", "failed", request))
}

func (r *Registration) completeQuery(ctx context.Context, task *queryClaim, request queryReport, result []byte) error {
	limit := r.payloadLimits.payload()
	if base64.StdEncoding.EncodedLen(len(result)) <= limit {
		request.Result = &avroEnvelope{Codec: "avro", Blob: base64.StdEncoding.EncodeToString(result)}
		body, err := json.Marshal(request)
		if err != nil {
			return err
		}
		if len(body) <= limit {
			return r.sendQueryReport(ctx, task, "complete", "completed", json.RawMessage(body))
		}
	}
	return errQueryResultTooLarge
}

func (r *Registration) sendQueryReport(ctx context.Context, task *queryClaim, action, outcome string, request any) error {
	const operation = "report query"
	var receipt struct {
		Task     string `json:"query_task_id"`
		Attempt  int    `json:"query_task_attempt"`
		Outcome  string `json:"outcome"`
		Recorded bool   `json:"recorded"`
	}
	path := queryTaskPath + "/" + url.PathEscape(task.ID) + "/" + action
	if err := r.http.Request(ctx, operation, http.MethodPost, path, protocolHeader, r.queryProtocol(), request, &receipt); err != nil {
		return err
	}
	if receipt.Task != task.ID || receipt.Attempt != task.Attempt || receipt.Outcome != outcome || !receipt.Recorded {
		return &transport.Error{Operation: operation, Endpoint: r.http.Endpoint(), Code: "invalid_query_receipt"}
	}
	return nil
}
