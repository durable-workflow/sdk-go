package worker

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"time"

	"github.com/durable-workflow/sdk-go/internal/transport"
	"github.com/durable-workflow/sdk-go/internal/workflowcontext"
)

const queryTaskPath = "/api/worker/query-tasks"

var errQuerySlotRetired = errors.New("query execution slot is retired")

type queryFence struct {
	LeaseOwner string `json:"lease_owner"`
	Attempt    int    `json:"query_task_attempt"`
}

type queryClaim struct {
	queryFence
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
	return r.runOneQuery(ctx, ctx)
}

func (r *Registration) runOneQuery(pollContext, taskParent context.Context) (bool, error) {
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
	}{WorkerID: r.workerID, TaskQueue: r.taskQueue, TimeoutSeconds: 1}
	var response struct {
		Task *queryClaim `json:"task"`
	}
	if err := r.http.Request(pollContext, "poll query", http.MethodPost, queryTaskPath+"/poll", protocolHeader, protocolVersion, request, &response); err != nil {
		return false, err
	}
	task := response.Task
	if task == nil {
		return false, nil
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
	frame, fault, abandoned := r.executeQuery(ctx, task)
	if abandoned {
		r.queryRetired = true
		r.logger.WarnContext(taskParent, "Retired Go query execution slot",
			"workflow_type", task.Workflow, "query_name", task.Name, "run_id", task.Run,
			"retired_query_slots", 1)
	}
	if err := ctx.Err(); err != nil {
		return true, errors.Join(fault, err)
	}
	return true, r.reportQuery(ctx, task, frame, fault)
}

func (r *Registration) executeQuery(ctx context.Context, task *queryClaim) ([]byte, error, bool) {
	handler, found := r.queries[task.Workflow][task.Name]
	if !found {
		return nil, errors.New("query handler is not registered"), false
	}
	workflowHandler, registered := r.workflows[task.Workflow]
	if !registered {
		return nil, errors.New("workflow type is not registered"), false
	}
	if len(task.History) == 0 || task.History[len(task.History)-1].Sequence != task.LastSequence || !task.Clock.validFor(task.Run) {
		return nil, errors.New("query task requires a complete history snapshot and its replay clock"), false
	}
	queryArgs, err := decodeSingleArgument(task.Codec, task.QueryArguments)
	if err != nil {
		return nil, err, false
	}
	workflowArgs, err := decodeSingleArgument(task.Codec, task.WorkflowArguments)
	if err != nil {
		return nil, err, false
	}
	prefix := task.History
	last := prefix[len(prefix)-1].Kind
	if last == "WorkflowCompleted" || last == "WorkflowFailed" {
		prefix = prefix[:len(prefix)-1]
	}
	if err := ctx.Err(); err != nil {
		return nil, err, false
	}
	replay, abandoned := runWorkflowReplay(ctx, prefix, task.Clock.Start, workflowArgs, workflowHandler, replayOptions{offline: true})
	if replay.err != nil {
		return nil, replay.err, abandoned
	}
	type result struct {
		frame []byte
		err   error
	}
	done := make(chan result, 1)
	go func() {
		answer := result{err: errors.New("query coroutine ended without returning")}
		defer func() {
			if recover() != nil {
				answer = result{err: errors.New("query handler panicked")}
			}
			done <- answer
		}()
		answer.frame, answer.err = handler.call(workflowcontext.New(replay.clock).ReadOnly(), queryArgs)
	}()
	select {
	case answer := <-done:
		return answer.frame, answer.err, false
	case <-ctx.Done():
		return nil, ctx.Err(), true
	}
}

func (r *Registration) reportQuery(ctx context.Context, task *queryClaim, result []byte, fault error) error {
	const operation = "report query"
	request := struct {
		queryFence
		Result  *avroEnvelope     `json:"result_envelope,omitempty"`
		Failure map[string]string `json:"failure,omitempty"`
	}{queryFence: task.queryFence}
	action, outcome := "complete", "completed"
	if fault == nil {
		request.Result = &avroEnvelope{Codec: "avro", Blob: base64.StdEncoding.EncodeToString(result)}
	} else {
		action, outcome = "fail", "failed"
		request.Failure = map[string]string{"type": "GoQueryFailure", "message": fault.Error()}
	}
	var receipt struct {
		Task     string `json:"query_task_id"`
		Attempt  int    `json:"query_task_attempt"`
		Outcome  string `json:"outcome"`
		Recorded bool   `json:"recorded"`
	}
	path := queryTaskPath + "/" + url.PathEscape(task.ID) + "/" + action
	if err := r.http.Request(ctx, operation, http.MethodPost, path, protocolHeader, protocolVersion, request, &receipt); err != nil {
		return err
	}
	if receipt.Task != task.ID || receipt.Attempt != task.Attempt || receipt.Outcome != outcome || !receipt.Recorded {
		return &transport.Error{Operation: operation, Endpoint: r.http.Endpoint(), Code: "invalid_query_receipt"}
	}
	return nil
}
