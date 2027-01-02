package worker

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/internal/transport"
)

// preparedClaimLimit bounds the prepared local calls of one workflow task.
const preparedClaimLimit = 256

// errPreparedReleased ends a task whose claim Native released when it
// scheduled a local activity's retry. The retry's own task continues the
// run, so the worker reports nothing.
var errPreparedReleased = errors.New("the Server released the workflow task claim to retry a local activity")

// errPreparedWaiting ends a task whose local activity retry is not due yet.
// The retry's own task wakes the run.
var errPreparedWaiting = errors.New("a local activity retry is not due yet")

// preparedReceipt is the answer of the prepare route.
type preparedReceipt struct {
	Prepared      bool   `json:"prepared"`
	Reason        string `json:"reason"`
	ExecutionID   string `json:"activity_execution_id"`
	AttemptID     string `json:"activity_attempt_id"`
	AttemptNumber int    `json:"attempt_number"`
	TaskID        string `json:"workflow_task_id"`
}

// preparedControl is the answer of an attempt's control and heartbeat
// routes.
type preparedControl struct {
	Active        bool      `json:"active"`
	Reason        string    `json:"reason"`
	Fenced        bool      `json:"fenced"`
	WorkflowLease time.Time `json:"workflow_lease_expires_at"`
	Scope         *struct {
		RequestID string `json:"request_id"`
	} `json:"cancellation_scope"`
	Request *struct {
		RequestID string `json:"request_id"`
	} `json:"cancellation_request"`
}

// preparedOutcome is the answer of an attempt's outcome route.
type preparedOutcome struct {
	Recorded  bool   `json:"recorded"`
	Reason    string `json:"reason"`
	EventType string `json:"event_type"`
	Released  bool   `json:"claim_released"`
}

type preparedCheckpointReceipt struct {
	Checkpointed bool   `json:"checkpointed"`
	TaskID       string `json:"task_id"`
	Start        int    `json:"start_sequence"`
	Refresh      string `json:"history_refresh_page_token"`
	Members      []struct {
		Sequence    int    `json:"sequence"`
		ExecutionID string `json:"activity_execution_id"`
	} `json:"local_activities"`
}

// preparedAttemptState is where an admitted attempt is.
type preparedAttemptState int

const (
	// attemptRunning: the callback runs.
	attemptRunning preparedAttemptState = iota
	// attemptReturned: the callback returned and its outcome waits.
	attemptReturned
	// attemptReporting: its outcome or its stop is on the way to the Server,
	// and that request's answer decides.
	attemptReporting
	// attemptStopping: a cancellation fenced the attempt, and the worker
	// waits for the callback to return before it acknowledges the stop.
	attemptStopping
	// attemptSettled: the outcome or stop is recorded, or the callback
	// was left behind under try_cancel.
	attemptSettled
)

// preparedAttempt is one admitted attempt and its callback.
type preparedAttempt struct {
	call    preparedCall
	receipt preparedReceipt
	route   string
	cancel  context.CancelCauseFunc
	beats   *preparedHeartbeats // nil before the callback runs
	state   preparedAttemptState
	// report is the outcome to record once the callback returned.
	report map[string]any
	// stopRequest is the cancellation request whose stop the worker
	// acknowledges once the callback returns.
	stopRequest string
}

func (attempt *preparedAttempt) missedHeartbeat() *ActivityProgress {
	if attempt.beats == nil || attempt.state != attemptRunning {
		return nil
	}
	return attempt.beats.missed.Load()
}

type preparedSignal struct {
	attempt *preparedAttempt
	reply   preparedControl
	err     error
}

type preparedReturn struct {
	attempt *preparedAttempt
	result  []byte
	err     error
}

// runPrepared does the next step of a prepared local intent and returns
// the refreshed history.
func (r *Registration) runPrepared(ctx context.Context, path string, claim *workflowClaim, history workflowHistoryPage,
	intent *preparedIntent, local *localActivities,
) (workflowHistoryPage, error) {
	if local == nil {
		return workflowHistoryPage{}, errors.New("a local activity needs a claimed workflow task")
	}
	switch {
	case len(intent.checkpoint) != 0:
		return r.checkpointScopePrefix(ctx, path, claim, history, &scopeIntent{start: intent.start, checkpoint: intent.checkpoint})
	case len(intent.group) != 0:
		return r.admitLocalGroup(ctx, path, claim, history, intent.groupStart, intent.group)
	}
	for _, call := range intent.calls {
		if call.recover {
			return r.recoverLocal(ctx, path, claim, history, call, local)
		}
	}
	return r.runLocalAttempts(ctx, path, claim, history, intent.calls, local)
}

func countLocalMembers(commands []workflowCommand) int {
	count := 0
	for _, command := range commands {
		if command.Type == preparedLocalGroupCommand {
			count++
		}
	}
	return count
}

// admitLocalGroup admits a Parallel group under the claim.
func (r *Registration) admitLocalGroup(ctx context.Context, path string, claim *workflowClaim, history workflowHistoryPage,
	start int, commands []workflowCommand,
) (workflowHistoryPage, error) {
	commands = append([]workflowCommand{}, commands...)
	if err := r.prepareWorkflowCommands(commands); err != nil {
		return workflowHistoryPage{}, err
	}
	if err := r.storeWorkflowPayloads(ctx, claim, commands, true); err != nil {
		return workflowHistoryPage{}, err
	}
	id, err := checkpointID(claim, start, commands)
	if err != nil {
		return workflowHistoryPage{}, err
	}
	body := struct {
		workflowFence
		ID       string            `json:"checkpoint_id"`
		Start    int               `json:"start_sequence"`
		Commands []workflowCommand `json:"commands"`
	}{claim.workflowFence, id, start, commands}
	var receipt preparedCheckpointReceipt
	const operation = "admit local activity group"
	if err := r.checkpoint(ctx, claim, operation, path+"/local-activities/checkpoint-group", body, &receipt); err != nil {
		return workflowHistoryPage{}, err
	}
	if !receipt.Checkpointed || receipt.TaskID != claim.TaskID || receipt.Start != start || len(receipt.Members) != countLocalMembers(commands) {
		return workflowHistoryPage{}, fmt.Errorf("%s receipt does not match the request", operation)
	}
	return r.refreshPrepared(ctx, path, claim, history, receipt.Refresh)
}

func (r *Registration) refreshPrepared(ctx context.Context, path string, claim *workflowClaim, history workflowHistoryPage,
	token string,
) (workflowHistoryPage, error) {
	if token == "" {
		token = "MA=="
	}
	refreshed, err := r.refreshCancellationHistory(ctx, path, claim, history, token)
	var refusal *transport.Error
	if errors.As(err, &refusal) && refusal.StatusCode == http.StatusConflict {
		return workflowHistoryPage{}, errors.Join(errLocalClaimLost, err)
	}
	return refreshed, err
}

// recoverLocal records the end of an attempt that a lost claim left
// running. Native retries it when attempts remain.
func (r *Registration) recoverLocal(ctx context.Context, path string, claim *workflowClaim, history workflowHistoryPage,
	call preparedCall, local *localActivities,
) (workflowHistoryPage, error) {
	body := struct {
		workflowFence
		Sequence   int             `json:"sequence"`
		Descriptor workflowCommand `json:"descriptor"`
	}{claim.workflowFence, call.sequence, call.descriptor}
	for {
		var receipt struct {
			Recovered bool   `json:"recovered"`
			Released  bool   `json:"claim_released"`
			EventType string `json:"event_type"`
		}
		err := r.http.Request(ctx, "recover local activity", http.MethodPost, path+"/local-activities/recover",
			protocolHeader, protocolVersion, body, &receipt)
		var refusal *transport.Error
		if errors.As(err, &refusal) && refusal.Code == "local_activity_previous_attempt_live" {
			// The interrupted attempt's lease has not run out yet.
			if err := local.waitRenewing(2 * localLeaseRenewal); err != nil {
				return workflowHistoryPage{}, err
			}
			continue
		}
		if errors.As(err, &refusal) && refusal.Code == "local_activity_previous_attempt_unresolved" {
			// Native's deadline enforcement closed the attempt first. The
			// timeout it records opens the next workflow task.
			return workflowHistoryPage{}, errPreparedWaiting
		}
		if err != nil {
			return workflowHistoryPage{}, err
		}
		if !receipt.Recovered {
			return workflowHistoryPage{}, errors.New("local activity recovery receipt does not match the request")
		}
		if receipt.Released {
			return workflowHistoryPage{}, errPreparedReleased
		}
		return r.refreshPrepared(ctx, path, claim, history, "")
	}
}

// waitRenewing sleeps for delay and renews the workflow task's lease.
func (local *localActivities) waitRenewing(delay time.Duration) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-timer.C:
	case <-local.ctx.Done():
		return errLocalClaimLost
	}
	if err := local.renew(local.ctx); err != nil || local.request == nil {
		return err
	}
	return errLocalCancelled
}

// prepareAttempt admits the next attempt of call.
func (r *Registration) prepareAttempt(ctx context.Context, path string, claim *workflowClaim, call preparedCall) (*preparedAttempt, error) {
	body := struct {
		workflowFence
		Sequence   int             `json:"sequence"`
		AttemptID  string          `json:"worker_attempt_id"`
		Descriptor workflowCommand `json:"descriptor"`
	}{claim.workflowFence, call.sequence, localAttemptID(claim.TaskID, claim.Attempt, call.sequence, call.attempt), call.descriptor}
	var receipt preparedReceipt
	if err := r.http.Request(ctx, "prepare local activity", http.MethodPost, path+"/local-activities/prepare",
		protocolHeader, protocolVersion, body, &receipt); err != nil {
		return nil, err
	}
	if !receipt.Prepared || receipt.AttemptID == "" || receipt.ExecutionID == "" || receipt.TaskID != claim.TaskID {
		return nil, errors.New("local activity preparation receipt does not match the request")
	}
	return &preparedAttempt{
		call: call, receipt: receipt, route: path + "/local-activities/" + url.PathEscape(receipt.AttemptID),
	}, nil
}

// runLocalAttempts admits the calls' next attempts one after the other, runs
// their callbacks together, and records their outcomes. Each callback starts
// once its own attempt is admitted, because the attempt's time limit runs from
// then. A final outcome is recorded at once. Any other waits until no sibling
// runs, because Native releases the claim when it schedules a retry.
func (r *Registration) runLocalAttempts(ctx context.Context, path string, claim *workflowClaim, history workflowHistoryPage,
	calls []preparedCall, local *localActivities,
) (workflowHistoryPage, error) {
	// The renewals below begin anew with each call, so many short attempts in
	// a row would outlast the lease.
	if err := local.renewIfDue(); err != nil {
		return workflowHistoryPage{}, err
	}
	if local.request != nil {
		return workflowHistoryPage{}, errLocalCancelled
	}
	asks, stop := context.WithCancel(ctx)
	defer stop()
	signals, returns := make(chan preparedSignal, 4*len(calls)), make(chan preparedReturn, len(calls))
	supervisor := preparedSupervisor{
		r: r, ctx: ctx, path: path, claim: claim, local: local, calls: calls,
		asks: asks, signals: signals, returns: returns, answers: make(chan func()),
	}
	defer func() {
		for _, attempt := range supervisor.attempts {
			attempt.cancel(errLocalAttemptClosed)
		}
	}()
	supervisor.admit()
	renewal := time.NewTicker(localLeaseRenewal)
	defer renewal.Stop()
	for !supervisor.done() {
		select {
		case returned := <-returns:
			supervisor.returned(returned)
		case signal := <-signals:
			supervisor.observe(signal.attempt, signal.reply, signal.err)
		case <-renewal.C:
			supervisor.control()
		case answered := <-supervisor.answers:
			answered()
		case <-ctx.Done():
			return workflowHistoryPage{}, errLocalClaimLost
		}
		if supervisor.err == nil {
			supervisor.flush()
		}
		if supervisor.err != nil && !supervisor.reporting() {
			return workflowHistoryPage{}, supervisor.err
		}
	}
	if len(supervisor.attempts) == 0 && supervisor.refused != nil {
		return workflowHistoryPage{}, supervisor.refused
	}
	if supervisor.waiting && !supervisor.runCancelled {
		return workflowHistoryPage{}, errPreparedWaiting
	}
	// When the run's cancellation stopped the attempts, the refreshed history
	// has its request, and the claim goes on as a cancellation claim. Calls
	// behind a refused one are asked for again if the workflow still wants them.
	return r.refreshPrepared(ctx, path, claim, history, "")
}

// admit asks for the next call's attempt.
func (s *preparedSupervisor) admit() {
	if len(s.calls) == 0 || s.err != nil {
		return
	}
	call := s.calls[0]
	s.beside(func() func() {
		attempt, err := s.r.prepareAttempt(s.asks, s.path, s.claim, call)
		for s.asks.Err() == nil && s.r.unanswered(err) {
			// The Server answers the same request the same way, and the
			// callbacks that run already go on.
			select {
			case <-time.After(localLeaseRenewal):
			case <-s.asks.Done():
			}
			attempt, err = s.r.prepareAttempt(s.asks, s.path, s.claim, call)
		}
		return func() {
			s.calls = s.calls[1:]
			s.admitted(attempt, err)
			s.admit()
		}
	})
}

// admitted starts the admitted attempt's callback. After a refusal nothing else
// starts, and the callbacks that run say with their own answers what it means
// for them.
func (s *preparedSupervisor) admitted(attempt *preparedAttempt, err error) {
	var refusal *transport.Error
	switch errors.As(err, &refusal); {
	case s.err != nil: // The attempts end, and this one doesn't begin.
	case err == nil:
		s.attempts = append(s.attempts, attempt)
		if s.runCancelled {
			// The cancellation came after the admission. The attempt is
			// acknowledged like a stopped one, without its callback.
			attempt.cancel = func(error) {}
			s.returns <- preparedReturn{attempt: attempt, err: ErrActivityCancelled}
			return
		}
		s.r.startPreparedCallback(s.ctx, s.claim, attempt, s.signals, s.returns)
	case refusal != nil && refusal.Code == "local_activity_retry_not_due":
		s.waiting = true
	default:
		if refusal != nil && refusal.Code == "cancellation_requested" {
			// The run's cancellation reaches it through a new claim.
			err = errors.Join(errLocalClaimLost, err)
		}
		s.calls, s.refused = nil, err
		s.control()
	}
}

// startPreparedCallback runs an admitted attempt's callback.
func (r *Registration) startPreparedCallback(parent context.Context, claim *workflowClaim, attempt *preparedAttempt,
	signals chan<- preparedSignal, returns chan<- preparedReturn,
) {
	name := attempt.call.descriptor.ActivityType
	handler, registered := r.activities[name]
	ctx, cancel := context.WithCancelCause(parent)
	attempt.cancel = cancel
	if !registered {
		returns <- preparedReturn{attempt: attempt, err: &dw.ApplicationError{
			Type: "ActivityNotRegistered", Message: "The activity type is not registered", NonRetryable: true,
		}}
		return
	}
	arguments, err := json.Marshal(attempt.call.descriptor.Arguments)
	if err != nil {
		returns <- preparedReturn{attempt: attempt, err: err}
		return
	}
	activity := &activityClaim{
		TaskID: claim.TaskID, ExecutionID: attempt.receipt.ExecutionID, AttemptID: attempt.receipt.AttemptID,
		AttemptNumber: attempt.receipt.AttemptNumber, LeaseOwner: r.workerID, RunID: claim.RunID, WorkflowType: claim.Type,
		Type: name, PayloadCodec: "avro", Arguments: arguments, traceParent: claim.traceParent,
	}
	info := r.activityAttemptInfo(activity)
	ctx = withActivityLogger(ctx, r.logger, activity)
	ctx = context.WithValue(ctx, activityInfoKey{}, info.ActivityInfo)
	beats := &preparedHeartbeats{
		r: r, route: attempt.route, fence: claim.workflowFence, attempt: attempt, closed: ctx.Done(), signals: signals,
		maxBytes: r.payloadLimits.payload(),
	}
	attempt.beats = beats
	ctx = context.WithValue(ctx, activityHeartbeatKey{}, activityHeartbeats{activity: ctx, prepared: beats, maxBytes: r.payloadLimits.payload()})
	go func() {
		result, err := invokeActivity(ctx, handler, activity, r.payloadReader(), r.interceptors, info)
		returns <- preparedReturn{attempt: attempt, result: result, err: err}
	}()
}

// preparedHeartbeats records a prepared attempt's heartbeats on the Server
// as they happen.
type preparedHeartbeats struct {
	r        *Registration
	route    string
	fence    workflowFence
	attempt  *preparedAttempt
	closed   <-chan struct{}
	signals  chan<- preparedSignal
	maxBytes int
	missed   atomic.Pointer[ActivityProgress]
}

func (beats *preparedHeartbeats) record(ctx context.Context, progress ActivityProgress) error {
	if len(progress.Details) > beats.maxBytes || len(progress.Message) > beats.maxBytes || len(progress.Unit) > beats.maxBytes {
		return heartbeatTooLarge(ErrActivityHeartbeatTooLarge.Error(), beats.maxBytes)
	}
	if ctx.Err() == nil && beats.missed.Load() != nil {
		beats.missed.Store(&progress)
		return nil
	}
	reply, err := beats.send(ctx, progress)
	if ctx.Err() == nil && beats.r.unanswered(err) {
		beats.missed.CompareAndSwap(nil, &progress)
		return nil
	}
	if err == nil && reply.Active {
		select {
		case beats.signals <- preparedSignal{attempt: beats.attempt, reply: reply}:
		default:
		}
		return nil
	}
	select {
	case beats.signals <- preparedSignal{attempt: beats.attempt, reply: reply, err: err}:
	case <-beats.closed: // Nobody listens any more, also if ctx isn't the attempt's own.
	case <-ctx.Done():
	}
	if err != nil {
		return err
	}
	return fmt.Errorf("%w: %s", errLocalAttemptClosed, reply.Reason)
}

func (beats *preparedHeartbeats) send(ctx context.Context, progress ActivityProgress) (preparedControl, error) {
	request, cancel := context.WithTimeout(ctx, heartbeatWait)
	defer cancel()
	body := struct {
		workflowFence
		Progress ActivityProgress `json:"progress"`
	}{beats.fence, progress}
	var reply preparedControl
	err := beats.r.http.Request(request, "heartbeat local activity", http.MethodPost, beats.route+"/heartbeat",
		protocolHeader, protocolVersion, body, &reply)
	return reply, err
}

// preparedSupervisor tracks the admitted attempts of one claim.
type preparedSupervisor struct {
	r     *Registration
	ctx   context.Context
	path  string
	claim *workflowClaim
	local *localActivities
	// calls are those whose attempts aren't admitted yet. The first one's
	// request is under way.
	calls    []preparedCall
	attempts []*preparedAttempt
	// waiting records that the next attempt of a call isn't due yet, and
	// refused why the Server admitted no more.
	waiting bool
	refused error
	// asking are the attempts that a renewal still has to go through. The first
	// one's request is under way.
	asking  []*preparedAttempt
	asks    context.Context
	signals chan<- preparedSignal
	returns chan<- preparedReturn
	// answers are what the supervisor does with the answers of requests.
	answers chan func()
	// runCancelled records that the run's cancellation fenced an attempt.
	runCancelled bool
	err          error
}

func (s *preparedSupervisor) done() bool {
	return len(s.calls) == 0 && !slices.ContainsFunc(s.attempts, func(attempt *preparedAttempt) bool { return attempt.state != attemptSettled })
}

// beside runs a request beside the callbacks and the other requests, because an
// answer can take longer than the time that an attempt has left. The supervisor
// then does what request returns.
func (s *preparedSupervisor) beside(request func() func()) {
	go func() {
		answered := request()
		select {
		case s.answers <- answered:
		case <-s.asks.Done():
		}
	}()
}

// control renews the claim through each attempt that is still open, with one
// request at a time.
func (s *preparedSupervisor) control() {
	if len(s.asking) == 0 {
		s.asking = s.attempts
		s.ask()
	}
}

// ask sends the renewal's next request.
func (s *preparedSupervisor) ask() {
	for len(s.asking) > 0 && (s.asking[0].state == attemptSettled || s.asking[0].state == attemptReporting) {
		s.asking = s.asking[1:]
	}
	if len(s.asking) == 0 || s.err != nil {
		return
	}
	attempt := s.asking[0]
	progress := attempt.missedHeartbeat()
	s.beside(func() func() {
		reply, err := s.renew(attempt, progress)
		return func() {
			s.asking = s.asking[1:]
			s.observe(attempt, reply, err)
			s.ask()
		}
	})
}

// renew renews the claim through attempt, and first repeats its heartbeat that
// got no answer, if any.
func (s *preparedSupervisor) renew(attempt *preparedAttempt, progress *ActivityProgress) (preparedControl, error) {
	if progress != nil {
		if reply, err := attempt.beats.send(s.asks, *progress); !s.r.unanswered(err) {
			attempt.beats.missed.CompareAndSwap(progress, nil)
			if err != nil || !reply.Active {
				return reply, err
			}
			select {
			case s.signals <- preparedSignal{attempt: attempt, reply: reply}:
			case <-s.asks.Done():
			}
		}
	}
	return s.controlAttempt(s.asks, attempt)
}

func (s *preparedSupervisor) controlAttempt(ctx context.Context, attempt *preparedAttempt) (preparedControl, error) {
	body := struct {
		workflowFence
		Renew bool `json:"renew_lease"`
	}{s.claim.workflowFence, true}
	var reply preparedControl
	err := s.r.http.Request(ctx, "control local activity", http.MethodPost, attempt.route+"/control",
		protocolHeader, protocolVersion, body, &reply)
	return reply, err
}

// observe applies a control or heartbeat answer.
func (s *preparedSupervisor) observe(attempt *preparedAttempt, reply preparedControl, err error) {
	if attempt.state == attemptSettled {
		return
	}
	if err != nil && (transientReportFailure(err) || s.r.ridesOutRefusal(err)) {
		return // The lease still runs, and the next renewal tries again.
	}
	var refusal *transport.Error
	if err != nil && errors.As(err, &refusal) && refusal.StatusCode != 0 && refusal.Code != "" {
		reply = preparedControl{Reason: refusal.Code}
	} else if err != nil {
		// A transport failure leaves the lease to the next renewal.
		return
	}
	if reply.Active {
		if !reply.WorkflowLease.IsZero() {
			s.local.lease.extend(reply.WorkflowLease)
		}
		return
	}
	if attempt.state == attemptReporting {
		return // The report's own answer says the same.
	}
	switch {
	case reply.Fenced && reply.Scope != nil && reply.Scope.RequestID != "":
		// The attempt's scope was cancelled. Under try_cancel the scope's
		// delivery does not wait for the callback.
		if attempt.state == attemptRunning {
			attempt.cancel(ErrActivityCancelled)
		}
		if attempt.call.descriptor.CancellationPolicy == "wait_cancellation_completed" {
			attempt.stopRequest = reply.Scope.RequestID
			s.stopWhenReturned(attempt)
			return
		}
		attempt.state = attemptSettled
	case reply.Request != nil && reply.Request.RequestID != "":
		// The run's cancellation fenced the attempt.
		s.runCancelled = true
		if attempt.state == attemptRunning {
			attempt.cancel(ErrActivityCancelled)
		}
		attempt.stopRequest = reply.Request.RequestID
		s.stopWhenReturned(attempt)
	case reply.Reason == "local_activity_deadline_expired" || reply.Reason == "local_activity_heartbeat_timeout":
		// Native records the timeout with the report.
		if attempt.state == attemptRunning {
			attempt.cancel(errors.New("local activity exceeded its timeout"))
			attempt.state, attempt.report = attemptReturned, map[string]any{"outcome": "timed_out"}
		}
	case reply.Reason == attemptAlreadyEnded:
		s.endedByTheServer(attempt)
	default:
		s.fail(errors.Join(errLocalClaimLost, fmt.Errorf("local activity attempt stopped: %s", reply.Reason)))
	}
}

// attemptAlreadyEnded refuses a request for an attempt that isn't running.
const attemptAlreadyEnded = "stale_activity_attempt"

// endedByTheServer settles an attempt whose end history has already, for
// example its time limit. The others go on. If the claim is lost, too, the
// next answer for them or for the history says so.
func (s *preparedSupervisor) endedByTheServer(attempt *preparedAttempt) {
	attempt.cancel(errLocalAttemptClosed)
	attempt.state = attemptSettled
}

func (s *preparedSupervisor) stopWhenReturned(attempt *preparedAttempt) {
	switch attempt.state {
	case attemptRunning:
		attempt.state = attemptStopping
	case attemptReturned:
		attempt.report = nil
		s.acknowledge(attempt)
	}
}

// returned handles a callback that returned.
func (s *preparedSupervisor) returned(returned preparedReturn) {
	attempt := returned.attempt
	switch attempt.state {
	case attemptRunning:
		attempt.state, attempt.report = attemptReturned, localReport(s.r.logger, returned.result, returned.err, s.r.payloadCodec.DecodeOptions)
	case attemptStopping:
		s.acknowledge(attempt)
	}
}

// acknowledge records that a fenced callback returned.
func (s *preparedSupervisor) acknowledge(attempt *preparedAttempt) {
	attempt.state = attemptReporting
	body := struct {
		workflowFence
		RequestID string `json:"request_id"`
	}{s.claim.workflowFence, attempt.stopRequest}
	s.beside(func() func() {
		var receipt struct {
			Acknowledged bool `json:"acknowledged"`
		}
		err := s.r.http.Request(s.ctx, "acknowledge local activity cancellation", http.MethodPost, attempt.route+"/acknowledge-cancellation",
			protocolHeader, protocolVersion, body, &receipt)
		if err == nil && !receipt.Acknowledged {
			err = errors.New("local activity cancellation acknowledgement does not match the request")
		}
		return func() {
			attempt.state = attemptSettled
			s.fail(err)
		}
	})
}

// fail keeps the first error.
func (s *preparedSupervisor) fail(err error) {
	if s.err == nil {
		s.err = err
	}
}

// flush records the outcomes that are ready: a final one at once and beside
// the others, because its time limit still runs. One that may schedule a retry
// waits until every call has its attempt and every other one is settled, and
// then they go one by one: a
// retry releases the claim, and an outcome left unrecorded is later recovered
// as an interrupted attempt and retried.
func (s *preparedSupervisor) flush() {
	var last *preparedAttempt
	open := len(s.calls) != 0
	for _, attempt := range s.attempts {
		switch {
		case attempt.state == attemptSettled:
		case attempt.state != attemptReturned:
			open = true
		case attempt.final():
			s.recordOutcome(attempt)
			open = true
		case last == nil:
			last = attempt
		}
	}
	if last != nil && !open {
		s.recordOutcome(last)
	}
}

// reporting reports whether a request with an outcome or a stop is under way.
func (s *preparedSupervisor) reporting() bool {
	return slices.ContainsFunc(s.attempts, func(attempt *preparedAttempt) bool { return attempt.state == attemptReporting })
}

// final reports whether the attempt's outcome schedules no retry.
func (attempt *preparedAttempt) final() bool {
	if attempt.report["outcome"] != "failed" {
		return attempt.report["outcome"] == "completed"
	}
	policy := attempt.call.descriptor.RetryPolicy
	kind, _ := attempt.report["exception_type"].(string)
	return attempt.report["non_retryable"] == true || policy == nil || attempt.receipt.AttemptNumber >= policy.MaxAttempts ||
		slices.Contains(policy.NonRetryableErrorTypes, kind)
}

func (s *preparedSupervisor) recordOutcome(attempt *preparedAttempt) {
	attempt.state = attemptReporting
	body := struct {
		workflowFence
		Report map[string]any `json:"report"`
	}{s.claim.workflowFence, attempt.report}
	attrs := (&claimedTask{workflow: s.claim}).attrs()
	s.beside(func() func() {
		var receipt preparedOutcome
		err := s.r.deliverReport(s.ctx, "record local activity outcome", attrs, func(ctx context.Context, _ bool) error {
			return s.r.http.Request(ctx, "record local activity outcome", http.MethodPost, attempt.route+"/outcome",
				protocolHeader, protocolVersion, body, &receipt)
		})
		var refusal *transport.Error
		if errors.As(err, &refusal) && (refusal.Code == "cancellation_requested" || strings.HasPrefix(refusal.Code, "cancellation_scope_")) {
			// A cancellation fenced the attempt first. Its control answer
			// names the request whose stop the worker acknowledges.
			reply, err := s.controlAttempt(s.ctx, attempt)
			return func() {
				attempt.state = attemptReturned
				s.observe(attempt, reply, err)
				if attempt.state == attemptReturned {
					s.fail(errors.Join(errLocalClaimLost, refusal))
				}
			}
		}
		return func() { s.recorded(attempt, receipt, err) }
	})
}

// recorded applies the answer to an outcome.
func (s *preparedSupervisor) recorded(attempt *preparedAttempt, receipt preparedOutcome, err error) {
	attempt.state = attemptReturned
	var refusal *transport.Error
	switch {
	case errors.As(err, &refusal) && refusal.StatusCode == http.StatusRequestEntityTooLarge && attempt.report["outcome"] == "completed":
		// flush records the failure. The Server takes no reference here, so
		// storage wouldn't help.
		size := len(attempt.report["result"].(avroEnvelope).Blob)
		attempt.report = localReport(s.r.logger, nil, activityResultTooLarge(&workflowPayloadTooLarge{
			part: "the activity's result", bytes: size, limit: s.r.payloadLimits.payload(),
		}), s.r.payloadCodec.DecodeOptions)
	case errors.As(err, &refusal) && refusal.Code == attemptAlreadyEnded:
		s.endedByTheServer(attempt)
	case err != nil:
		// The outcome may be recorded. The next claim recovers the attempt.
		s.fail(errors.Join(errLocalClaimLost, err))
	case !receipt.Recorded:
		s.fail(errors.Join(errLocalClaimLost, fmt.Errorf("local activity outcome was not recorded: %s", receipt.Reason)))
	default:
		attempt.state = attemptSettled
		if receipt.Released {
			s.fail(errPreparedReleased)
		}
	}
}

// localReport is the outcome report of a callback's return.
func localReport(logger *slog.Logger, result []byte, failed error, decode avro.DecodeOptions) map[string]any {
	if failed == nil {
		if _, err := decode.DecodeValue(result); err != nil {
			failed = &dw.ApplicationError{Type: "ActivityCodecError", Message: err.Error(), NonRetryable: true}
		} else {
			return map[string]any{
				"outcome": "completed",
				"result":  avroEnvelope{Codec: "avro", Blob: base64.StdEncoding.EncodeToString(result)},
			}
		}
	}
	app, _, _ := classifyActivityFailure(logger, decode, failed)
	message := boundedHandlerText(app.Message, localMessageBytes)
	if strings.TrimSpace(message) == "" {
		message = "Go local activity failed"
	}
	report := map[string]any{"outcome": "failed", "message": message, "non_retryable": app.NonRetryable}
	if kind := boundedHandlerText(strings.TrimSpace(app.Type), 255); kind != "" {
		report["exception_type"] = kind
	}
	return report
}
