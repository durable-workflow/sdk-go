package worker

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/internal/framelimit"
	"go.durable-workflow.com/sdk/internal/workflowcontext"
	"go.durable-workflow.com/sdk/worker/internal/failure"
)

// localActivityCommand records a local activity the worker already ran
// (Native local_activities contract, worker protocol 1.18 and newer).
const localActivityCommand = "record_local_activity"

const (
	// maxLocalHeartbeats is the Server's limit on heartbeat reports in one
	// record_local_activity command, across its attempts.
	maxLocalHeartbeats = 1000
	// maxLocalFailureDetailsBytes is the failure_details version 1 limit.
	maxLocalFailureDetailsBytes = 64 << 10
	// localMessageBytes bounds an attempt's failure message.
	localMessageBytes = 4096
)

// localLeaseRenewal is how often a running local activity renews its
// workflow task's lease. Tests shorten it.
var localLeaseRenewal = time.Second

// errLocalClaimLost ends a workflow task whose claim ended while a local
// activity ran. The worker reports nothing: the Server's repair reclaims the
// task, which runs the activity again.
var errLocalClaimLost = errors.New("the workflow task claim ended while a local activity ran")

// errLocalCancelled says that the run's cancellation arrived before a local
// activity had an outcome. The claim goes on as a cancellation claim, which
// delivers the cancellation there.
var errLocalCancelled = errors.New("the run was cancelled before the local activity ended")

var errLocalAttemptClosed = errors.New("local activity attempt is closed")

// localActivityFields are the record_local_activity members no other
// command uses. The failure message, type and retry decision use the
// update command's members of the same names.
type localActivityFields struct {
	Outcome        string               `json:"outcome,omitempty"`
	TimeoutKind    string               `json:"timeout_kind,omitempty"`
	Attempts       []localAttemptReport `json:"attempts,omitempty"`
	FailureDetails *failure.Details     `json:"failure_details,omitempty"`
}

// localAttemptReport is one attempt of a local activity, in the order the
// worker ran them.
type localAttemptReport struct {
	AttemptID      string           `json:"attempt_id"`
	AttemptNumber  int              `json:"attempt_number"`
	Outcome        string           `json:"outcome"`
	DurationMS     int64            `json:"duration_ms"`
	Message        string           `json:"message,omitempty"`
	ExceptionType  string           `json:"exception_type,omitempty"`
	NonRetryable   *bool            `json:"non_retryable,omitempty"`
	TimeoutKind    string           `json:"timeout_kind,omitempty"`
	RetryReason    string           `json:"retry_reason,omitempty"`
	BackoffSeconds *int64           `json:"backoff_seconds,omitempty"`
	Heartbeats     []localHeartbeat `json:"heartbeats"`
}

type localHeartbeat struct {
	ElapsedMS int64           `json:"elapsed_ms"`
	Details   json.RawMessage `json:"details,omitempty"`
}

// localHeartbeats collects one attempt's heartbeats. The attempt's
// callback records them through RecordActivityHeartbeat.
type localHeartbeats struct {
	mu      sync.Mutex
	active  bool
	started time.Time
	last    time.Time
	reports []localHeartbeat
	// capacity is what is left of maxLocalHeartbeats. After that, the newest
	// heartbeat takes the place of the attempt's last one.
	capacity int
	maxBytes int
	// room is what is left of total, for the heartbeats of all attempts.
	room, total int
}

func (beats *localHeartbeats) record(progress ActivityProgress) error {
	details, err := json.Marshal(progress)
	if err != nil {
		return err
	}
	if len(details) > beats.maxBytes {
		return heartbeatTooLarge(ErrActivityHeartbeatTooLarge.Error(), beats.maxBytes)
	}
	beats.mu.Lock()
	defer beats.mu.Unlock()
	if !beats.active {
		return errLocalAttemptClosed
	}
	now := time.Now()
	kept, room := beats.reports, beats.room
	if len(kept) >= beats.capacity {
		if len(kept) == 0 { // Earlier attempts had them all.
			beats.last = now
			return nil
		}
		kept, room = kept[:len(kept)-1], room+len(kept[len(kept)-1].Details)
	}
	if len(details) > room {
		return heartbeatTooLarge("all heartbeats of the local activity together exceed the limit", beats.total)
	}
	beats.room = room - len(details)
	beats.reports = append(kept, localHeartbeat{ElapsedMS: now.Sub(beats.started).Milliseconds(), Details: details})
	beats.last = now
	return nil
}

func (beats *localHeartbeats) lastBeat() time.Time {
	beats.mu.Lock()
	defer beats.mu.Unlock()
	return beats.last
}

// close ends the attempt. A callback still running after its attempt timed
// out records nothing more.
func (beats *localHeartbeats) close() []localHeartbeat {
	beats.mu.Lock()
	defer beats.mu.Unlock()
	beats.active = false
	reports := beats.reports
	if reports == nil {
		reports = []localHeartbeat{}
	}
	return reports
}

// workflowLease cancels a workflow task's context when its lease expires.
// A renewal moves the expiry.
type workflowLease struct {
	task context.Context
	mu   sync.Mutex
	// timer ends the task when the lease expires.
	timer *time.Timer
	// until is the lease's end by this machine's clock, server by the
	// Server's. The two clocks can differ by any amount.
	until, server time.Time
}

var errWorkflowLeaseExpired = errors.New("workflow task lease expired")

// newWorkflowLease starts the lease that ends at expires and arrived just now in
// an answer from serverTime, both by the Server's clock.
func newWorkflowLease(parent context.Context, expires, serverTime time.Time) (context.Context, *workflowLease, context.CancelFunc) {
	ctx, cancel := context.WithCancelCause(parent)
	left := expires.Sub(serverTime)
	lease := &workflowLease{task: ctx, until: time.Now().Add(left), server: expires}
	lease.timer = time.AfterFunc(left, func() {
		lease.mu.Lock()
		defer lease.mu.Unlock()
		cancel(errWorkflowLeaseExpired)
	})
	return ctx, lease, func() {
		lease.timer.Stop()
		cancel(context.Canceled)
	}
}

// extend reports whether the worker still has the task. Workflow code that goes
// on after the worker gave the task up can't get it back with a late renewal.
// expires is by the Server's clock.
func (lease *workflowLease) extend(expires time.Time) bool {
	lease.mu.Lock()
	defer lease.mu.Unlock()
	if lease.task.Err() != nil {
		return false
	}
	// The answer to a renewal doesn't name the Server's time.
	lease.until, lease.server = lease.until.Add(expires.Sub(lease.server)), expires
	lease.timer.Reset(time.Until(lease.until))
	return true
}

// end is when the lease expires, by this machine's clock.
func (lease *workflowLease) end() time.Time {
	lease.mu.Lock()
	defer lease.mu.Unlock()
	return lease.until
}

// localActivities runs the local activities of one claimed workflow task.
// localRunner runs a local activity at the replay frontier and returns its
// record_local_activity command. index is the command's position in the
// task's prefix.
type localRunner interface {
	run(name, arguments string, options workflowcontext.ActivityOptions, index int) (localOutcome, error)
}

type localActivities struct {
	registration *Registration
	ctx          context.Context
	lease        *workflowLease
	claim        *workflowClaim
	path         string
	// request is the run's cancellation that arrived during this claim.
	request json.RawMessage
	// asked is when renewIfDue last renewed the lease.
	asked time.Time
}

type localOutcome struct {
	command workflowCommand
	result  avro.Value
	failure *dw.ActivityError
}

// renew renews the workflow task's lease. A refused renewal ends the claim. One
// that got no answer, or that the Server couldn't take just then, doesn't: the
// lease still runs, and local.ctx ends with it. A cancellation request that the
// claim did not carry is noted.
func (local *localActivities) renew(ctx context.Context) error {
	if err := local.ctx.Err(); err != nil {
		return errLocalClaimLost
	}
	r := local.registration
	var response struct {
		LeaseExpires time.Time       `json:"lease_expires_at"`
		Renewed      bool            `json:"renewed"`
		Cancellation json.RawMessage `json:"cancellation_request"`
	}
	request, cancel := context.WithTimeout(ctx, stoppingRequestBudget)
	defer cancel()
	err := r.http.Request(request, "heartbeat workflow task", http.MethodPost, local.path+"/heartbeat",
		protocolHeader, protocolVersion, local.claim.workflowFence, &response)
	if err != nil && local.ctx.Err() == nil && (ctx.Err() != nil || transientReportFailure(err) || r.ridesOutRefusal(err)) {
		return nil
	}
	if err != nil || !response.Renewed || response.LeaseExpires.IsZero() {
		return errors.Join(errLocalClaimLost, err)
	}
	if requested := len(response.Cancellation) != 0 && string(response.Cancellation) != "null"; requested &&
		(len(local.claim.Cancellation) == 0 || string(local.claim.Cancellation) == "null") {
		local.request = response.Cancellation
	}
	if !local.lease.extend(response.LeaseExpires) {
		return errLocalClaimLost
	}
	if !time.Now().Before(local.lease.end()) {
		// The worker stood still after the answer. Another one may have the task by now.
		return errors.Join(errLocalClaimLost, errWorkflowLeaseExpired)
	}
	return nil
}

// renewIfDue renews the lease before a local activity's attempt, but at most
// once a second: many short activities don't cost a request each. After a long
// one it always asks, so that no other starts on a lost claim or in a cancelled
// run. Nothing asks after the last one: its outcome goes out at once, and the
// Server refuses it if the claim is lost.
func (local *localActivities) renewIfDue() error {
	if local.ctx.Err() != nil {
		return errLocalClaimLost
	}
	now := time.Now()
	if !local.asked.IsZero() && now.Sub(local.asked) < localLeaseRenewal {
		return nil
	}
	local.asked = now
	return local.renew(local.ctx)
}

// localAttemptID identifies an attempt the same way across a worker's
// retries of the same command, as Rust does.
func localAttemptID(taskID string, taskAttempt, index, number int) string {
	sum := sha256.Sum256([]byte(taskID + "\x00" + strconv.Itoa(taskAttempt) + "\x00" + strconv.Itoa(index) + "\x00" + strconv.Itoa(number)))
	return hex.EncodeToString(sum[:])
}

// localBackoff is the delay after attempt number, counted from one. Once
// attempts outnumber the list, its final entry repeats, as it does for
// remote activities. No list means no delay.
func localBackoff(policy *workflowcontext.ActivityRetryPolicy, number int) int64 {
	if policy == nil || len(policy.BackoffSeconds) == 0 {
		return 0
	}
	return policy.BackoffSeconds[min(number, len(policy.BackoffSeconds))-1]
}

// run executes every attempt of one local activity and returns its
// record_local_activity command and outcome. index is the command's
// position in the task's completion.
func (local *localActivities) run(name, arguments string, options workflowcontext.ActivityOptions, index int) (localOutcome, error) {
	r := local.registration
	handler, registered := r.activities[name]
	command := workflowCommand{
		Type: localActivityCommand, ActivityType: name,
		Arguments:        &avroEnvelope{Codec: "avro", Blob: arguments},
		ActivityTimeouts: options.ActivityTimeouts, RetryPolicy: options.RetryPolicy,
	}
	envelope, err := json.Marshal(avroEnvelope{Codec: "avro", Blob: arguments})
	if err != nil {
		return localOutcome{}, err
	}
	if len(arguments) > r.payloadLimits.payload() {
		// Stored before the code runs, or the activity couldn't be recorded
		// while the storage is away.
		store := r.workflowPayloadStore(local.claim)
		store.once = index > 0 // what the task did before is recorded first
		placed, err := store.place(local.ctx, "the input of local activity "+strconv.Quote(name), *command.Arguments)
		if err != nil {
			return localOutcome{}, err
		}
		command.Arguments = &placed
	}
	policy := options.RetryPolicy
	maxAttempts := 1
	if policy != nil {
		maxAttempts = policy.MaxAttempts
	}
	started := time.Now()
	var total time.Time
	if options.ScheduleToClose > 0 {
		total = started.Add(time.Duration(options.ScheduleToClose) * time.Second)
	}
	budget := r.payloadLimits.completion() / 2
	used, room := 0, budget
	for number := 1; ; number++ {
		if err := local.renewIfDue(); err != nil {
			return localOutcome{}, err
		}
		if local.request != nil {
			return localOutcome{}, errLocalCancelled
		}
		attemptStart := time.Now()
		beats := &localHeartbeats{
			active: true, started: attemptStart, last: attemptStart,
			capacity: maxLocalHeartbeats - used, maxBytes: r.payloadLimits.payload(), room: room, total: budget,
		}
		attemptID := localAttemptID(local.claim.TaskID, local.claim.Attempt, index, number)
		var result []byte
		var failed error
		var timeoutKind string
		switch {
		case !registered:
			failed = &dw.ApplicationError{
				Type: "ActivityNotRegistered", Message: "The activity type is not registered", NonRetryable: true,
			}
		case !total.IsZero() && !time.Now().Before(total):
			timeoutKind = "schedule_to_close"
		default:
			result, failed, timeoutKind, err = local.attempt(handler, name, envelope, options, number, attemptID, beats, total)
			if err != nil {
				return localOutcome{}, err
			}
			if local.request != nil && (errors.Is(failed, context.Canceled) || errors.Is(failed, ErrActivityCancelled)) {
				// It stopped because it was told to. Any other outcome is kept.
				return localOutcome{}, errLocalCancelled
			}
		}
		heartbeats := beats.close()
		used, room = used+len(heartbeats), beats.room
		report := localAttemptReport{
			AttemptID: attemptID, AttemptNumber: number,
			DurationMS: time.Since(attemptStart).Milliseconds(), Heartbeats: heartbeats,
		}
		if failed == nil && timeoutKind == "" {
			failed = r.checkLocalResult(local.ctx, result)
		}
		if failed == nil && timeoutKind == "" {
			value, err := r.payloadCodec.DecodeOptions.DecodeValue(result)
			if err == nil {
				report.Outcome = "completed"
				command.Attempts = append(command.Attempts, report)
				command.Outcome = "completed"
				command.Result = &avroEnvelope{Codec: "avro", Blob: base64.StdEncoding.EncodeToString(result)}
				return localOutcome{command: command, result: value}, nil
			}
			failed = &dw.ApplicationError{Type: "ActivityCodecError", Message: err.Error(), NonRetryable: true}
		}
		var app failure.Application
		if timeoutKind != "" {
			app = failure.Application{Type: "LocalActivityTimeout", Message: "local activity exceeded its " + strings.ReplaceAll(timeoutKind, "_", "-") + " timeout"}
		} else {
			app, _, _ = classifyActivityFailure(local.registration.logger, local.registration.payloadCodec.DecodeOptions, failed)
		}
		message := boundedHandlerText(app.Message, localMessageBytes)
		if strings.TrimSpace(message) == "" {
			message = "Go local activity failed"
		}
		nonRetryable := app.NonRetryable || (policy != nil && slices.Contains(policy.NonRetryableErrorTypes, app.Type))
		report.Outcome, report.Message, report.ExceptionType, report.NonRetryable = "failed", message, app.Type, &nonRetryable
		if timeoutKind != "" {
			report.Outcome, report.TimeoutKind = "timed_out", timeoutKind
		}
		if number < maxAttempts && !nonRetryable && timeoutKind != "schedule_to_close" {
			backoff := localBackoff(policy, number)
			report.RetryReason, report.BackoffSeconds = "failure", &backoff
			if timeoutKind != "" {
				report.RetryReason = "timeout"
			}
			command.Attempts = append(command.Attempts, report)
			if err := local.wait(time.Duration(backoff)*time.Second, total); err != nil {
				return localOutcome{}, err
			}
			continue
		}
		command.Attempts = append(command.Attempts, report)
		command.Outcome, command.TimeoutKind = report.Outcome, timeoutKind
		command.Message, command.ExceptionType, command.NonRetryable = message, app.Type, &nonRetryable
		activityErr := &dw.ActivityError{ActivityType: name, AttemptID: attemptID}
		if timeoutKind != "" {
			activityErr.TimeoutKind, activityErr.TimeoutMessage = dw.TimeoutKind(timeoutKind), message
		} else {
			cause := &dw.ApplicationError{Type: app.Type, Message: message, NonRetryable: nonRetryable}
			if details := app.Details; details != nil && details.Codec == "avro" && len(details.Blob) <= maxLocalFailureDetailsBytes {
				if value, err := local.registration.payloadCodec.DecodeOptions.DecodeBlob(details.Blob); err == nil {
					command.FailureDetails, cause.Details = details, value.Interface()
				}
			}
			activityErr.Cause = cause
		}
		return localOutcome{command: command, failure: activityErr}, nil
	}
}

// attempt runs one attempt's callback until it returns, a deadline passes,
// or the claim ends. A callback that outlives its deadline keeps running
// with a cancelled context; its result is discarded.
func (local *localActivities) attempt(handler registeredHandler[context.Context], name string, arguments json.RawMessage,
	options workflowcontext.ActivityOptions, number int, attemptID string, beats *localHeartbeats, total time.Time,
) (result []byte, failed error, timeoutKind string, err error) {
	r := local.registration
	ctx, cancel := context.WithCancelCause(local.ctx)
	defer cancel(errLocalAttemptClosed)
	claim := &activityClaim{
		TaskID: local.claim.TaskID, AttemptID: attemptID, AttemptNumber: number, LeaseOwner: r.workerID,
		WorkflowID: local.claim.WorkflowID, RunID: local.claim.RunID, WorkflowType: local.claim.Type, Type: name, PayloadCodec: "avro", Arguments: arguments,
		traceParent: local.claim.traceParent,
	}
	info := ActivityInfo{TaskID: claim.TaskID, AttemptID: attemptID, AttemptNumber: number, WorkflowID: claim.WorkflowID, RunID: claim.RunID, WorkerID: r.workerID}
	ctx = withActivityLogger(ctx, r.logger, claim)
	ctx = context.WithValue(ctx, activityInfoKey{}, info)
	ctx = context.WithValue(ctx, activityHeartbeatKey{}, activityHeartbeats{activity: ctx, local: beats, maxBytes: r.payloadLimits.payload()})
	attemptInfo := ActivityAttemptInfo{
		ActivityInfo: info, Namespace: r.http.Namespace(), TaskQueue: r.taskQueue, ActivityType: name,
		WorkflowType: claim.WorkflowType, TraceParent: claim.traceParent,
	}
	type outcome struct {
		result []byte
		err    error
		at     time.Time
	}
	done := make(chan outcome, 1)
	go func() {
		result, err := invokeActivity(ctx, handler, claim, r.payloadReader(), r.interceptors, attemptInfo)
		done <- outcome{result: result, err: err, at: time.Now()}
	}()
	var attemptDeadline time.Time
	if options.StartToClose > 0 {
		attemptDeadline = beats.started.Add(time.Duration(options.StartToClose) * time.Second)
	}
	due := func() (time.Time, string) {
		var heartbeatDeadline time.Time
		if options.Heartbeat > 0 {
			heartbeatDeadline = beats.lastBeat().Add(time.Duration(options.Heartbeat) * time.Second)
		}
		return earliestLocalDeadline(total, attemptDeadline, heartbeatDeadline)
	}
	expire := func(kind string) ([]byte, error, string, error) {
		cancel(errors.New("local activity exceeded its " + kind + " timeout"))
		return nil, nil, kind, nil
	}
	// The time at which the callback ended decides, not when the worker sees it.
	finish := func(finished outcome) ([]byte, error, string, error) {
		if deadline, kind := due(); !deadline.IsZero() && finished.at.After(deadline) {
			return expire(kind)
		}
		return finished.result, finished.err, "", nil
	}
	// A renewal runs beside the callback, because its answer can take longer than
	// the time that is left. The attempt's end drops it.
	var renewed chan error
	renewing, drop := context.WithCancel(local.ctx)
	defer func() {
		drop()
		if renewed != nil {
			<-renewed
		}
	}()
	renewal := time.NewTicker(localLeaseRenewal)
	defer renewal.Stop()
	for {
		var expired <-chan time.Time
		var timer *time.Timer
		if deadline, _ := due(); !deadline.IsZero() {
			timer = time.NewTimer(time.Until(deadline))
			expired = timer.C
		}
		select {
		case finished := <-done:
			stopTimer(timer)
			return finish(finished)
		case <-expired:
			select {
			case finished := <-done:
				return finish(finished)
			default:
			}
			deadline, kind := due()
			if deadline.After(time.Now()) {
				continue // A heartbeat moved it.
			}
			return expire(kind)
		case <-renewal.C:
			stopTimer(timer)
			if renewed == nil {
				answer := make(chan error, 1)
				renewed = answer
				go func() { answer <- local.renew(renewing) }()
			}
		case err := <-renewed:
			stopTimer(timer)
			renewed = nil
			if err != nil {
				cancel(err)
				return nil, nil, "", err
			}
			if local.request != nil {
				cancel(ErrActivityCancelled)
			}
		case <-local.ctx.Done():
			stopTimer(timer)
			return nil, nil, "", errLocalClaimLost
		}
	}
}

func stopTimer(timer *time.Timer) {
	if timer != nil {
		timer.Stop()
	}
}

// earliestLocalDeadline names the first of the set deadlines. Zero times
// are unset.
func earliestLocalDeadline(total, attempt, heartbeat time.Time) (time.Time, string) {
	var next time.Time
	kind := ""
	for _, candidate := range []struct {
		at   time.Time
		kind string
	}{{total, "schedule_to_close"}, {attempt, "start_to_close"}, {heartbeat, "heartbeat"}} {
		if !candidate.at.IsZero() && (next.IsZero() || candidate.at.Before(next)) {
			next, kind = candidate.at, candidate.kind
		}
	}
	return next, kind
}

// wait sleeps through a retry backoff, renewing the lease. An elapsed total
// deadline ends the wait early; the next attempt then reports it.
func (local *localActivities) wait(backoff time.Duration, total time.Time) error {
	wake := time.Now().Add(backoff)
	if !total.IsZero() && total.Before(wake) {
		wake = total
	}
	for time.Now().Before(wake) {
		timer := time.NewTimer(min(time.Until(wake), localLeaseRenewal))
		select {
		case <-timer.C:
		case <-local.ctx.Done():
			timer.Stop()
			return errLocalClaimLost
		}
		if err := local.renew(local.ctx); err != nil || local.request != nil {
			return err
		}
	}
	return nil
}

// callLocalActivity runs a local activity at the replay frontier, or
// returns its recorded outcome. Native records it with the task, so its
// outcome resolves in the same turn and does not advance the clock.
func (r *workflowReplay) callLocalActivity(name, arguments string, options workflowcontext.ActivityOptions, destination any, source workflowcontext.Source) error {
	if err := r.canRun(); err != nil {
		return err
	}
	scope := r.takeScope()
	if err := r.scopeMember(scope, localActivityKind); err != nil {
		return err
	}
	if err := r.beforeSchedule(localActivityKind, scope, source); err != nil {
		return err
	}
	if r.cursor == len(r.steps) {
		if r.observing {
			// A query or update validation stops at the frontier without
			// running the activity, as it does at a side effect.
			return r.yield(nil)
		}
		if err := r.refuseUncovered("local activities", "run"); err != nil {
			return err
		}
		if r.offline || r.local == nil {
			r.fault = shapeMismatch(r.cursor+1, "local activity", "recorded outcome",
				"local_activity_result_missing", "workflow authored a local activity beyond its recorded history", source)
			return r.fault
		}
		if scope != rootScope {
			// The Server admits a scoped local activity before it runs.
			return r.prepareLocal(name, arguments, options, scope)
		}
		if first, err := r.recordsFirst(); err != nil {
			r.fault = err
			return r.fault
		} else if first {
			return r.recordPrefix()
		}
		defer r.watch.pause()()
		if err := framelimit.CheckBlob(r.reader.codec.DecodeOptions, arguments); err != nil {
			r.fault = &workflowcontext.UnencodableValue{Use: "the input of local activity " + strconv.Quote(name), Cause: err}
			return r.fault
		}
		if _, err := r.stores(r.taskContext, "the input of local activity "+strconv.Quote(name), len(arguments)); err != nil {
			r.fault = err
			return r.fault
		}
		outcome, err := r.local.run(name, arguments, options, len(r.prefix))
		if errors.Is(err, errLocalCancelled) && len(r.prefix) != 0 {
			// What the workflow did before is recorded first, so that the
			// outcomes of earlier local activities aren't lost.
			return r.recordPrefix()
		}
		if err != nil {
			r.fault = err
			return r.fault
		}
		outcome.command.source = source
		r.prefix = append(r.prefix, outcome.command)
		if outcome.failure != nil {
			return outcome.failure
		}
		if err := outcome.result.Decode(destination); err != nil {
			r.fault = fmt.Errorf("decode local activity result: %w", err)
			return r.fault
		}
		return nil
	}
	step := r.steps[r.cursor]
	if step.selectionHistory != nil || step.parallelBarrier.base != 0 || step.activity == nil || !step.activity.local {
		return r.wrongCommand("local activity", step.kind(), source)
	}
	if err := r.sameScope(step, scope, "local activity", source); err != nil {
		return err
	}
	activity := step.activity
	if activity.name != name {
		r.fault = shapeMismatch(r.cursor+1, "local activity "+name, "local activity "+activity.name, "activity_identity_mismatch",
			"workflow changed the local activity type", source)
		return r.fault
	}
	if err := r.checkArguments(activity, "local activity", r.cursor+1, arguments, source); err != nil {
		return err
	}
	if scope != rootScope {
		if err := r.atWait(step, localActivityKind, source); err != nil {
			return err
		}
	}
	if step.resolved.IsZero() {
		// A prepared local activity records each attempt as it happens. A
		// retry or a lost claim leaves the next claim to continue it.
		if r.observing {
			return r.yield(nil)
		}
		if r.offline || r.local == nil {
			r.fault = shapeMismatch(r.cursor+1, "local activity", "local activity", "local_activity_result_missing",
				"recorded local activity has no outcome", source)
			return r.fault
		}
		return r.resumeLocal(step, localDescriptor(name, arguments, options, scope))
	}
	defer r.watch.pause()()
	if activity.failure != nil {
		r.advanceReplayCursor()
		return activity.failure
	}
	if err := r.decodeActivityResult(activity, destination); err != nil {
		return err
	}
	r.advanceReplayCursor()
	return nil
}
