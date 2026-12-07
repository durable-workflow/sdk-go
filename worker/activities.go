package worker

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"runtime/debug"
	"strings"
	"time"

	"go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/internal/tracewire"
	"go.durable-workflow.com/sdk/internal/transport"
	"go.durable-workflow.com/sdk/worker/internal/failure"
)

type activityClaim struct {
	TaskID        string          `json:"task_id"`
	ExecutionID   string          `json:"activity_execution_id"`
	AttemptNumber int             `json:"attempt_number"`
	AttemptID     string          `json:"activity_attempt_id"`
	LeaseOwner    string          `json:"lease_owner"`
	RunID         string          `json:"run_id"`
	Namespace     string          `json:"namespace"`
	WorkflowType  string          `json:"workflow_type"`
	LeaseExpires  time.Time       `json:"lease_expires_at"`
	Type          string          `json:"activity_type"`
	PayloadCodec  string          `json:"payload_codec"`
	Arguments     json.RawMessage `json:"arguments"`
	ReadyAgeMS    json.RawMessage `json:"ready_age_ms"`
	TraceOrigin   json.RawMessage `json:"observability_context"`
	traceParent   string
	Deadlines     struct {
		StartToClose    time.Time `json:"start_to_close"`
		ScheduleToClose time.Time `json:"schedule_to_close"`
	} `json:"deadlines"`
}

var errActivityLeaseExpiredBeforeReport = errors.New("activity lease expired before reporting")

type avroEnvelope struct {
	Codec string `json:"codec"`
	Blob  string `json:"blob"`
}

// RunOneActivity polls for one activity and records its result. It returns
// false when the poll is empty.
func (r *Registration) RunOneActivity(ctx context.Context) (bool, error) {
	return r.runOneActivity(ctx, ctx, nil, nil)
}

// runOneActivity records the claim in task, when task is non-nil, so the
// poll loop can log the task's identity without its error text.
func (r *Registration) runOneActivity(pollContext, taskContext context.Context, abandon <-chan struct{}, task *claimedTask) (worked bool, err error) {
	if r == nil || r.http == nil {
		return false, errors.New("worker is not registered")
	}
	if err := enterSlot(pollContext, r.activitySlot); err != nil {
		return false, err
	}
	defer func() { <-r.activitySlot }()
	if r.closing.Load() {
		return false, errors.New("worker registration is closing")
	}
	if len(r.activities) == 0 {
		return false, errors.New("worker has no registered activities")
	}

	poll := struct {
		WorkerID          string `json:"worker_id"`
		TaskQueue         string `json:"task_queue"`
		TimeoutSeconds    int    `json:"timeout_seconds"`
		RegistrationToken string `json:"registration_token,omitempty"`
	}{WorkerID: r.workerID, TaskQueue: r.taskQueue, TimeoutSeconds: r.pollTimeoutSeconds()}
	var headers []transport.Header
	if r.activityTrace {
		poll.RegistrationToken = r.token
		headers = append(headers, transport.Header{Name: tracewire.PollHeader, Value: tracewire.PollValue})
	}
	var response struct {
		Task *activityClaim `json:"task"`
	}
	pollStart := time.Now()
	err = r.pollTransport().Request(pollContext, "poll activity", http.MethodPost, "/api/worker/activity-tasks/poll", protocolHeader, protocolVersion, poll, &response, headers...)
	r.recordPoll(pollContext, "activity", pollStart, response.Task != nil, err)
	if err != nil {
		return false, err
	}
	claim := response.Task
	if claim == nil {
		return false, nil
	}
	if task != nil {
		task.activity = claim
	}
	if claim.TaskID == "" || claim.AttemptID == "" || claim.LeaseOwner != r.workerID || claim.LeaseExpires.IsZero() {
		return true, &transport.Error{Operation: "poll activity", Endpoint: r.http.Endpoint(), Code: "invalid_activity_claim"}
	}
	if err := pollContext.Err(); err != nil {
		return true, err
	}
	if !time.Now().Before(claim.LeaseExpires) {
		return true, errors.Join(context.DeadlineExceeded, ErrActivityWorkerLost)
	}
	if r.activityTrace && claim.RunID != "" && strings.EqualFold(claim.Namespace, r.http.Namespace()) {
		claim.traceParent = r.traceCapability.Origin(claim.TraceOrigin)
	}

	r.activityBusy.Store(true)
	defer func() { r.activityBusy.Store(r.activityRetired) }()

	handler, registered := r.activities[claim.Type]
	executionContext, endExecution := claim.executionContext(taskContext, r.renewActivity)
	defer endExecution()
	activityContext, cancelActivity := context.WithCancelCause(executionContext)
	defer cancelActivity(nil)
	if err := activityContext.Err(); err != nil {
		return true, errors.Join(err, context.Cause(activityContext))
	}
	outcome := "completed"
	if r.metrics != nil {
		r.recordReadyAge(taskContext, "activity", claim.ReadyAgeMS)
		taskStart := time.Now()
		defer func() { r.recordTask(taskContext, "activity", taskStart, outcome, err) }()
	}
	var result []byte
	var failed error
	leaseExpires := claim.LeaseExpires
	if registered {
		activityContext = withActivityLogger(activityContext, r.logger, claim)
		activityContext = context.WithValue(activityContext, activityInfoKey{}, ActivityInfo{
			TaskID: claim.TaskID, ExecutionID: claim.ExecutionID, AttemptID: claim.AttemptID,
			AttemptNumber: claim.AttemptNumber, RunID: claim.RunID, WorkerID: claim.LeaseOwner,
		})
		var heartbeats chan activityHeartbeatRequest
		if r.renewActivity {
			heartbeats = make(chan activityHeartbeatRequest)
			activityContext = context.WithValue(activityContext, activityHeartbeatKey{}, activityHeartbeats{
				activity: activityContext, fence: claim.fence(), requests: heartbeats,
				maxBytes: r.payloadLimits.payload(),
			})
		}
		var stopObservation func() activityLifetime
		if r.observeActivity || r.renewActivity {
			stopObservation = r.watchActivity(activityContext, claim, cancelActivity, heartbeats)
		}
		var stopped bool
		result, failed, stopped = waitForActivityCallback(activityContext, handler, claim, abandon)
		var observed activityStop
		if stopObservation != nil {
			watch := stopObservation()
			leaseExpires = watch.leaseExpires
			observed = watch.stop
		}
		if !stopped {
			r.activityRetired = true
			attrs := []any{"activity_type", claim.Type, "task_id", claim.TaskID, "worker_id", r.workerID,
				"retired_activity_slots", 1}
			r.logger.WarnContext(taskContext, "Retired Go activity execution slot",
				append(attrs, failureAttrs(context.Cause(activityContext))...)...)
			return true, errActivitySlotRetired
		}
		if observed.requestID != "" {
			outcome = "cancelled"
			return true, r.acknowledgeActivityStop(taskContext, claim, observed.requestID)
		}
		if observed.cause != nil {
			return true, observed.cause
		}
	} else {
		failed = &durableworkflow.ApplicationError{
			Type: "ActivityNotRegistered", Message: "The activity type is not registered", NonRetryable: true,
		}
	}
	var timeout *ActivityTimeoutError
	if errors.As(context.Cause(activityContext), &timeout) {
		return true, timeout
	}

	reportDeadline := leaseExpires
	if budget := time.Now().Add(5 * time.Second); budget.Before(reportDeadline) {
		reportDeadline = budget
	}
	reportContext, reportCancel := context.WithDeadline(context.WithoutCancel(taskContext), reportDeadline)
	defer reportCancel()
	if err := reportContext.Err(); err != nil {
		return true, fmt.Errorf("%w: %w", errActivityLeaseExpiredBeforeReport, errors.Join(err, failed))
	}
	if failed != nil {
		outcome = "failed"
		return true, r.failActivity(reportContext, claim, failed, activityContext.Err() != nil)
	}
	request := struct {
		AttemptID  string       `json:"activity_attempt_id"`
		LeaseOwner string       `json:"lease_owner"`
		Result     avroEnvelope `json:"result"`
	}{
		AttemptID: claim.AttemptID, LeaseOwner: claim.LeaseOwner,
		Result: avroEnvelope{Codec: "avro", Blob: base64.StdEncoding.EncodeToString(result)},
	}
	return true, r.recordActivity(reportContext, claim, "complete", "completed", request)
}

func waitForActivityCallback(ctx context.Context, handler registeredHandler[context.Context], claim *activityClaim, abandon <-chan struct{}) ([]byte, error, bool) {
	if abandon == nil {
		result, err := invokeActivity(ctx, handler, claim)
		return result, err, true
	}
	type outcome struct {
		result []byte
		err    error
	}
	done := make(chan outcome, 1)
	go func() {
		result, err := invokeActivity(ctx, handler, claim)
		done <- outcome{result: result, err: err}
	}()
	select {
	case selected := <-done:
		return selected.result, selected.err, true
	case <-abandon:
		select {
		case selected := <-done:
			return selected.result, selected.err, true
		default:
			return nil, nil, false
		}
	}
}

func invokeActivity(ctx context.Context, handler registeredHandler[context.Context], claim *activityClaim) (result []byte, err error) {
	defer func() {
		if value := recover(); value != nil {
			message := fmt.Sprint(value)
			if strings.TrimSpace(message) == "" {
				message = "Go activity panicked"
			}
			err = &durableworkflow.ApplicationError{
				Type: "GoActivityPanic", Message: message,
				Details: map[string]string{"stack": string(debug.Stack())},
			}
		}
	}()
	argument, err := decodeSingleArgument(claim.PayloadCodec, claim.Arguments)
	if err != nil {
		return nil, &handlerInputError{cause: err}
	}
	return handler.call(ctx, argument)
}

func decodeSingleArgument(codec string, arguments json.RawMessage) ([]byte, error) {
	return decodeHandlerArgument(codec, arguments, false)
}

func decodeHandlerArgument(codec string, arguments json.RawMessage, allowEmptyUnit bool) ([]byte, error) {
	if codec != "avro" {
		return nil, errors.New("Go handlers require Avro arguments")
	}
	var blob string
	if err := json.Unmarshal(arguments, &blob); err != nil {
		var envelope avroEnvelope
		if err := json.Unmarshal(arguments, &envelope); err != nil || envelope.Codec != "avro" {
			return nil, errors.New("invalid Avro argument envelope")
		}
		blob = envelope.Blob
	}
	return decodeArgumentBlob(blob, allowEmptyUnit)
}

func decodeArgumentBlob(blob string, allowEmptyUnit bool) ([]byte, error) {
	value, err := avro.DecodeBlob(blob)
	if err != nil {
		return nil, err
	}
	items, ok := value.Items()
	if ok && len(items) == 0 && allowEmptyUnit {
		return avro.Marshal(durableworkflow.Unit{})
	}
	if !ok || len(items) != 1 {
		return nil, errors.New("Go handlers require exactly one input argument")
	}
	return avro.EncodeValue(items[0])
}

func classifyActivityFailure(failed error) (failure.Application, bool) {
	var codecKind string
	switch failed.(type) {
	case *handlerInputError:
		codecKind = "decode_failure"
	case *handlerOutputError:
		codecKind = "malformed_output"
	}
	if codecKind != "" {
		return failure.Application{
			Type: "ActivityCodecError", Message: failed.Error(), NonRetryable: true, Kind: codecKind,
		}, true
	}
	report, classified, err := failure.ReportApplication(failed)
	if err != nil || !classified {
		message := failed.Error()
		if strings.TrimSpace(message) == "" {
			message = "Go activity failed"
		}
		report.Type, report.Message = "GoActivityFailure", message
	}
	return report, classified
}

func (r *Registration) failActivity(ctx context.Context, claim *activityClaim, failed error, interrupted bool) error {
	report, classified := classifyActivityFailure(failed)
	if interrupted && !classified {
		release, _, err := failure.ReportApplication(&durableworkflow.ApplicationError{
			Type: "worker_lost", Message: "The worker stopped before the activity produced an outcome",
			Details: map[string]string{"reason": "worker_lost", "cause": "worker_shutdown"},
		})
		if err != nil {
			return err
		}
		report = release
	}
	request := struct {
		AttemptID  string              `json:"activity_attempt_id"`
		LeaseOwner string              `json:"lease_owner"`
		Failure    failure.Application `json:"failure"`
	}{AttemptID: claim.AttemptID, LeaseOwner: claim.LeaseOwner, Failure: report}
	err := r.recordActivity(ctx, claim, "fail", "failed", request)
	if err == nil && !interrupted && !report.NonRetryable && r.logger != nil {
		attrs := append((&claimedTask{activity: claim}).attrs(), "worker_id", r.workerID)
		r.logger.DebugContext(ctx, "Go activity reported a retryable failure", attrs...)
	}
	return err
}

func (r *Registration) recordActivity(ctx context.Context, claim *activityClaim, action, outcome string, request any) error {
	operation := action + " activity"
	path := "/api/worker/activity-tasks/" + url.PathEscape(claim.TaskID) + "/" + action
	var receipt struct {
		TaskID    string `json:"task_id"`
		AttemptID string `json:"activity_attempt_id"`
		Outcome   string `json:"outcome"`
		Recorded  bool   `json:"recorded"`
	}
	err := r.http.Request(ctx, operation, http.MethodPost, path, protocolHeader, protocolVersion, request, &receipt)
	var refusal *transport.Error
	if errors.As(err, &refusal) && refusal.StatusCode == http.StatusServiceUnavailable && waitForActivityReportRetry(ctx, refusal.RetryAfterSeconds) {
		err = r.http.Request(ctx, operation, http.MethodPost, path, protocolHeader, protocolVersion, request, &receipt)
	}
	if err != nil {
		return err
	}
	if receipt.TaskID != claim.TaskID || receipt.AttemptID != claim.AttemptID || !receipt.Recorded || receipt.Outcome != outcome {
		return &transport.Error{Operation: operation, Endpoint: r.http.Endpoint(), Code: "invalid_activity_receipt"}
	}
	return nil
}

func waitForActivityReportRetry(ctx context.Context, seconds int) bool {
	if ctx.Err() != nil {
		return false
	}
	if seconds <= 0 {
		return true
	}
	deadline, ok := ctx.Deadline()
	if !ok || float64(seconds) >= time.Until(deadline).Seconds() {
		return false
	}
	timer := time.NewTimer(time.Duration(seconds) * time.Second)
	defer timer.Stop()
	select {
	case <-timer.C:
		return ctx.Err() == nil
	case <-ctx.Done():
		return false
	}
}
