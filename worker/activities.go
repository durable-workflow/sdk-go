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
	"time"

	"github.com/durable-workflow/sdk-go"
	"github.com/durable-workflow/sdk-go/avro"
	"github.com/durable-workflow/sdk-go/internal/transport"
	"github.com/durable-workflow/sdk-go/worker/internal/failure"
)

type activityClaim struct {
	TaskID       string          `json:"task_id"`
	AttemptID    string          `json:"activity_attempt_id"`
	LeaseOwner   string          `json:"lease_owner"`
	LeaseExpires time.Time       `json:"lease_expires_at"`
	Type         string          `json:"activity_type"`
	PayloadCodec string          `json:"payload_codec"`
	Arguments    json.RawMessage `json:"arguments"`
}

type avroEnvelope struct {
	Codec string `json:"codec"`
	Blob  string `json:"blob"`
}

// RunOneActivity polls for one activity and records its result. It returns
// false when the poll is empty.
func (r *Registration) RunOneActivity(ctx context.Context) (bool, error) {
	return r.runOneActivity(ctx, ctx)
}

func (r *Registration) runOneActivity(pollContext, taskContext context.Context) (bool, error) {
	if r == nil {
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
		WorkerID       string `json:"worker_id"`
		TaskQueue      string `json:"task_queue"`
		TimeoutSeconds int    `json:"timeout_seconds"`
	}{WorkerID: r.workerID, TaskQueue: r.taskQueue, TimeoutSeconds: 1}
	var response struct {
		Task *activityClaim `json:"task"`
	}
	if err := r.http.Request(pollContext, "poll activity", http.MethodPost, "/api/worker/activity-tasks/poll", protocolHeader, protocolVersion, poll, &response); err != nil {
		return false, err
	}
	claim := response.Task
	if claim == nil {
		return false, nil
	}
	if claim.TaskID == "" || claim.AttemptID == "" || claim.LeaseOwner != r.workerID || claim.LeaseExpires.IsZero() {
		return true, &transport.Error{Operation: "poll activity", Endpoint: r.http.Endpoint(), Code: "invalid_activity_claim"}
	}

	handler, registered := r.activities[claim.Type]
	activityContext, cancel := context.WithDeadline(taskContext, claim.LeaseExpires)
	defer cancel()
	if err := activityContext.Err(); err != nil {
		return true, err
	}
	var result []byte
	var failed error
	if registered {
		result, failed = invokeActivity(activityContext, handler, claim)
	} else {
		failed = &durableworkflow.ApplicationError{
			Type: "ActivityNotRegistered", Message: "The activity type is not registered", NonRetryable: true,
		}
	}

	reportContext, reportCancel := context.WithTimeout(context.WithoutCancel(taskContext), 5*time.Second)
	defer reportCancel()
	if failed != nil {
		return true, r.failActivity(reportContext, claim, failed)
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

func invokeActivity(ctx context.Context, handler registeredHandler[context.Context], claim *activityClaim) (result []byte, err error) {
	defer func() {
		if value := recover(); value != nil {
			err = &durableworkflow.ApplicationError{
				Type: "GoActivityPanic", Message: fmt.Sprint(value),
				Details: map[string]string{"stack": string(debug.Stack())},
			}
		}
	}()
	argument, err := decodeSingleArgument(claim.PayloadCodec, claim.Arguments)
	if err != nil {
		return nil, &durableworkflow.ApplicationError{
			Type: "ActivityCodecError", Message: err.Error(), NonRetryable: true, Cause: err,
		}
	}
	return handler.call(ctx, argument)
}

func decodeSingleArgument(codec string, arguments json.RawMessage) ([]byte, error) {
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
	value, err := avro.DecodeBlob(blob)
	if err != nil {
		return nil, err
	}
	items, ok := value.Items()
	if !ok || len(items) != 1 {
		return nil, errors.New("Go handlers require exactly one input argument")
	}
	return avro.EncodeValue(items[0])
}

func (r *Registration) failActivity(ctx context.Context, claim *activityClaim, failed error) error {
	report, classified, err := failure.ReportApplication(failed)
	if err != nil {
		report = failure.Application{Type: "ActivityCodecError", Message: err.Error(), NonRetryable: true}
	} else if !classified {
		message := failed.Error()
		if message == "" {
			message = "Go activity failed"
		}
		report = failure.Application{Type: "GoActivityFailure", Message: message}
	}
	request := struct {
		AttemptID  string              `json:"activity_attempt_id"`
		LeaseOwner string              `json:"lease_owner"`
		Failure    failure.Application `json:"failure"`
	}{AttemptID: claim.AttemptID, LeaseOwner: claim.LeaseOwner, Failure: report}
	return r.recordActivity(ctx, claim, "fail", "failed", request)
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
	if errors.As(err, &refusal) && refusal.StatusCode == http.StatusServiceUnavailable && ctx.Err() == nil {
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
