package worker

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"time"

	"github.com/durable-workflow/sdk-go/internal/transport"
)

// ErrActivityCancelled is the activity context cause when the Server cancels
// the claimed attempt.
var ErrActivityCancelled = errors.New("activity cancelled")

// ErrActivityWorkerLost is the activity context cause when the Server refuses
// continuation under the original fence.
var ErrActivityWorkerLost = errors.New("activity worker lost its claim")

// ActivityTimeoutError identifies the Server deadline that stopped an activity.
type ActivityTimeoutError struct {
	Kind string
}

func (err *ActivityTimeoutError) Error() string { return "activity " + err.Kind + " timeout" }

func (err *ActivityTimeoutError) Unwrap() error { return context.DeadlineExceeded }

type activityFence struct {
	AttemptID  string `json:"activity_attempt_id"`
	LeaseOwner string `json:"lease_owner"`
}

func (claim *activityClaim) fence() activityFence {
	return activityFence{AttemptID: claim.AttemptID, LeaseOwner: claim.LeaseOwner}
}

type activityStop struct {
	cause     error
	requestID string
}

type activityStatus struct {
	activityFence
	TaskID            string `json:"task_id"`
	CanContinue       *bool  `json:"can_continue"`
	CancelRequested   bool   `json:"cancel_requested"`
	HeartbeatRecorded *bool  `json:"heartbeat_recorded"`
	Reason            string `json:"reason"`
	Cancellation      *struct {
		RequestID         string `json:"request_id"`
		CancellationEvent string `json:"cancellation_history_event_id"`
		CallbackState     string `json:"callback_state"`
	} `json:"cancellation_acknowledgement"`
}

func (r *Registration) beginActivityObservation(ctx context.Context, claim *activityClaim, stopCallback context.CancelCauseFunc) func() activityStop {
	ctx, cancelObserver := context.WithCancel(ctx)
	result := make(chan activityStop, 1)
	go func() {
		stop := r.observeActivityUntilStop(ctx, claim)
		if stop.cause != nil {
			stopCallback(stop.cause)
		}
		result <- stop
	}()
	return func() activityStop {
		cancelObserver()
		return <-result
	}
}

func (r *Registration) observeActivityUntilStop(ctx context.Context, claim *activityClaim) activityStop {
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
	for ctx.Err() == nil {
		stop := r.observeActivityOnce(ctx, claim)
		if stop.cause != nil {
			return stop
		}
		select {
		case <-ctx.Done():
			return activityStop{}
		case <-ticker.C:
		}
	}
	return activityStop{}
}

func (r *Registration) observeActivityOnce(ctx context.Context, claim *activityClaim) activityStop {
	const operation = "observe activity"
	request, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	path := "/api/worker/activity-tasks/" + url.PathEscape(claim.TaskID) + "/status"
	var status activityStatus
	if err := r.http.Request(request, operation, http.MethodPost, path,
		protocolHeader, protocolVersion, claim.fence(), &status); err != nil {
		var refusal *transport.Error
		if ctx.Err() == nil && errors.As(err, &refusal) && refusal.StatusCode >= 400 &&
			refusal.StatusCode < 500 && refusal.StatusCode != http.StatusTooManyRequests {
			return activityStop{cause: errors.Join(ErrActivityWorkerLost, err)}
		}
		return activityStop{}
	}
	if status.TaskID != claim.TaskID || status.activityFence != claim.fence() || status.CanContinue == nil ||
		status.HeartbeatRecorded == nil || *status.HeartbeatRecorded || (*status.CanContinue && status.CancelRequested) {
		return activityStop{cause: errors.Join(ErrActivityWorkerLost, &transport.Error{
			Operation: operation, Endpoint: r.http.Endpoint(), Code: "invalid_activity_status_receipt",
		})}
	}
	if *status.CanContinue {
		return activityStop{}
	}
	if status.CancelRequested {
		stop := activityStop{cause: ErrActivityCancelled}
		if receipt := status.Cancellation; receipt != nil && receipt.RequestID != "" &&
			receipt.CancellationEvent != "" && receipt.CallbackState == "unknown" {
			stop.requestID = receipt.RequestID
		}
		return stop
	}
	switch status.Reason {
	case "start_to_close_timeout":
		return activityStop{cause: &ActivityTimeoutError{Kind: "start_to_close"}}
	case "schedule_to_close_timeout":
		return activityStop{cause: &ActivityTimeoutError{Kind: "schedule_to_close"}}
	case "schedule_to_start_timeout":
		return activityStop{cause: &ActivityTimeoutError{Kind: "schedule_to_start"}}
	case "heartbeat_timeout":
		return activityStop{cause: &ActivityTimeoutError{Kind: "heartbeat"}}
	default:
		return activityStop{cause: fmt.Errorf("%w: %s", ErrActivityWorkerLost, status.Reason)}
	}
}

func (r *Registration) acknowledgeActivityStop(ctx context.Context, claim *activityClaim, requestID string) error {
	const operation = "acknowledge activity cancellation"
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	path := "/api/worker/activity-tasks/" + url.PathEscape(claim.TaskID) + "/acknowledge-cancellation"
	request := struct {
		activityFence
		RequestID string `json:"request_id"`
	}{activityFence: claim.fence(), RequestID: requestID}
	var response struct {
		activityFence
		TaskID            string `json:"task_id"`
		RequestID         string `json:"request_id"`
		HistoryEvent      string `json:"history_event_id"`
		Acknowledged      bool   `json:"acknowledged"`
		HeartbeatRecorded *bool  `json:"heartbeat_recorded"`
	}
	if err := r.http.Request(ctx, operation, http.MethodPost, path, protocolHeader, protocolVersion, request, &response); err != nil {
		return err
	}
	if response.TaskID != claim.TaskID || response.activityFence != claim.fence() || response.RequestID != requestID ||
		response.HistoryEvent == "" || !response.Acknowledged || response.HeartbeatRecorded == nil || *response.HeartbeatRecorded {
		return &transport.Error{Operation: operation, Endpoint: r.http.Endpoint(), Code: "invalid_activity_stop_receipt"}
	}
	return nil
}
