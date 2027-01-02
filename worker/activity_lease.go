package worker

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"sync/atomic"
	"time"

	"go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/internal/transport"
)

const activityObservationInterval = 250 * time.Millisecond

type activityLifetime struct {
	stop         activityStop
	leaseExpires time.Time
}

func (claim *activityClaim) executionContext(ctx context.Context) (context.Context, context.CancelFunc) {
	deadline, kind := claim.Deadlines.StartToClose, durableworkflow.TimeoutStartToClose
	if schedule := claim.Deadlines.ScheduleToClose; !schedule.IsZero() && (deadline.IsZero() || schedule.Before(deadline)) {
		deadline, kind = schedule, durableworkflow.TimeoutScheduleToClose
	}
	if !deadline.IsZero() {
		return context.WithDeadlineCause(ctx, deadline, &ActivityTimeoutError{Kind: kind})
	}
	return context.WithCancel(ctx)
}

func (r *Registration) watchActivity(ctx context.Context, claim *activityClaim, stopCallback context.CancelCauseFunc,
	heartbeats <-chan activityHeartbeatRequest, missed *atomic.Pointer[json.RawMessage],
) func() activityLifetime {
	ctx, cancel := context.WithCancel(ctx)
	result := make(chan activityLifetime, 1)
	go func() {
		lifetime := r.watchActivityUntilStop(ctx, claim, heartbeats, missed)
		if lifetime.stop.cause != nil {
			stopCallback(lifetime.stop.cause)
		}
		result <- lifetime
	}()
	return func() activityLifetime {
		cancel()
		return <-result
	}
}

func (r *Registration) watchActivityUntilStop(ctx context.Context, claim *activityClaim,
	heartbeats <-chan activityHeartbeatRequest, missed *atomic.Pointer[json.RawMessage],
) activityLifetime {
	lifetime := activityLifetime{leaseExpires: claim.LeaseExpires}
	observations := time.NewTicker(activityObservationInterval)
	defer observations.Stop()
	lifetime.stop = r.observeActivityBefore(ctx, claim, lifetime.leaseExpires)
	renewal := time.NewTimer(time.Until(lifetime.leaseExpires) / 2)
	defer renewal.Stop()
	send := func(heartbeat activityHeartbeatRequest) error {
		expires, stop, err := r.sendActivityHeartbeat(ctx, claim, lifetime.leaseExpires, heartbeat)
		lifetime.stop = stop
		if !expires.IsZero() {
			lifetime.leaseExpires = expires
			renewal.Reset(max(time.Until(expires)/2, time.Millisecond))
		}
		return err
	}
	for ctx.Err() == nil && lifetime.stop.cause == nil {
		select {
		case <-ctx.Done():
			return lifetime
		case <-observations.C:
			body := missed.Load()
			if body == nil {
				lifetime.stop = r.observeActivityBefore(ctx, claim, lifetime.leaseExpires)
				continue
			}
			// The answer to a heartbeat says as much as the status does.
			err := send(activityHeartbeatRequest{ctx: ctx, ends: time.Now().Add(heartbeatWait), body: *body})
			if r.unanswered(err) {
				continue
			}
			missed.CompareAndSwap(body, nil)
			if err != nil && lifetime.stop.cause == nil {
				r.logger.WarnContext(ctx, "Go activity heartbeat not recorded: the Server refused it when the worker repeated it",
					append([]any{"worker_id", r.workerID, "task_id", claim.TaskID}, failureAttrs(err)...)...)
			}
		case heartbeat := <-heartbeats:
			err := send(heartbeat)
			if lifetime.stop.cause != nil {
				return lifetime
			}
			if r.unanswered(err) && heartbeat.ctx.Err() == nil {
				missed.CompareAndSwap(nil, &heartbeat.body)
				err = nil
			}
			heartbeat.result <- err
		case <-renewal.C:
			remaining := time.Until(lifetime.leaseExpires)
			if remaining <= 0 {
				lifetime.stop = activityStop{cause: ErrActivityWorkerLost}
				return lifetime
			}
			renewed, stop := r.extendActivityLease(ctx, claim, lifetime.leaseExpires)
			lifetime.stop = stop
			if renewed.IsZero() {
				renewal.Reset(min(activityObservationInterval, time.Until(lifetime.leaseExpires)))
			} else {
				lifetime.leaseExpires = renewed
				renewal.Reset(max(time.Until(renewed)/2, time.Millisecond))
			}
		}
	}
	return lifetime
}

// unanswered reports whether err says nothing about the attempt: the Server
// gave no answer or can't serve the request now, or the worker tries to
// outlast a refused token.
func (r *Registration) unanswered(err error) bool {
	var failed *transport.Error
	if !errors.As(err, &failed) {
		return false
	}
	return failed.StatusCode >= http.StatusInternalServerError || failed.StatusCode == http.StatusTooManyRequests ||
		failed.Code == "response_read_failed" || failed.Code == "request_failed" && failed.StatusCode == 0 || r.ridesOut(failed)
}

func (r *Registration) observeActivityBefore(ctx context.Context, claim *activityClaim, expires time.Time) activityStop {
	request, cancel := context.WithDeadline(ctx, expires)
	defer cancel()
	return r.observeActivityOnce(request, claim)
}

func (r *Registration) extendActivityLease(ctx context.Context, claim *activityClaim, prior time.Time) (time.Time, activityStop) {
	const operation = "renew activity lease"
	budget := time.Now().Add(time.Second)
	if prior.Before(budget) {
		budget = prior
	}
	request, cancel := context.WithDeadline(ctx, budget)
	defer cancel()
	path := "/api/worker/activity-tasks/" + url.PathEscape(claim.TaskID) + "/renew-lease"
	var receipt struct {
		activityFence
		TaskID            string    `json:"task_id"`
		LeaseRenewed      bool      `json:"lease_renewed"`
		CanContinue       bool      `json:"can_continue"`
		HeartbeatRecorded *bool     `json:"heartbeat_recorded"`
		ServerTime        time.Time `json:"server_time"`
		LeaseExpires      time.Time `json:"lease_expires_at"`
	}
	if err := r.http.Request(request, operation, http.MethodPost, path, protocolHeader, protocolVersion, claim.fence(), &receipt); err != nil {
		var refused *transport.Error
		if ctx.Err() == nil && errors.As(err, &refused) && refused.StatusCode >= 400 &&
			refused.StatusCode < 500 && refused.StatusCode != http.StatusTooManyRequests && !r.ridesOut(refused) {
			if stop := r.observeActivityOnce(ctx, claim); stop.cause != nil {
				return time.Time{}, stop
			}
			return time.Time{}, activityStop{cause: errors.Join(activityStopCause(refused.Code), err)}
		}
		return time.Time{}, activityStop{}
	}
	if receipt.TaskID != claim.TaskID || receipt.activityFence != claim.fence() || !receipt.CanContinue || !receipt.LeaseRenewed ||
		receipt.HeartbeatRecorded == nil || *receipt.HeartbeatRecorded || receipt.ServerTime.IsZero() ||
		!receipt.LeaseExpires.After(receipt.ServerTime) || claim.local(receipt.LeaseExpires).Before(prior) {
		return time.Time{}, activityStop{cause: errors.Join(ErrActivityWorkerLost, &transport.Error{
			Operation: operation, Endpoint: r.http.Endpoint(), Code: "invalid_activity_lease_receipt",
		})}
	}
	return claim.local(receipt.LeaseExpires), activityStop{}
}
