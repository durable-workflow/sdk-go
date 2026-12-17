package workflow

import (
	"errors"
	"fmt"
	"math"
	"time"

	"go.durable-workflow.com/sdk/internal/names"
	"go.durable-workflow.com/sdk/internal/workflowcontext"
)

// ActivityOptions controls one remote activity call. The empty queue uses the
// workflow's queue. A zero timeout leaves that deadline to the Server.
// Nonzero timeouts must be positive whole seconds.
type ActivityOptions struct {
	TaskQueue string
	// StartToCloseTimeout limits a single attempt once it starts.
	StartToCloseTimeout time.Duration
	// ScheduleToStartTimeout limits the queue wait for each attempt.
	ScheduleToStartTimeout time.Duration
	// ScheduleToCloseTimeout limits the activity across all attempts.
	ScheduleToCloseTimeout time.Duration
	// HeartbeatTimeout limits the time between heartbeats during an attempt.
	HeartbeatTimeout time.Duration
	RetryPolicy      *ActivityRetryPolicy
	// CancellationPolicy applies when the workflow cancels this activity.
	// An empty policy uses the Server's default.
	CancellationPolicy ActivityCancellationPolicy
	// WorkerSession runs the activity on the worker that holds the session
	// (see WorkerSessionOptions). Nil runs it on any worker of its queue.
	WorkerSession *WorkerSessionOptions
}

// ActivityCancellationPolicy controls whether workflow cancellation waits for
// an activity worker to acknowledge stopping.
type ActivityCancellationPolicy string

const (
	// ActivityCancellationTryCancel requests a stop and continues immediately.
	ActivityCancellationTryCancel ActivityCancellationPolicy = "try_cancel"
	// ActivityCancellationWaitForStop waits for the activity's stop acknowledgement.
	ActivityCancellationWaitForStop ActivityCancellationPolicy = "wait_cancellation_completed"
	// ActivityCancellationAbandon lets the activity finish independently.
	// It requires a finite schedule-to-close timeout.
	ActivityCancellationAbandon ActivityCancellationPolicy = "abandon"
)

// ActivityRetryPolicy controls retries across all attempts. Zero MaxAttempts
// uses one attempt. Backoff entries are nonnegative whole seconds. The Server
// reuses the last entry for subsequent retries. An empty list retries immediately.
type ActivityRetryPolicy struct {
	MaxAttempts            int
	Backoff                []time.Duration
	NonRetryableErrorTypes []string
}

func (options ActivityOptions) prepare() (workflowcontext.ActivityOptions, error) {
	queue := names.TrimWire(options.TaskQueue)
	if options.TaskQueue != "" && !names.Valid(queue) {
		return workflowcontext.ActivityOptions{}, errors.New("activity task queue must be 1–255 bytes of UTF-8")
	}
	switch options.CancellationPolicy {
	case "", ActivityCancellationTryCancel, ActivityCancellationWaitForStop:
	case ActivityCancellationAbandon:
		if options.ScheduleToCloseTimeout <= 0 {
			return workflowcontext.ActivityOptions{}, errors.New("activity cancellation policy abandon requires a schedule-to-close timeout")
		}
	default:
		return workflowcontext.ActivityOptions{}, errors.New("invalid activity cancellation policy")
	}
	prepared := workflowcontext.ActivityOptions{TaskQueue: queue, CancellationPolicy: string(options.CancellationPolicy)}
	for _, timeout := range []struct {
		name     string
		duration time.Duration
		seconds  *int64
	}{
		{"start-to-close", options.StartToCloseTimeout, &prepared.StartToClose},
		{"schedule-to-start", options.ScheduleToStartTimeout, &prepared.ScheduleToStart},
		{"schedule-to-close", options.ScheduleToCloseTimeout, &prepared.ScheduleToClose},
		{"heartbeat", options.HeartbeatTimeout, &prepared.Heartbeat},
	} {
		if timeout.duration < 0 || timeout.duration%time.Second != 0 {
			return workflowcontext.ActivityOptions{}, fmt.Errorf("activity %s timeout must be whole nonnegative seconds", timeout.name)
		}
		*timeout.seconds = int64(timeout.duration / time.Second)
	}
	if prepared.StartToClose != 0 && prepared.Heartbeat > prepared.StartToClose {
		return workflowcontext.ActivityOptions{}, errors.New("activity heartbeat timeout exceeds start-to-close timeout")
	}
	if prepared.ScheduleToClose != 0 && max(prepared.StartToClose, prepared.ScheduleToStart) > prepared.ScheduleToClose {
		return workflowcontext.ActivityOptions{}, errors.New("activity attempt timeout exceeds schedule-to-close timeout")
	}
	if options.RetryPolicy != nil {
		policy, err := options.RetryPolicy.prepare()
		if err != nil {
			return workflowcontext.ActivityOptions{}, err
		}
		prepared.RetryPolicy = &policy
	}
	if options.WorkerSession != nil {
		session, err := options.WorkerSession.prepare(queue)
		if err != nil {
			return workflowcontext.ActivityOptions{}, err
		}
		prepared.WorkerSession = session
	}
	return prepared, nil
}

func (policy ActivityRetryPolicy) prepare() (workflowcontext.ActivityRetryPolicy, error) {
	if policy.MaxAttempts < 0 || policy.MaxAttempts > math.MaxInt32 {
		return workflowcontext.ActivityRetryPolicy{}, errors.New("activity max attempts must be between zero and 2147483647")
	}
	if len(policy.Backoff) > 1000 || len(policy.NonRetryableErrorTypes) > 1000 {
		return workflowcontext.ActivityRetryPolicy{}, errors.New("activity retry policy lists are limited to 1000 entries each")
	}
	prepared := workflowcontext.ActivityRetryPolicy{MaxAttempts: max(1, policy.MaxAttempts)}
	for _, interval := range policy.Backoff {
		if interval < 0 || interval%time.Second != 0 {
			return workflowcontext.ActivityRetryPolicy{}, errors.New("activity retry backoff must be whole nonnegative seconds")
		}
		prepared.BackoffSeconds = append(prepared.BackoffSeconds, int64(interval/time.Second))
	}
	seen := make(map[string]bool, len(policy.NonRetryableErrorTypes))
	for _, kind := range policy.NonRetryableErrorTypes {
		kind = names.TrimWire(kind)
		if !names.Valid(kind) {
			return workflowcontext.ActivityRetryPolicy{}, errors.New("activity non-retryable error types must be 1–255 bytes of UTF-8")
		}
		if !seen[kind] {
			prepared.NonRetryableErrorTypes = append(prepared.NonRetryableErrorTypes, kind)
			seen[kind] = true
		}
	}
	return prepared, nil
}
