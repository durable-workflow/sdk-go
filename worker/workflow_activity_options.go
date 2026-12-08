package worker

import (
	"encoding/json"
	"slices"

	"go.durable-workflow.com/sdk/internal/workflowcontext"
)

type activitySchedule struct {
	Arguments          json.RawMessage `json:"arguments"`
	Queue              string          `json:"queue"`
	CancellationPolicy string          `json:"cancellation_policy"`
	Policy             struct {
		workflowcontext.ActivityRetryPolicy
		workflowcontext.ActivityTimeouts
	} `json:"retry_policy"`
}

// matches checks explicit options against the effective schedule recorded by
// the Server. Older histories can omit both the queue and the policy.
func (schedule activitySchedule) matches(options workflowcontext.ActivityOptions) bool {
	if options.TaskQueue != "" && options.TaskQueue != schedule.Queue {
		return false
	}
	if options.CancellationPolicy != "" {
		recorded := schedule.CancellationPolicy
		if recorded == "" {
			recorded = "try_cancel"
		}
		if options.CancellationPolicy != recorded {
			return false
		}
	}
	recorded := schedule.Policy
	if (options.StartToClose != 0 && options.StartToClose != recorded.StartToClose) ||
		(options.ScheduleToStart != 0 && options.ScheduleToStart != recorded.ScheduleToStart) ||
		(options.ScheduleToClose != 0 && options.ScheduleToClose != recorded.ScheduleToClose) ||
		(options.Heartbeat != 0 && options.Heartbeat != recorded.Heartbeat) {
		return false
	}
	policy := options.RetryPolicy
	return policy == nil ||
		(policy.MaxAttempts == max(1, recorded.MaxAttempts) &&
			slices.Equal(policy.BackoffSeconds, recorded.BackoffSeconds) &&
			slices.Equal(policy.NonRetryableErrorTypes, recorded.NonRetryableErrorTypes))
}

func validActivityTimeout(kind string) bool {
	switch kind {
	case "schedule_to_start", "start_to_close", "schedule_to_close", "heartbeat", "deadline_exceeded":
		return true
	default:
		return false
	}
}
