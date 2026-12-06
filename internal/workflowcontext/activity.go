package workflowcontext

// ActivityOptions contains the wire fields authored with a remote activity.
type ActivityOptions struct {
	TaskQueue          string               `json:"queue,omitempty"`
	RetryPolicy        *ActivityRetryPolicy `json:"retry_policy,omitempty"`
	CancellationPolicy string               `json:"cancellation_policy,omitempty"`
	ActivityTimeouts
}

// ActivityTimeouts contains whole-second command and history deadline fields.
type ActivityTimeouts struct {
	StartToClose    int64 `json:"start_to_close_timeout,omitempty"`
	ScheduleToStart int64 `json:"schedule_to_start_timeout,omitempty"`
	ScheduleToClose int64 `json:"schedule_to_close_timeout,omitempty"`
	Heartbeat       int64 `json:"heartbeat_timeout,omitempty"`
}

// ActivityRetryPolicy contains the normalized retry settings in commands and history.
type ActivityRetryPolicy struct {
	MaxAttempts            int      `json:"max_attempts"`
	BackoffSeconds         []int64  `json:"backoff_seconds,omitempty"`
	NonRetryableErrorTypes []string `json:"non_retryable_error_types,omitempty"`
}
