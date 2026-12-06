package workflow

import "time"

// CancellationError reports a cooperative cancellation delivered at a durable
// workflow operation. A handler can inspect it with errors.As and perform its
// cleanup before returning.
type CancellationError struct {
	RequestID       string
	Reason          string
	RequestedAt     time.Time
	CleanupDeadline time.Time
}

func (err *CancellationError) Error() string { return "workflow cancellation requested" }
