package workflow

import "time"

// CancellationError reports a cooperative cancellation delivered at a durable
// workflow operation. A handler can inspect it with errors.As and perform its
// cleanup before returning.
type CancellationError struct {
	// ScopeID names the cancellation scope whose cancellation was delivered.
	// It is empty when the run itself was cancelled.
	ScopeID         string
	RequestID       string
	Reason          string
	RequestedAt     time.Time
	CleanupDeadline time.Time
}

func (err *CancellationError) Error() string {
	if err.ScopeID != "" {
		return "cancellation scope cancellation requested"
	}
	return "workflow cancellation requested"
}
