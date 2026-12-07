package worker

import "context"

type activityInfoKey struct{}

// ActivityInfo identifies the task and attempt assigned to an activity callback.
// ExecutionID is shared by retries. TaskID and AttemptID identify one delivery.
type ActivityInfo struct {
	TaskID      string
	ExecutionID string
	AttemptID   string
	RunID       string
	WorkerID    string
	// AttemptNumber starts at one. Zero means the Server omitted it.
	AttemptNumber int
}

// ActivityInfoFromContext returns a snapshot of the callback's claim and
// whether the context belongs to a worker activity callback.
func ActivityInfoFromContext(ctx context.Context) (ActivityInfo, bool) {
	info, ok := ctx.Value(activityInfoKey{}).(ActivityInfo)
	return info, ok
}
