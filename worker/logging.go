package worker

import (
	"context"
	"log/slog"
)

type activityLoggerKey struct{}

// ActivityLogger returns the worker's logger with the activity identity.
// Outside an activity callback it returns the process default logger.
func ActivityLogger(ctx context.Context) *slog.Logger {
	if logger, ok := ctx.Value(activityLoggerKey{}).(*slog.Logger); ok {
		return logger
	}
	return slog.Default()
}

func withActivityLogger(ctx context.Context, logger *slog.Logger, claim *activityClaim) context.Context {
	if logger == nil {
		logger = slog.Default()
	}
	logger = logger.With("activity_type", claim.Type, "activity_task_id", claim.TaskID, "activity_attempt_id", claim.AttemptID)
	if claim.RunID != "" {
		logger = logger.With("workflow_run_id", claim.RunID)
	}
	if claim.WorkflowType != "" {
		logger = logger.With("workflow_type", claim.WorkflowType)
	}
	return context.WithValue(ctx, activityLoggerKey{}, logger)
}
