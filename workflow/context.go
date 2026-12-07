// Package workflow provides replay-safe types for workflow and handler code.
package workflow

import (
	"time"

	"go.durable-workflow.com/sdk/internal/workflowcontext"
)

// Context is assigned by the workflow worker to workflow, signal and update
// handlers. Its clock and values come from the workflow execution.
type Context = workflowcontext.Context

// ReadOnlyContext is assigned to handlers that observe workflow state.
// Queries see the replayed clock and the values passed to the latest workflow
// operation reached while reconstructing their history snapshot.
type ReadOnlyContext = workflowcontext.ReadOnlyContext

// WithValue returns a child context with an additional workflow-scoped value.
// It panics if key is nil or cannot be compared.
func WithValue(ctx Context, key, value any) Context {
	return workflowcontext.WithValue(ctx, key, value)
}

// Sleep waits for a durable timer. Durations must be positive whole seconds.
// Return any error promptly so the worker can join the coroutine at a yield.
func Sleep(ctx Context, duration time.Duration) error {
	defer workflowcontext.Pause(ctx)()
	return workflowcontext.Sleep(ctx, duration, workflowcontext.Caller())
}
