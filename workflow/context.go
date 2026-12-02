// Package workflow provides replay-safe types for workflow and handler code.
package workflow

import "github.com/durable-workflow/sdk-go/internal/workflowcontext"

// Context is assigned by the workflow worker to workflow, signal and update
// handlers. Its clock and values come from the workflow execution.
type Context = workflowcontext.Context

// ReadOnlyContext is assigned to handlers that observe workflow state.
type ReadOnlyContext = workflowcontext.ReadOnlyContext

// WithValue returns a child context with an additional workflow-scoped value.
// It panics if key is nil or cannot be compared.
func WithValue(ctx Context, key, value any) Context {
	return workflowcontext.WithValue(ctx, key, value)
}
