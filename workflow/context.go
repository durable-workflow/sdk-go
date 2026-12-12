// Package workflow provides replay-safe types for workflow and handler code.
package workflow

import (
	"log/slog"
	"time"

	"go.durable-workflow.com/sdk/internal/workflowcontext"
)

// Context is assigned by the workflow worker to workflow, signal and update
// handlers. Its clock and values come from the workflow execution. It is not
// a context.Context: workflow code must not block on Go channels, timers or
// I/O. Use the functions in this package for durable waits.
type Context workflowcontext.Context

// ReadOnlyContext is assigned to handlers that observe workflow state.
// Queries see the replayed clock and the values passed to the latest workflow
// operation reached while reconstructing their history snapshot.
type ReadOnlyContext workflowcontext.ReadOnlyContext

func (ctx Context) state() workflowcontext.Context { return workflowcontext.Context(ctx) }

// Now returns the workflow's replayed time. It advances only at durable
// operations, so every replay of the same history sees the same values.
func (ctx Context) Now() time.Time { return ctx.state().Now() }

// Logger returns the worker's logger with workflow and task identity.
// It suppresses records while history is being replayed or when no live
// workflow callback is running. A derived logger shares this behavior.
func (ctx Context) Logger() *slog.Logger { return ctx.state().Logger() }

// Value returns the workflow-scoped value for key, or nil.
func (ctx Context) Value(key any) any { return ctx.state().Value(key) }

// ReadOnly returns a view of the context's clock and values for code that
// must not issue workflow operations.
func (ctx Context) ReadOnly() ReadOnlyContext { return ReadOnlyContext(ctx.state().ReadOnly()) }

// Now returns the replayed time of the observed workflow state.
func (ctx ReadOnlyContext) Now() time.Time { return workflowcontext.ReadOnlyContext(ctx).Now() }

// Value returns the workflow-scoped value for key, or nil.
func (ctx ReadOnlyContext) Value(key any) any { return workflowcontext.ReadOnlyContext(ctx).Value(key) }

// WithValue returns a child context with an additional workflow-scoped value.
// It panics if key is nil or cannot be compared.
func WithValue(ctx Context, key, value any) Context {
	return Context(workflowcontext.WithValue(ctx.state(), key, value))
}

// Sleep waits for a durable timer. Durations must be positive whole seconds.
// Return any error promptly so the worker can join the coroutine at a yield.
func Sleep(ctx Context, duration time.Duration) error {
	defer workflowcontext.Pause(ctx.state())()
	return workflowcontext.Sleep(ctx.state(), duration, workflowcontext.Caller())
}
