package workflow

import (
	"errors"
	"time"
	"unicode/utf8"

	"go.durable-workflow.com/sdk/internal/workflowcontext"
)

// Reasons a CancellationScopeError reports.
const (
	// CancellationScopeNotSupported: the Server does not advertise
	// cancellation_scopes version 1, or the worker did not negotiate
	// cooperative cancellation.
	CancellationScopeNotSupported = "cancellation_scope_execution_not_supported"
	// CancellationScopeMemberNotSupported: the operation cannot join a
	// cancellation scope. Parallel groups and selections run outside
	// scopes, and signal and condition waits too unless the Server lists
	// them as scope members (Native 3.63.0 and later).
	CancellationScopeMemberNotSupported = "cancellation_scope_member_not_supported"
	// CancellationScopeActivityAbandonNotSupported: an activity in a scope
	// can use ActivityCancellationAbandon only when the Server lists abandon
	// for scoped activities (Native 3.67.0 and later).
	CancellationScopeActivityAbandonNotSupported = "cancellation_scope_activity_abandon_not_supported"
	// CancellationScopePolicyNotSupported: the Server does not list the
	// activity or child cancellation policy for scoped operations.
	CancellationScopePolicyNotSupported = "cancellation_scope_policy_not_supported"
	// CancellationScopeInvalidRequest: the scope cancellation options are
	// out of range.
	CancellationScopeInvalidRequest = "invalid_scope_cancellation_request"
	// CancellationScopeRunNotActive: the run's own cancellation was
	// delivered, so no new scope can open. Native releases before 3.75.0
	// refuse a new scope as soon as the cancellation is requested. Scopes
	// opened earlier keep running.
	CancellationScopeRunNotActive = "cancellation_scope_run_not_active"
)

// CancellationScopeError reports a scope operation that the worker refused
// before it reached the Server. Nothing is recorded in history. Reason is one
// of the CancellationScope* constants.
//
// Workflow code gets it only for CancellationScopeInvalidRequest and
// CancellationScopeRunNotActive. For the other reasons this worker can't run
// the step: the workflow task fails with the error, the worker logs it, and the
// Server retries the task, so another worker can go on with the run.
type CancellationScopeError struct {
	Reason  string
	Message string
}

func (err *CancellationScopeError) Error() string {
	return err.Reason + ": " + err.Message
}

func scopeError(reason, message string) error {
	return &CancellationScopeError{Reason: reason, Message: message}
}

// CancellationScopeOptions controls a scope opened by WithCancellationScope.
type CancellationScopeOptions struct {
	// Shielded detaches the scope from its parent. A cancellation of the
	// enclosing scope, or of the run, does not reach the operations in a
	// shielded scope, so cleanup can run to completion. The scope can still
	// be cancelled directly.
	Shielded bool
}

// CancellationScope is a durable scope that activities, timers and child
// workflows join when they start from its context. Cancelling it reaches
// only those operations, and the workflow keeps running.
type CancellationScope struct {
	scope *workflowcontext.Scope
}

// ID returns the Server's identity for the scope. It is the same on every
// replay of the run.
func (scope *CancellationScope) ID() string {
	if scope == nil || scope.scope == nil {
		return ""
	}
	return scope.scope.ID
}

// Shielded reports whether the scope was opened detached from its parent.
func (scope *CancellationScope) Shielded() bool {
	return scope != nil && scope.scope != nil && scope.scope.Shielded
}

// ScopeCancelOptions describes a scope cancellation request.
type ScopeCancelOptions struct {
	// Reason is recorded with the request and returned in the
	// *CancellationError. It is at most 1000 characters.
	Reason string
	// CleanupTimeout bounds the scope's cleanup, in whole seconds from 1s
	// to 1h. Zero uses the Server default of 30 seconds. The run's own
	// deadlines still apply.
	CleanupTimeout time.Duration
}

// Cancel requests the scope's cancellation. Call it from workflow code or
// from an update handler, for example while the workflow waits on an
// operation in the scope.
//
// The request is recorded when the current workflow task completes. The
// cancellation is not raised by Cancel itself: the Server delivers it at
// the next wait on an operation in the scope, which then returns a
// *CancellationError whose ScopeID is this scope. Open activities (except
// those under ActivityCancellationAbandon, which keep running), timers,
// signal waits and condition waits in the scope are cancelled, and each
// child workflow is handled by its ChildCancellationPolicy. Operations that
// already finished keep their results. Cancelling a scope that already has a request, including one
// inherited from run cancellation, keeps the first request.
//
// Cancel called from workflow code ends the current workflow task, so the
// workflow resumes on a new task. Return its error promptly.
func (scope *CancellationScope) Cancel(ctx Context, options ScopeCancelOptions) error {
	defer workflowcontext.Pause(ctx.state())()
	if scope == nil || scope.scope == nil {
		return errors.New("cancel requires a scope opened by WithCancellationScope")
	}
	var request workflowcontext.ScopeRequest
	if options.Reason != "" {
		if !utf8.ValidString(options.Reason) || utf8.RuneCountInString(options.Reason) > 1000 {
			return scopeError(CancellationScopeInvalidRequest, "the reason must be valid UTF-8 of at most 1000 characters")
		}
		reason := options.Reason
		request.Reason = &reason
	}
	if timeout := options.CleanupTimeout; timeout != 0 {
		if timeout < time.Second || timeout > time.Hour || timeout%time.Second != 0 {
			return scopeError(CancellationScopeInvalidRequest, "the cleanup timeout must be whole seconds from 1s to 1h")
		}
		request.CleanupTimeoutSeconds = int(timeout / time.Second)
	}
	return workflowcontext.RequestScopeCancellation(ctx.state(), scope.scope, request, workflowcontext.Caller())
}

// WithCancellationScope opens a durable cancellation scope under the scope of
// ctx and runs body with a context whose activities, timers, child
// workflows, and signal and condition waits join it. Scopes nest: a scope opened from body's context is a
// child of this one, and cancelling a scope reaches its unshielded
// descendants. WithCancellationScope returns the body's error.
//
// The Server must advertise cancellation_scopes version 1 (a Native release
// after 3.57.0) to a worker that negotiated cooperative cancellation. Otherwise
// the workflow task fails with reason CancellationScopeNotSupported, and the
// body doesn't run.
//
// Inside a scope, Parallel, All and Select fail the workflow task. Use the
// context from outside the scope for them.
//
// After the scope's cancellation is delivered, no new step starts in it: each
// one returns the same *CancellationError at once. A shielded scope can still
// open, and belongs to the nearest enclosing scope that isn't cancelled, or to
// the run. A workflow that starts more than 1,000 steps in a cancelled scope
// without any other progress fails its task.
//
// An activity in a scope can use ActivityCancellationAbandon when the Server
// lists abandon in its scoped activity cancellation policies (Native 3.67.0
// and later); otherwise the workflow task fails with reason
// CancellationScopeActivityAbandonNotSupported. The scope's cancellation
// does not stop such an activity: it keeps running until its
// schedule-to-close timeout, and its outcome is recorded. Awaiting it
// returns its outcome when the activity finished before the cancellation
// was delivered at that wait, and the scope's *CancellationError
// otherwise. An outcome recorded later doesn't change what the wait
// returned. If the run completes while the activity still runs, the Server
// cancels it with the run's other open work.
//
// Signal and condition waits join the scope when the Server lists
// signal_wait and condition_wait as scope members (Native 3.63.0 and
// later). This covers AwaitSignal, AwaitCondition, and the Get of a
// prepared signal or condition. A condition's timeout timer belongs to its
// wait. When the scope is cancelled, the Server cancels an open wait and
// its pending timeout together, and the wait returns the scope's
// *CancellationError. A wait that returned before the cancellation, with
// its signal or its timeout, keeps that result. A signal received just
// before the cancellation reached its wait is the wait's outcome on the
// Server, which applies it to that wait. The wait still returns the
// *CancellationError, and the signal does not reach a later AwaitSignal
// of its name, which waits for the next signal. A signal that
// arrives after the cancellation is buffered for the next AwaitSignal of
// its name, as when no wait is open. A scoped condition wait is
// resolved by signals, its timeout or the scope's cancellation, not by an
// update handler: the Server does not settle a scoped condition wait from
// an update. With an older Server, the workflow task fails when a wait would
// open in a scope, with reason
// CancellationScopeMemberNotSupported. A condition that already holds, or
// a signal already delivered, opens no wait and needs no support.
//
// A run cancellation reaches the operations of unshielded scopes the same
// way, through the scope's delivery. The body sees a *CancellationError at
// its wait, and the run's own cancellation reaches the next wait outside
// the scope. A scope opened between the request and that delivery takes the
// run's cancellation at its first wait, unless it is shielded (Native 3.75.0
// and later). Once the run's cancellation is delivered, or requested with an
// older Server, no new scope opens: WithCancellationScope returns a
// *CancellationScopeError with reason CancellationScopeRunNotActive. A scope
// belongs to one run: ContinueAsNew starts the next run with none.
func WithCancellationScope(ctx Context, options CancellationScopeOptions, body func(Context, *CancellationScope) error) error {
	if body == nil {
		return errors.New("cancellation scope body must be a function")
	}
	scoped, scope, err := openScope(ctx, options)
	if err != nil {
		return err
	}
	return body(scoped, scope)
}

func openScope(ctx Context, options CancellationScopeOptions) (Context, *CancellationScope, error) {
	defer workflowcontext.Pause(ctx.state())()
	scoped, scope, err := workflowcontext.OpenScope(ctx.state(), options.Shielded, workflowcontext.Caller())
	if err != nil {
		return ctx, nil, err
	}
	return Context(scoped), &CancellationScope{scope: scope}, nil
}

// CurrentCancellationScope returns the innermost scope of ctx, or nil when
// ctx is outside every scope. An update handler's context carries the scope
// of the operation the workflow is waiting on, so the handler can cancel it.
func CurrentCancellationScope(ctx Context) *CancellationScope {
	return currentScope(ctx.state().ReadOnly())
}

func currentScope(view workflowcontext.ReadOnlyContext) *CancellationScope {
	scope := workflowcontext.CurrentScope(view)
	if scope == nil {
		return nil
	}
	return &CancellationScope{scope: scope}
}
