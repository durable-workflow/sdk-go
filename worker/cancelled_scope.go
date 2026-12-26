package worker

import (
	"errors"
	"fmt"
	"slices"

	"go.durable-workflow.com/sdk/internal/workflowcontext"
	"go.durable-workflow.com/sdk/workflow"
)

// maxStepsAfterDelivery bounds the steps in a cancelled scope that one task
// ends without any other progress. Each ends at once, so a workflow that
// repeats one in a loop would never give its task back.
const maxStepsAfterDelivery = 1000

// stepAfterDelivery ends a step that joins a scope after the workflow received
// the scope's cancellation (.github#916). The Server admits no step there, so
// the step returns the same cancellation and nothing is sent. A step that
// history records, for example one in a shielded scope, replays as recorded.
func (r *workflowReplay) stepAfterDelivery(scope string) error {
	if scope == rootScope {
		return nil
	}
	cancelled := r.scopes.delivered(scope, r.cursor)
	if cancelled == nil {
		return nil
	}
	if r.cursor < len(r.steps) {
		step := r.steps[r.cursor]
		if step.scopeStep == nil && step.memberScope() == scope ||
			step.scopeStep != nil && !step.scopeStep.request && step.scopeStep.scope != nil && step.scopeStep.scope.parent == scope {
			return nil
		}
	}
	if r.cursor != r.cancelledStepsAt {
		r.cancelledSteps, r.cancelledStepsAt = 0, r.cursor
	}
	if r.cancelledSteps++; r.cancelledSteps > maxStepsAfterDelivery {
		r.fault = fmt.Errorf("workflow tried more than %d steps in the cancelled scope %s: return from the scope's body when a "+
			"step returns its cancellation, and run cleanup after the scope or in a scope with Shielded set",
			maxStepsAfterDelivery, cancelled.id)
		return r.fault
	}
	return r.scopeCancelled(cancelled, workflowcontext.Source{})
}

// scopeCancelled returns the cancellation of a scope to the step that gets it.
// Outside every scope's body, the error leaves the scope here: the scope had
// ended, and the workflow used its context later.
func (r *workflowReplay) scopeCancelled(scope *scopeRecord, source workflowcontext.Source) error {
	cause := scope.request.cause
	if r.openBodies == 0 {
		if err := r.receiveCancellation(&cause, source); err != nil {
			return err
		}
	}
	return &cause
}

// receiveCancellation gives the workflow the run's cancellation where err, the
// error of a scope that got it first, leaves the outermost scope. The code there gets
// one error for both, and its next step is a cleanup step (.github#904).
func (r *workflowReplay) receiveCancellation(err error, source workflowcontext.Source) error {
	if r.openBodies != 0 || r.cancellation == nil || r.cancellationApplied || !namesCancellation(err, r.raisedForTheRun) {
		return nil
	}
	if err := r.canRun(); err != nil {
		return err
	}
	if r.cursor == len(r.steps) {
		return r.requestCancellation(scopeExitKind)
	}
	step := r.steps[r.cursor]
	if !step.cancelledBeforeSchedule || step.cancellation == nil || step.kind() != scopeExitKind {
		return r.wrongCommand("the end of a cancelled scope", step.kind(), source)
	}
	if err := r.replayCancellation(step.cancellation); err != error(step.cancellation.cause) {
		return err
	}
	return nil
}

// namesCancellation reports whether err is or wraps a cancellation that counts.
func namesCancellation(err error, counts func(*workflow.CancellationError) bool) bool {
	for err != nil {
		if cancelled, found := err.(*workflow.CancellationError); found {
			return counts(cancelled)
		}
		if joined, found := err.(interface{ Unwrap() []error }); found {
			return slices.ContainsFunc(joined.Unwrap(), func(member error) bool { return namesCancellation(member, counts) })
		}
		err = errors.Unwrap(err)
	}
	return false
}

// refuseStep handles a step that this worker can't run, for example a
// cancellation scope with a Server that doesn't support them. It isn't a
// failure of the step, so the workflow's code must not handle it: a saga would
// compensate although nothing failed (.github#917). The task fails, and a
// worker that can run the step goes on with the run.
func (r *workflowReplay) refuseStep(reason, message string) error {
	if r.observing {
		// A query sees the state that the failed task leaves behind.
		return r.yield(nil)
	}
	r.fault = scopeRefusal(reason, message)
	return r.fault
}
