package worker

import (
	"context"
	"errors"
	"time"
)

// Scoped abandon activities (Server #1808, Native 3.67.0). A scope's
// delivery does not fence an activity under ActivityCancellationAbandon: it
// writes nothing for it, and the activity keeps running to its own
// schedule-to-close deadline. Its outcome is recorded as usual, before or
// after the scope's CancellationScopeDelivered.

// scopedAbandon reports a remote activity that joined a scope under the
// abandon policy.
func (step replayStep) scopedAbandon() bool {
	return step.scope != "" && step.activity != nil && !step.activity.local &&
		step.activity.schedule.CancellationPolicy == "abandon"
}

// abandonedOutcomeFirst reports a scoped abandon activity whose outcome
// history records before the scope's delivery at it. Awaiting it returns
// that outcome, not the scope's cancellation.
func (step replayStep) abandonedOutcomeFirst() bool {
	delivered := step.scopeDelivery
	return step.scopedAbandon() && delivered != nil && delivered.delivered != nil && step.activity.stop == nil &&
		step.resolvedAt != 0 && step.resolvedAt < delivered.delivered.event &&
		(step.activity.failure != nil || step.activity.resultSequence != 0)
}

// scopedAbandonRecorded reports whether history records a scoped abandon
// activity, which only a Server that lists abandon admits.
func scopedAbandonRecorded(steps []replayStep) bool {
	for _, step := range steps {
		if step.scopedAbandon() {
			return true
		}
	}
	return false
}

// abandonedAfterDelivery reports a lifecycle event of a scoped abandon
// activity that the scope's delivery already settled for the workflow.
func (step replayStep) abandonedAfterDelivery() bool {
	return step.scopedAbandon() && step.scopeDelivery != nil && step.scopeDelivery.delivered != nil
}

// recordAbandonedActivity reads a lifecycle event of a scoped abandon
// activity after its scope's delivery. The activity still runs, so it may
// start, heartbeat, retry and finish while the workflow goes on. Its outcome
// is checked like any activity outcome but does not change what the await
// returned: the scope's cancellation.
func (step *replayStep) recordAbandonedActivity(ctx context.Context, event historyEvent, payload stepEvent, reader replayPayloadReader) error {
	activity := step.activity
	if activity.lateOutcome || step.resolvedAt != step.scopeDelivery.delivered.event {
		return errors.New("abandoned scoped activity records an event after its outcome")
	}
	late := *step
	late.resolved = time.Time{}
	if err := late.record(ctx, event, payload, reader); err != nil {
		return err
	}
	activity.lateOutcome = !late.resolved.IsZero()
	return nil
}

// recordAbandonedCloseCleanup reads the run_closed ActivityCancelled with
// which Native settles a scoped abandon activity that still runs when the
// run closes. It reports false for any other activity.
func recordAbandonedCloseCleanup(event historyEvent, payload stepEvent, steps []replayStep) (bool, error) {
	if payload.Index < 1 || payload.Index > len(steps) || !steps[payload.Index-1].abandonedAfterDelivery() {
		return false, nil
	}
	step := &steps[payload.Index-1]
	activity := step.activity
	attempt := activity.attempt
	if attempt == "" {
		attempt = activity.previousAttempt
	}
	if event.Kind != "ActivityCancelled" || event.CommandID != "" || event.ID == "" || event.Recorded.IsZero() ||
		activity.lateOutcome || activity.stop != nil || payload.ActivityID != step.id || payload.Activity != activity.name ||
		payload.AttemptID != attempt {
		return true, errors.New("run close cleanup does not match the running abandoned scoped activity")
	}
	activity.stop = &activityStopHistory{eventID: event.ID, attemptID: attempt, recordedAt: event.Recorded}
	return true, nil
}

// lastOperation is the number of steps through the last operation, before
// the scope cancellation requests that an update handler recorded while
// that operation was open.
func lastOperation(steps []replayStep) int {
	end := len(steps)
	for end > 0 && steps[end-1].scopeStep != nil && steps[end-1].scopeStep.request {
		end--
	}
	return end
}
