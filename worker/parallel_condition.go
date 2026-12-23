package worker

import (
	"errors"
	"time"

	"go.durable-workflow.com/sdk/internal/workflowcontext"
)

type parallelConditionWait struct {
	fields    conditionFields
	predicate func() bool
	budget    time.Duration
	source    workflowcontext.Source
	member    parallelConditionMember
	deadline  time.Time
	step      int
	satisfied bool
}

func (r *workflowReplay) matchParallelCondition(wait *parallelConditionWait, initial bool) error {
	if r.cursor == len(r.steps) {
		return r.conditionMismatch("parallel_condition_reopen_missing", "recorded wake is missing the authored reopen", wait.source)
	}
	step := r.steps[r.cursor]
	if step.parallelCondition != wait.member || step.condition == nil {
		return r.conditionMismatch("parallel_condition_identity_mismatch", "recorded condition does not match its authored sibling", wait.source)
	}
	if len(r.turns) != 0 && step.parallelOpenTurn != r.turnIndex {
		return r.conditionMismatch("parallel_condition_open_turn_mismatch", "condition opening does not belong to the current logical turn", wait.source)
	}
	if initial {
		// Admission can change after a worker replacement. The original
		// wait determines the deadline policy when replay reconstructs it.
		wait.fields.follow(step.condition.Occurrence)
		wait.fields.Policy, wait.fields.Budget = step.condition.Policy, step.condition.Budget
		wait.deadline = step.condition.deadline
	} else if wait.fields.Policy == "occurrence" && !wait.deadline.Equal(step.condition.deadline) {
		return r.conditionMismatch("parallel_condition_deadline_mismatch", "condition reopen changed its occurrence deadline", wait.source)
	}
	if err := r.matchCondition(wait.fields, *step.condition, wait.budget, wait.source); err != nil {
		return err
	}
	wait.step = r.cursor
	// Matching an open sibling consumes its command only. A recorded
	// wake advances the logical turn when the dispatcher applies it.
	r.cursor++
	r.refreshWorkflowLogging()
	return nil
}

func (r *workflowReplay) scheduleParallelCondition(wait *parallelConditionWait) error {
	if len(r.prefix) == parallelBatchLimit {
		r.fault = errors.New("parallel condition waits exceed the command batch limit")
		return r.fault
	}
	if wait.fields.Policy == "occurrence" && !r.anchorConditions && !r.offline {
		r.fault = errors.New("condition reopen requires the Server's occurrence deadline support")
		return r.fault
	}
	r.prefix = append(r.prefix, workflowCommand{
		Type: "open_condition_wait", Sequence: r.nextSequence(),
		conditionFields: wait.fields, parallelGroup: wait.member.wire(), source: wait.source,
	})
	return nil
}

func (r *workflowReplay) parallelConditions(parent workflowcontext.ReadOnlyContext, waits []*parallelConditionWait, source workflowcontext.Source) error {
	if err := r.applyDeliveredSignals(parent); err != nil {
		return err
	}
	base := r.nextSequence()
	if cancelled, err := r.groupCancellation(base, len(waits), source); cancelled {
		return err
	}
	if err := r.cancelBeforeWaits(base, len(waits)); err != nil {
		return err
	}
	fresh := r.cursor == len(r.steps)
	for index, wait := range waits {
		wait.member = parallelConditionMember{base: base, size: len(waits), index: index}
		if fresh {
			if r.anchorConditions && wait.fields.Timeout != nil {
				wait.fields.Policy, wait.fields.Budget = "occurrence", wait.fields.Timeout
			}
			if err := r.scheduleParallelCondition(wait); err != nil {
				return err
			}
		} else if err := r.matchParallelCondition(wait, true); err != nil {
			return err
		}
	}
	if fresh {
		return r.yield(nil)
	}
	for remaining := len(waits); remaining > 0; {
		next := r.nextParallelConditionOutcome(waits)
		if next == nil {
			return r.yield(nil)
		}
		step := r.steps[next.step]
		if len(r.turns) != 0 {
			if step.resumeTurn < r.turnIndex {
				return r.conditionMismatch("parallel_condition_wake_turn_mismatch", "condition wake moved backwards through logical turns", next.source)
			}
			r.turnIndex = step.resumeTurn
			r.refreshWorkflowLogging()
		}
		if step.condition.fired {
			if err := r.advanceParallelConditionClock(step.resolved, source); err != nil {
				return err
			}
			next.satisfied, next.step = r.evaluateCondition(next.predicate), -1
			if r.fault != nil {
				return r.fault
			}
			remaining--
			continue
		}
		signal := step.condition.signal
		if err := r.applyConditionSignal(signal, parent); err != nil {
			r.fault = err
			return err
		}
		closed, err := r.resolveParallelConditionSignal(waits, signal)
		if err != nil {
			return err
		}
		remaining -= closed
		if !signal.applied && remaining != 0 {
			return r.yield(nil)
		}
	}
	return nil
}

func (r *workflowReplay) nextParallelConditionOutcome(waits []*parallelConditionWait) *parallelConditionWait {
	var next *parallelConditionWait
	for _, wait := range waits {
		if wait.step < 0 || r.steps[wait.step].resolvedAt == 0 {
			continue
		}
		if next == nil || r.steps[wait.step].resolvedAt < r.steps[next.step].resolvedAt {
			next = wait
		}
	}
	return next
}

func (r *workflowReplay) resolveParallelConditionSignal(waits []*parallelConditionWait, signal *conditionSignal) (int, error) {
	var clock time.Time
	var reopen []*parallelConditionWait
	closed := 0
	for _, wait := range waits {
		if wait.step < 0 || r.steps[wait.step].condition.signal != signal {
			continue
		}
		recorded := r.steps[wait.step].condition
		if r.evaluateCondition(wait.predicate) {
			wait.satisfied, wait.step = true, -1
			closed++
			if resolved := wait.fields.clockAfterInput(r.now, signal.at, recorded.clock); resolved.After(clock) {
				clock = resolved
			}
		} else {
			if wait.fields.Policy == "occurrence" {
				wait.fields.Timeout = remainingConditionTime(wait.deadline, signal.at, wait.budget)
			}
			reopen = append(reopen, wait)
		}
		if r.fault != nil {
			return 0, r.fault
		}
	}
	if err := r.advanceParallelConditionClock(clock, waits[0].source); err != nil {
		return 0, err
	}
	for _, wait := range reopen {
		if signal.applied {
			if err := r.matchParallelCondition(wait, false); err != nil {
				return 0, err
			}
		} else if err := r.scheduleParallelCondition(wait); err != nil {
			return 0, err
		}
	}
	return closed, nil
}

func (r *workflowReplay) advanceParallelConditionClock(clock time.Time, source workflowcontext.Source) error {
	if !clock.IsZero() {
		if clock.Before(r.now) {
			return r.conditionMismatch("condition_wait_resolution_clock_invalid", "recorded condition resolution moved the replay clock backwards", source)
		}
		r.now = clock
	}
	return nil
}
