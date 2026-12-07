package worker

import (
	"errors"
	"runtime/debug"
	"time"

	"go.durable-workflow.com/sdk/internal/workflowcontext"
)

type parallelBranchEvent struct {
	wait      *workflowCommand
	condition *parallelConditionWait
	err       error
}

type parallelBranchResult struct {
	satisfied bool
	err       error
}

type parallelBranch struct {
	events chan parallelBranchEvent
	resume chan parallelBranchResult
	done   chan struct{}
}

func (r *workflowReplay) startParallelBranch(parent workflowcontext.Context, callback func(workflowcontext.Context) error, position conditionBranch) parallelBranch {
	branch := parallelBranch{
		events: make(chan parallelBranchEvent), resume: make(chan parallelBranchResult), done: make(chan struct{}),
	}
	go func() {
		defer close(branch.done)
		result := parallelBranchEvent{err: errors.New("parallel workflow branch ended without returning")}
		var invalid error
		defer func() {
			if value := recover(); value != nil {
				result.err = &workflowPanicError{value: value, stack: string(debug.Stack())}
			} else if invalid != nil {
				result.err = invalid
			}
			branch.events <- result
		}()
		var waited bool
		beginWait := func() error {
			if r.evaluatingCondition {
				r.fault = errors.New("condition predicates cannot issue workflow commands")
				return r.fault
			}
			if waited {
				invalid = errors.New("a parallel branch can wait only once")
				return invalid
			}
			waited = true
			return nil
		}
		sleep := func(duration time.Duration, source workflowcontext.Source) error {
			if err := beginWait(); err != nil {
				return err
			}
			delay, err := r.timerDelay(duration)
			if err != nil {
				invalid = err
				return err
			}
			branch.events <- parallelBranchEvent{wait: &workflowCommand{
				Type: "start_timer", DelaySeconds: delay, source: source,
			}}
			return (<-branch.resume).err
		}
		condition := func(options workflowcontext.Condition, predicate func() bool, _ workflowcontext.ReadOnlyContext, source workflowcontext.Source) (bool, error) {
			if err := beginWait(); err != nil {
				return false, err
			}
			fields, err := makeCondition(options, conditionOccurrence([]conditionBranch{position}, 0))
			if err == nil && predicate == nil {
				err = errors.New("condition requires a predicate")
			}
			if err != nil {
				invalid = err
				return false, err
			}
			if r.evaluateCondition(predicate) || r.fault != nil {
				return r.fault == nil, r.fault
			}
			wait := &parallelConditionWait{fields: fields, predicate: predicate, budget: options.Timeout, source: source}
			branch.events <- parallelBranchEvent{condition: wait}
			result := <-branch.resume
			return result.satisfied, result.err
		}
		result.err = callback(workflowcontext.ParallelBranch(parent, sleep, condition))
	}()
	return branch
}

func (branch parallelBranch) join(result parallelBranchResult) error {
	branch.resume <- result
	event := <-branch.events
	<-branch.done
	return event.err
}

func (r *workflowReplay) parallel(parent workflowcontext.Context, callbacks []func(workflowcontext.Context) error, source workflowcontext.Source) error {
	if err := r.canRun(); err != nil {
		return err
	}
	if len(r.turns) != 0 || r.cancellation != nil || len(r.updateHandlers) != 0 || r.claimedUpdate != nil {
		r.fault = errors.New("parallel branches require an untracked workflow without update handlers or cancellation delivery")
		return r.fault
	}
	if len(callbacks) > parallelBatchLimit {
		r.fault = errors.New("workflow parallel branch count exceeds the command batch limit")
		return r.fault
	}

	var parked []parallelBranch
	var commands []*workflowCommand
	var conditions []*parallelConditionWait
	ordinal := r.nextParallel
	r.nextParallel++
	r.runningParallel = true
	defer func() {
		for _, branch := range parked {
			_ = branch.join(parallelBranchResult{err: errWorkflowSuspended})
		}
		r.runningParallel = false
	}()
	for index, callback := range callbacks {
		select {
		case <-r.unwind:
			return errWorkflowSuspended
		default:
		}
		branch := r.startParallelBranch(parent, callback, conditionBranch{Group: ordinal, Child: uint64(index)})
		event := <-branch.events
		if event.wait != nil {
			parked = append(parked, branch)
			commands = append(commands, event.wait)
		} else if event.condition != nil {
			parked = append(parked, branch)
			conditions = append(conditions, event.condition)
		} else {
			<-branch.done
			if event.err != nil {
				return r.parallelBranchError(event.err)
			}
		}
		if r.fault != nil {
			return r.fault
		}
	}
	if len(parked) == 0 {
		return nil
	}
	if len(commands) != 0 && len(conditions) != 0 {
		r.fault = errors.New("parallel groups must use one kind of wait")
		return r.fault
	}
	if len(conditions) != 0 {
		if err := r.parallelConditions(parent.ReadOnly(), conditions, source); err != nil {
			return err
		}
	} else {
		if err := r.parallelTimers(commands, source); err != nil {
			return err
		}
	}
	var first error
	for index := 0; len(parked) != 0; index++ {
		branch := parked[0]
		parked = parked[1:]
		result := parallelBranchResult{}
		if len(conditions) != 0 {
			result.satisfied = conditions[index].satisfied
		}
		if err := r.parallelBranchError(branch.join(result)); first == nil {
			first = err
		}
	}
	return first
}

func (r *workflowReplay) parallelBranchError(err error) error {
	var panicError *workflowPanicError
	if errors.As(err, &panicError) {
		r.fault = panicError
	}
	return err
}

func (r *workflowReplay) parallelTimers(commands []*workflowCommand, source workflowcontext.Source) error {
	count := len(commands)
	base := r.nextSequence()
	if r.cursor == len(r.steps) {
		if len(r.prefix)+count > parallelBatchLimit {
			r.fault = errors.New("workflow parallel timers exceed the command batch limit")
			return r.fault
		}
		for index, command := range commands {
			command.Sequence = base + index
			command.parallelGroup = (parallelTimerMember{base: base, size: count, index: index}).wire()
			r.prefix = append(r.prefix, *command)
		}
		return r.yield(nil)
	}
	if count > len(r.steps)-r.cursor {
		return r.wrongCommand("parallel timers", r.steps[r.cursor].kind(), source)
	}
	var barrier time.Time
	complete := true
	for index, command := range commands {
		step := r.steps[r.cursor+index]
		member := parallelTimerMember{base: base, size: count, index: index}
		if step.kind() != "timer" || step.parallelTimer != member || step.delay != command.DelaySeconds {
			mismatch := shapeMismatch(base+index, "parallel timer", step.kind(), "parallel_timer_mismatch",
				"workflow changed a recorded timer or its parallel group", command.source)
			mismatch.HistorySequence = step.openedAt
			r.fault = mismatch
			return mismatch
		}
		if step.resolved.IsZero() {
			complete = false
		}
		if step.resolved.After(barrier) {
			barrier = step.resolved
		}
	}
	if !complete {
		return r.yield(nil)
	}
	for range commands {
		if err := r.advance(barrier); err != nil {
			return err
		}
	}
	return nil
}
