package worker

import (
	"errors"
	"runtime/debug"
	"time"

	"go.durable-workflow.com/sdk/internal/workflowcontext"
)

type parallelBranchEvent struct {
	wait *workflowCommand
	err  error
}

type parallelTimerBranch struct {
	events chan parallelBranchEvent
	resume chan error
	done   chan struct{}
}

func (r *workflowReplay) startParallelBranch(parent workflowcontext.Context, callback func(workflowcontext.Context) error) parallelTimerBranch {
	branch := parallelTimerBranch{
		events: make(chan parallelBranchEvent), resume: make(chan error), done: make(chan struct{}),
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
		ctx := workflowcontext.TimerBranch(parent, func(duration time.Duration, source workflowcontext.Source) error {
			if waited {
				invalid = errors.New("a parallel timer branch can wait only once")
				return invalid
			}
			waited = true
			delay, err := r.timerDelay(duration)
			if err != nil {
				invalid = err
				return err
			}
			branch.events <- parallelBranchEvent{wait: &workflowCommand{
				Type: "start_timer", DelaySeconds: delay, source: source,
			}}
			return <-branch.resume
		})
		result.err = callback(ctx)
	}()
	return branch
}

func (branch parallelTimerBranch) join(resumeError error) error {
	branch.resume <- resumeError
	result := <-branch.events
	<-branch.done
	return result.err
}

func (r *workflowReplay) parallel(parent workflowcontext.Context, callbacks []func(workflowcontext.Context) error, source workflowcontext.Source) error {
	if err := r.canRun(); err != nil {
		return err
	}
	if len(r.turns) != 0 || r.cancellation != nil || len(r.updateHandlers) != 0 || r.claimedUpdate != nil {
		r.fault = errors.New("parallel timer branches require an untracked workflow without update handlers or cancellation delivery")
		return r.fault
	}
	if len(callbacks) > parallelBatchLimit {
		r.fault = errors.New("workflow parallel branch count exceeds the command batch limit")
		return r.fault
	}

	var parked []parallelTimerBranch
	var commands []*workflowCommand
	r.runningParallel = true
	defer func() {
		for _, branch := range parked {
			_ = branch.join(errWorkflowSuspended)
		}
		r.runningParallel = false
	}()
	for _, callback := range callbacks {
		select {
		case <-r.unwind:
			return errWorkflowSuspended
		default:
		}
		branch := r.startParallelBranch(parent, callback)
		event := <-branch.events
		if event.wait != nil {
			parked = append(parked, branch)
			commands = append(commands, event.wait)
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
	if len(commands) == 0 {
		return nil
	}
	if err := r.parallelTimers(commands, source); err != nil {
		return err
	}
	var first error
	for len(parked) != 0 {
		branch := parked[0]
		parked = parked[1:]
		if err := r.parallelBranchError(branch.join(nil)); first == nil {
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
