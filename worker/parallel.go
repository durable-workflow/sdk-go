package worker

import (
	"errors"
	"runtime/debug"
	"time"

	"go.durable-workflow.com/sdk/internal/workflowcontext"
)

type parallelBranchEvent struct {
	wait      *workflowCommand
	options   workflowcontext.ActivityOptions
	child     workflowcontext.ChildWorkflowOptions
	condition *parallelConditionWait
	err       error
}

type parallelBranchResult struct {
	satisfied bool
	activity  *activityStep
	child     *childStep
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
		activity := func(name, arguments string, options workflowcontext.ActivityOptions, destination any, source workflowcontext.Source) error {
			if err := beginWait(); err != nil {
				return err
			}
			if options.CancellationPolicy != "" {
				invalid = errors.New("parallel activities do not support explicit cancellation policies")
				return invalid
			}
			command := activityCommand(name, arguments, options, source)
			branch.events <- parallelBranchEvent{wait: &command, options: options}
			result := <-branch.resume
			if result.err != nil {
				return result.err
			}
			return r.decodeActivityResult(result.activity, destination)
		}
		child := func(name, arguments string, options workflowcontext.ChildWorkflowOptions, destination any, source workflowcontext.Source) error {
			if err := beginWait(); err != nil {
				return err
			}
			if options.CancellationPolicy != "" {
				invalid = errors.New("parallel child workflows do not support explicit cancellation policies")
				return invalid
			}
			if options.ParentClosePolicy == "request_cancellation" && !r.cooperativeCancellation && !r.offline {
				r.fault = errors.New("child workflow cancellation policy requires a negotiated cooperative worker")
				return r.fault
			}
			command := workflowCommand{
				Type: "start_child_workflow", WorkflowType: name, Arguments: &avroEnvelope{Codec: "avro", Blob: arguments},
				ParentClosePolicy: options.ParentClosePolicy, source: source,
			}
			branch.events <- parallelBranchEvent{wait: &command, child: options}
			result := <-branch.resume
			if result.err != nil {
				return result.err
			}
			return r.decodeChildResult(result.child, destination)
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
		result.err = callback(workflowcontext.ParallelBranch(parent, sleep, activity, child, condition))
	}()
	return branch
}

// leafKind is the kind of a branch's durable wait.
func (event parallelBranchEvent) leafKind() string {
	switch event.wait.Type {
	case "schedule_activity":
		return "activity"
	case "start_child_workflow":
		return "child"
	}
	return "timer"
}

// stepLeafKind is the leaf kind of a recorded group member.
func stepLeafKind(step replayStep) string {
	if step.child != nil {
		return "child"
	}
	return step.kind()
}

// decodeChildResult decodes a grouped child's recorded result.
func (r *workflowReplay) decodeChildResult(child *childStep, destination any) error {
	if err := child.result.Decode(destination); err != nil {
		r.fault = &workflowHistoryDecodeError{
			event: "ChildRunCompleted", sequence: child.resultSequence, reason: "payload_type_mismatch", cause: err,
		}
		return r.fault
	}
	return nil
}

// errChildGroupCancellation refuses cancellation delivery at a group that
// holds a child workflow, which Native refuses as
// cancellation_delivery_boundary_not_available.
var errChildGroupCancellation = errors.New("cancellation can't be delivered while a parallel group with a child workflow waits")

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
	if err := r.scopeMember(workflowcontext.ScopeID(parent), "a parallel group"); err != nil {
		return err
	}
	if len(callbacks) > parallelBatchLimit {
		r.fault = errors.New("workflow parallel branch count exceeds the command batch limit")
		return r.fault
	}

	var parked []parallelBranch
	var waits []parallelBranchEvent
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
			waits = append(waits, event)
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
	if len(waits) != 0 && len(conditions) != 0 {
		r.fault = errors.New("parallel groups cannot mix condition waits with activities or timers")
		return r.fault
	}
	var outcomes []replayStep
	if len(conditions) != 0 && (len(r.updateHandlers) != 0 || r.claimedUpdate != nil) {
		// An update can change what a sibling predicate reads. Native has
		// no group-level condition re-evaluation after an update yet.
		r.fault = errors.New("parallel condition groups require a workflow without update handlers")
		return r.fault
	}
	if len(conditions) != 0 && r.cancellation != nil {
		// Native delivers cancellation to activity and timer groups only.
		r.fault = errors.New("parallel condition groups require a workflow without cancellation delivery")
		return r.fault
	}
	if len(conditions) != 0 {
		if err := r.parallelConditions(parent.ReadOnly(), conditions, source); err != nil {
			return err
		}
	} else {
		var err error
		outcomes, err = r.parallelBarrier(waits, source)
		if err != nil {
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
		} else {
			result.activity, result.child = outcomes[index].activity, outcomes[index].child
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

func (r *workflowReplay) parallelBarrier(waits []parallelBranchEvent, source workflowcontext.Source) ([]replayStep, error) {
	count := len(waits)
	kind := waits[0].leafKind()
	children := false
	for _, entry := range waits {
		if entry.leafKind() != kind {
			kind = "mixed"
		}
		children = children || entry.leafKind() == "child"
	}

	base := r.nextSequence()
	if cancelled, err := r.groupCancellation(base, count, waits[0].wait.source); cancelled {
		return nil, err
	}
	if r.cursor == len(r.steps) {
		if children && r.cancellation != nil && r.cancellation.delivery == 0 {
			r.fault = errChildGroupCancellation
			return nil, r.fault
		}
		if err := r.requestGroupCancellation(base, count); err != nil {
			return nil, err
		}
		if len(r.prefix)+count > parallelBatchLimit {
			r.fault = errors.New("workflow parallel barrier exceeds the command batch limit")
			return nil, r.fault
		}
		for index, entry := range waits {
			command := entry.wait
			command.Sequence = base + index
			command.parallelGroup = (parallelBarrierMember{
				parallelPosition: parallelPosition{base: base, size: count, index: index}, kind: kind,
			}).wire()
			r.prefix = append(r.prefix, *command)
		}
		return nil, r.yield(nil)
	}
	if count > len(r.steps)-r.cursor {
		return nil, r.wrongCommand("parallel "+kind, r.steps[r.cursor].kind(), source)
	}
	steps := r.steps[r.cursor : r.cursor+count]
	for index, entry := range waits {
		command, step, leaf := entry.wait, steps[index], entry.leafKind()
		member := parallelBarrierMember{parallelPosition: parallelPosition{base: base, size: count, index: index}, kind: kind}
		matches := stepLeafKind(step) == leaf && step.parallelBarrier == member
		switch leaf {
		case "activity":
			matches = matches && step.activity.matches(command.ActivityType, command.Arguments.Blob, entry.options)
		case "child":
			identity := step.child.identity
			matches = matches && identity.WorkflowType == command.WorkflowType && identity.RequestedID == "" &&
				childPolicy(identity.ParentClose) == childPolicy(entry.child.ParentClosePolicy) &&
				childPolicy(identity.Cancellation) == childPolicy(entry.child.CancellationPolicy)
		default:
			matches = matches && step.delay == command.DelaySeconds
		}
		if !matches {
			mismatch := shapeMismatch(base+index, "parallel "+leaf, step.kind(), "parallel_"+leaf+"_mismatch",
				"workflow changed a recorded "+leaf+" or its parallel group", command.source)
			mismatch.HistorySequence = step.openedAt
			r.fault = mismatch
			return nil, mismatch
		}
	}
	outcome := barrierOutcome(steps)
	if cancel := r.cancellation; cancel != nil && cancel.delivery == 0 &&
		(outcome.sequence == 0 || outcome.sequence >= cancel.request) {
		if children {
			r.fault = errChildGroupCancellation
			return nil, r.fault
		}
		return nil, r.requestGroupCancellation(base, count)
	}
	if outcome.sequence == 0 {
		return nil, r.yield(nil)
	}
	barrier := steps[outcome.member].resolved
	if !outcome.failed {
		// A timer's fire time can follow the event that closed the group.
		for _, step := range steps {
			if step.activity == nil && step.child == nil && step.resolved.After(barrier) {
				barrier = step.resolved
			}
		}
	}
	for range waits {
		if err := r.advance(barrier); err != nil {
			return nil, err
		}
	}
	if outcome.failed {
		if child := steps[outcome.member].child; child != nil {
			return nil, child.failure
		}
		return nil, steps[outcome.member].activity.failure
	}
	return steps, nil
}
