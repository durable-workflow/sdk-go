package worker

import (
	"errors"
	"fmt"
	"runtime/debug"
	"slices"
	"time"

	"go.durable-workflow.com/sdk/internal/workflowcontext"
)

type parallelBranchEvent struct {
	wait      *workflowCommand
	options   workflowcontext.ActivityOptions
	child     workflowcontext.ChildWorkflowOptions
	nested    *nestedGroup
	condition *parallelConditionWait
	err       error
}

type parallelBranchResult struct {
	satisfied bool
	activity  *activityStep
	child     *childStep
	nested    []replayStep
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
		var localActivity func(string, string, workflowcontext.ActivityOptions, any, workflowcontext.Source) error
		if r.preparedGroups() || r.offline {
			// Native admits a group's local members with its other members.
			localActivity = func(name, arguments string, options workflowcontext.ActivityOptions, destination any, source workflowcontext.Source) error {
				if err := beginWait(); err != nil {
					return err
				}
				if options.CancellationPolicy != "" {
					invalid = errors.New("parallel local activities do not support cancellation policies")
					return invalid
				}
				command := localDescriptor(name, arguments, options, rootScope)
				command.Type, command.source = preparedLocalGroupCommand, source
				branch.events <- parallelBranchEvent{wait: &command, options: options}
				result := <-branch.resume
				if result.err != nil {
					return result.err
				}
				return r.decodeActivityResult(result.activity, destination)
			}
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
			if err := r.checkChildOptions(options); err != nil {
				return err
			}
			command := childWorkflowCommand(name, arguments, options, source)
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
			fields, err := makeCondition(options, r.conditionOccurrence([]conditionBranch{position}, 0))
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
		nested := func(ctx workflowcontext.Context, callbacks []func(workflowcontext.Context) error, _ workflowcontext.Source) error {
			if r.evaluatingCondition {
				r.fault = errors.New("condition predicates cannot issue workflow commands")
				return r.fault
			}
			if waited {
				invalid = errors.New("a parallel branch can wait only once")
				return invalid
			}
			if workflowcontext.ParallelPolicy(ctx) != "" {
				invalid = errors.New("a nested parallel group takes the outermost group's failure policy, not its own")
				return invalid
			}
			group, err := r.collectNested(ctx, callbacks)
			if err != nil || group == nil {
				return err
			}
			waited = true
			branch.events <- parallelBranchEvent{nested: group}
			result := <-branch.resume
			if result.err != nil {
				group.abandon(result.err)
				return result.err
			}
			return r.resumeBranches(group.parked, group.waits, result.nested)
		}
		result.err = callback(workflowcontext.ParallelBranch(parent, sleep, activity, localActivity, child, condition, nested))
	}()
	return branch
}

// nestedGroup is a Parallel call inside a branch. Its leaves join the
// enclosing group's barrier, with their full group path.
type nestedGroup struct {
	parked []parallelBranch
	waits  []parallelBranchEvent
}

func (group *nestedGroup) abandon(err error) {
	for _, branch := range group.parked {
		_ = branch.join(parallelBranchResult{err: err})
	}
	group.parked = nil
}

// collectNested runs a nested group's branches to their waits. It returns
// nil when no branch waits.
func (r *workflowReplay) collectNested(parent workflowcontext.Context, callbacks []func(workflowcontext.Context) error) (*nestedGroup, error) {
	if len(callbacks) > parallelBatchLimit {
		r.fault = errors.New("workflow parallel branch count exceeds the command batch limit")
		return nil, r.fault
	}
	group := &nestedGroup{}
	for _, callback := range callbacks {
		select {
		case <-r.unwind:
			group.abandon(errWorkflowSuspended)
			return nil, errWorkflowSuspended
		default:
		}
		branch := r.startParallelBranch(parent, callback, conditionBranch{})
		event := <-branch.events
		switch {
		case event.wait != nil || event.nested != nil:
			group.parked = append(group.parked, branch)
			group.waits = append(group.waits, event)
		case event.condition != nil:
			group.parked = append(group.parked, branch)
			group.abandon(errWorkflowSuspended)
			r.fault = errors.New("nested parallel groups cannot hold condition waits")
			return nil, r.fault
		default:
			<-branch.done
			if event.err != nil {
				group.abandon(errWorkflowSuspended)
				return nil, r.parallelBranchError(event.err)
			}
		}
		if r.fault != nil {
			group.abandon(errWorkflowSuspended)
			return nil, r.fault
		}
	}
	if len(group.parked) == 0 {
		return nil, nil
	}
	return group, nil
}

// resumeBranches gives each parked branch its outcomes, in authored order:
// one step for a leaf, or the leaves of its nested group.
func (r *workflowReplay) resumeBranches(parked []parallelBranch, waits []parallelBranchEvent, outcomes []replayStep) error {
	var first error
	offset := 0
	for index, branch := range parked {
		count := waits[index].leafCount()
		result := parallelBranchResult{}
		if waits[index].nested != nil {
			result.nested = outcomes[offset : offset+count]
		} else {
			result.activity, result.child = outcomes[offset].activity, outcomes[offset].child
			// Only a settled group resumes a failed member.
			result.err = stepFailure(outcomes[offset])
		}
		offset += count
		if err := r.parallelBranchError(branch.join(result)); first == nil {
			first = err
		}
	}
	return first
}

// stepFailure is a recorded activity or child failure, or nil.
func stepFailure(step replayStep) error {
	if step.activity != nil && step.activity.failure != nil {
		return step.activity.failure
	}
	if step.child != nil && step.child.failure != nil {
		return step.child.failure
	}
	return nil
}

func (event parallelBranchEvent) leafCount() int {
	if event.nested == nil {
		return 1
	}
	count := 0
	for _, wait := range event.nested.waits {
		count += wait.leafCount()
	}
	return count
}

// groupKind is a group's kind: its leaves' one kind, or "mixed".
func groupKind(waits []parallelBranchEvent) string {
	kind := ""
	for _, wait := range waits {
		next := ""
		if wait.nested != nil {
			next = groupKind(wait.nested.waits)
		} else {
			next = wait.leafKind()
		}
		if kind == "" {
			kind = next
		} else if kind != next {
			return "mixed"
		}
	}
	return kind
}

// flattenGroup lists a group's leaves in authored order with each leaf's
// group path, outermost frame first. A nested group starts at its first
// leaf's sequence, as in the PHP, Python and Rust SDKs.
func flattenGroup(waits []parallelBranchEvent, base int) ([]parallelBranchEvent, [][]parallelGroupFrame) {
	size := 0
	for _, wait := range waits {
		size += wait.leafCount()
	}
	kind := groupKind(waits)
	frame := func(index int) parallelGroupFrame {
		return parallelGroupFrame{
			ID: fmt.Sprintf("%s:%d:%d", parallelBarrierPrefix(kind), base, size), Kind: kind, Base: base, Size: size, Index: &index,
		}
	}
	var leaves []parallelBranchEvent
	var paths [][]parallelGroupFrame
	for _, wait := range waits {
		offset := len(leaves)
		if wait.nested == nil {
			leaves = append(leaves, wait)
			paths = append(paths, []parallelGroupFrame{frame(offset)})
			continue
		}
		inner, innerPaths := flattenGroup(wait.nested.waits, base+offset)
		for index := range inner {
			leaves = append(leaves, inner[index])
			paths = append(paths, append([]parallelGroupFrame{frame(offset + index)}, innerPaths[index]...))
		}
	}
	return leaves, paths
}

// leafKind is the kind of a branch's durable wait.
func (event parallelBranchEvent) leafKind() string {
	switch event.wait.Type {
	case "schedule_activity", preparedLocalGroupCommand:
		return "activity"
	case "start_child_workflow":
		return "child"
	}
	return "timer"
}

// groupLeafCommand is a group leaf's command at base+index with its group
// path. Native admits a local member without a sequence: the group gives
// it one.
func groupLeafCommand(entry parallelBranchEvent, base, index int, path []parallelGroupFrame) workflowCommand {
	command := *entry.wait
	command.Sequence = base + index
	if command.Type == preparedLocalGroupCommand {
		command.Sequence = 0
	}
	command.parallelGroup = parallelGroup{parallelGroupFrame: path[len(path)-1], Path: path}
	return command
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

	policy := workflowcontext.ParallelPolicy(parent)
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
		if event.wait != nil || event.nested != nil {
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
	if len(conditions) != 0 && policy != "" {
		r.fault = errors.New("parallel condition groups take no failure policy")
		return r.fault
	}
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
		outcomes, err := r.parallelBarrier(waits, policy, source)
		if err != nil {
			return err
		}
		resume := parked
		parked = nil
		return r.resumeBranches(resume, waits, outcomes)
	}
	var first error
	for index := 0; len(parked) != 0; index++ {
		branch := parked[0]
		parked = parked[1:]
		result := parallelBranchResult{satisfied: conditions[index].satisfied}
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

func (r *workflowReplay) parallelBarrier(waits []parallelBranchEvent, policy string, source workflowcontext.Source) ([]replayStep, error) {
	base := r.nextSequence()
	waits, paths := flattenGroup(waits, base)
	// Every frame of a leaf's path names the policy: Native requires a
	// path's frames to agree on it, and a nested group takes the
	// outermost group's.
	for _, path := range paths {
		for i := range path {
			path[i].Policy = policy
		}
	}
	count := len(waits)
	kind := paths[0][0].Kind
	children, locals := false, false
	for _, entry := range waits {
		children = children || entry.leafKind() == "child"
		locals = locals || entry.wait.Type == preparedLocalGroupCommand
	}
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
		if policy != "" && !r.offline && !slices.Contains(r.groupPolicies, policy) {
			r.fault = fmt.Errorf("parallel_group_policy_unavailable: this worker didn't register the %s parallel group policy, which the Server must advertise in parallel_group_policies", policy)
			return nil, r.fault
		}
		if len(r.prefix)+count > parallelBatchLimit {
			r.fault = errors.New("workflow parallel barrier exceeds the command batch limit")
			return nil, r.fault
		}
		commands := make([]workflowCommand, 0, count)
		for index, entry := range waits {
			command := groupLeafCommand(entry, base, index, paths[index])
			commands = append(commands, command)
		}
		if locals {
			return nil, r.admitLocalGroup(base, commands)
		}
		r.prefix = append(r.prefix, commands...)
		return nil, r.yield(nil)
	}
	if count > len(r.steps)-r.cursor {
		return nil, r.wrongCommand("parallel "+kind, r.steps[r.cursor].kind(), source)
	}
	steps := r.steps[r.cursor : r.cursor+count]
	for index, entry := range waits {
		command, step, leaf := entry.wait, steps[index], entry.leafKind()
		member := parallelBarrierMember{
			parallelPosition: parallelPosition{base: base, size: count, index: index}, kind: kind, nest: nestKey(paths[index][1:]),
			policy: policy,
		}
		matches := stepLeafKind(step) == leaf && step.parallelBarrier == member
		local := command.Type == preparedLocalGroupCommand
		if local {
			matches = step.activity != nil && step.activity.local && step.parallelBarrier == member &&
				step.activity.matchesLocal(command.ActivityType, entry.options)
		}
		switch {
		case local:
		case leaf == "activity":
			matches = matches && step.activity.matches(command.ActivityType, entry.options)
		case leaf == "child":
			identity := step.child.identity
			matches = matches && identity.WorkflowType == command.WorkflowType && identity.RequestedID == entry.child.WorkflowID &&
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
		if step.activity != nil {
			kind := "activity"
			if local {
				kind = "local activity"
			}
			if err := r.checkArguments(step.activity, kind, base+index, command.Arguments.Blob, command.source); err != nil {
				return nil, err
			}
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
	if !outcome.failed && !r.offline && !r.observing {
		// The claim runs the group's local members that have no outcome.
		var pending []preparedCall
		for index, entry := range waits {
			step := steps[index]
			if entry.wait.Type != preparedLocalGroupCommand || !step.resolved.IsZero() || step.activity.stop != nil {
				continue
			}
			descriptor := groupLeafCommand(entry, base, index, paths[index])
			descriptor.Type, descriptor.Sequence = localActivityCommand, 0
			pending = append(pending, r.pendingLocal(step, base+index, descriptor))
		}
		if len(pending) != 0 {
			if r.claimedUpdate != nil {
				return nil, r.yield(nil)
			}
			if r.prepared == nil || r.local == nil {
				r.fault = errors.New("a recorded Parallel local activity has no outcome, and this worker did not negotiate prepared_local_activities")
				return nil, r.fault
			}
			r.preparedIntent = &preparedIntent{calls: pending}
			return nil, r.yield(nil)
		}
	}
	if outcome.sequence == 0 {
		return nil, r.yield(nil)
	}
	barrier := steps[outcome.member].resolved
	if !outcome.failed {
		// A settled member's failure, like a timer's fire time, can follow
		// the event that closed the group.
		// A timer's fire time can follow the event that closed the group.
		for _, step := range steps {
			if (step.activity == nil && step.child == nil || policy == groupPolicySettle) && step.resolved.After(barrier) {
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
