package worker

import (
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"go.durable-workflow.com/sdk/internal/workflowcontext"
)

const cancelSelectionCommand = "cancel_selection_operation"

func selectionKeyOf(member workflowcontext.SelectMember) string {
	if member.Kind == "signal" {
		encoded, _ := json.Marshal(member.Name)
		return string(encoded)
	}
	return `"` + member.Kind + `"`
}

// selectionLeaf is one command sequence of a selection: a member, or one
// child of a group member.
type selectionLeaf struct {
	workflowcontext.SelectMember
	planned selectionMember
}

// selectionCondition is a condition member's authored wait.
type selectionCondition struct {
	member    int
	position  int
	fields    conditionFields
	predicate func() bool
	budget    time.Duration
	wokenAt   time.Time // when the last signal that woke it arrived
}

func (r *workflowReplay) selectMembers(members []workflowcontext.SelectMember, view workflowcontext.ReadOnlyContext, source workflowcontext.Source) (workflowcontext.Selection, error) {
	var result workflowcontext.Selection
	if err := r.canRun(); err != nil {
		return result, err
	}
	if err := r.scopeMember(r.takeScope(), "a selection"); err != nil {
		return result, err
	}
	if len(members) != selectionSize {
		r.fault = errors.New("workflow selection has an unsupported member pair")
		return result, r.fault
	}
	group, admitted := selectionPair(members[0].Kind, members[1].Kind)
	if !admitted || selectionKeyOf(members[0]) == selectionKeyOf(members[1]) {
		r.fault = errors.New("workflow selection has an unsupported member pair")
		return result, r.fault
	}
	if selectionPairAdded(members[0].Kind, members[1].Kind) && !r.admitsSelectionPair(members[0].Kind, members[1].Kind) {
		decided, err := r.decidedByCondition(members, view)
		if err != nil {
			return result, err
		}
		if !decided {
			// Refused before anything starts, as workflow.Select refuses an
			// unknown pair. Nothing is recorded.
			return result, fmt.Errorf("workflow selection of a %s and a %s requires a Server that lists the pair in "+
				"selection_member_pairs (Native 3.67.0 or later)", members[0].Kind, members[1].Kind)
		}
	}
	base := r.nextSequence()
	var leaves []selectionLeaf
	var condition *selectionCondition
	waits := false
	for index, member := range members {
		children := []workflowcontext.SelectMember{member}
		if member.Kind == "group" {
			children = member.Group
		}
		if len(children) == 0 || len(leaves)+len(children) > parallelBatchLimit {
			r.fault = errors.New("workflow selection group has no children or exceeds the command batch limit")
			return result, r.fault
		}
		memberBase := base + len(leaves)
		for _, child := range children {
			if member.Kind == "group" && child.Kind != "child" {
				r.fault = errors.New("workflow selection group holds a member that is not a child workflow")
				return result, r.fault
			}
			leaves = append(leaves, selectionLeaf{SelectMember: child, planned: selectionMember{
				base: base, index: len(leaves), member: index, memberBase: memberBase, memberSize: len(children),
				key: selectionKeyOf(member), kind: member.Kind, group: group,
			}})
		}
		switch member.Kind {
		case "child", "signal", "group":
			waits = true
		case "condition":
			waits = true
			condition = &selectionCondition{member: index, position: len(leaves) - 1, predicate: member.Predicate, budget: member.Condition.Timeout}
		}
	}
	for index := range leaves {
		leaves[index].planned.size = len(leaves)
	}
	delays := make([]int64, len(leaves))
	for index, leaf := range leaves {
		if leaf.Kind == "timer" {
			delay, err := r.timerDelay(leaf.Delay)
			if err != nil {
				r.fault = err
				return result, err
			}
			delays[index] = delay
		}
	}
	if waits && r.cancellation != nil {
		// Native delivers cancellation to activity/timer selections only.
		r.fault = errors.New("child, signal and condition selections require a workflow without cancellation delivery")
		return result, r.fault
	}
	if waits {
		winner, err := r.decidedBySignal(members, source)
		if err != nil || winner >= 0 {
			if err == nil {
				result.Winner, result.Cancel = winner, cancelUnstarted(members[1-winner])
			}
			return result, err
		}
	}
	if condition != nil {
		won, err := r.prepareSelectionCondition(condition, members[condition.member], view, base, source)
		if err != nil || won {
			result.Winner, result.Satisfied = condition.member, true
			result.Cancel = cancelUnstarted(members[1-condition.member])
			return result, err
		}
	}
	if waits && r.cursor == len(r.steps) && r.awaitsDecision(members) {
		return result, r.yield(nil)
	}
	if cancelled, err := r.groupCancellation(base, len(leaves), source); cancelled {
		return result, err
	}
	if r.cursor == len(r.steps) {
		return result, r.scheduleSelection(leaves, delays, condition, source)
	}
	block, complete := selectionSteps(r.steps, r.cursor+1)
	matches := complete && len(block) == len(leaves)
	for index, leaf := range leaves {
		if !matches {
			break
		}
		step := block[index]
		matches = step.selection == leaf.planned
		switch leaf.Kind {
		case "activity":
			matches = matches && step.activity != nil && step.activity.matches(leaf.Name, leaf.Activity)
		case "timer":
			matches = matches && step.delay == delays[index]
		case "child":
			matches = matches && step.child != nil && step.child.identity.WorkflowType == leaf.Name &&
				step.child.identity.RequestedID == leaf.Child.WorkflowID && childPolicy(step.child.identity.Cancellation) == "abandon" &&
				childPolicy(step.child.identity.ParentClose) == childPolicy(leaf.Child.ParentClosePolicy)
		case "signal":
			matches = matches && step.signal != nil && step.signal.name == leaf.Name
		case "condition":
			matches = matches && step.condition != nil
			if matches {
				// A replay keeps the recorded deadline policy.
				condition.fields.follow(step.condition.Occurrence)
				condition.fields.Policy, condition.fields.Budget = step.condition.Policy, step.condition.Budget
				if err := r.matchCondition(condition.fields, *step.condition, condition.budget, source); err != nil {
					return result, err
				}
			}
		}
	}
	if !matches {
		return result, r.wrongCommand("recorded selection", r.steps[r.cursor].kind(), source)
	}
	for index, leaf := range leaves {
		if leaf.Kind != "activity" {
			continue
		}
		if err := r.checkArguments(block[index].activity, "activity", base+index, leaf.Arguments, source); err != nil {
			return result, err
		}
	}
	history := block[0].selectionHistory
	if cancel := r.cancellation; cancel != nil && cancel.delivery == 0 &&
		(history.resolvedAt == 0 || history.resolvedAt >= cancel.request) {
		return result, r.requestGroupCancellation(base, len(leaves))
	}
	span := len(leaves)
	liveCondition := false
	if condition != nil {
		var err error
		span, liveCondition, err = r.selectionConditionWakes(condition, history, view, span, source)
		if err != nil || r.suspended {
			return result, err
		}
	}
	winnerIndex := history.winner
	if liveCondition {
		winnerIndex = condition.member
	} else if history.resolvedAt == 0 {
		// A claimed signal wins when this task applies it: the Server
		// records the winner on completion.
		winnerIndex = -1
		for _, step := range block {
			if step.signal != nil && step.signal.pendingApplication {
				winnerIndex = step.selection.member
			}
		}
	}
	if winnerIndex < 0 || (!liveCondition && history.resolvedAt != 0 && len(r.turns) != 0 && !history.applied) {
		return result, r.yield(nil)
	}
	result.Winner = winnerIndex
	clock := r.now
	switch {
	case liveCondition:
		result.Satisfied = true
		clock = condition.fields.clockAfterInput(r.now, condition.wokenAt, time.Time{})
	case history.resolvedAt == 0:
		// A live signal winner.
		for _, step := range block {
			if step.selection.member == winnerIndex {
				clock = step.resolved
				if err := step.signal.input.Decode(members[winnerIndex].Destination); err != nil {
					r.fault = &workflowHistoryDecodeError{
						event: "SignalReceived", sequence: step.signal.receiptSequence, reason: "payload_type_mismatch", cause: err,
					}
					return result, r.fault
				}
			}
		}
	default:
		var err error
		clock, err = r.selectionWinnerOutcome(&result, members[winnerIndex], block, history, condition)
		if err != nil {
			return result, err
		}
	}
	for range span {
		if err := r.advance(clock); err != nil {
			return result, err
		}
	}
	// The loser's first command sequence. An activity or timer member
	// spans one sequence.
	loser := block[0]
	if winnerIndex == 0 {
		loser = block[len(block)-1]
	}
	if kind := loser.selection.kind; kind != "activity" && kind != "timer" {
		result.Cancel = func(workflowcontext.Source) error {
			return errLoserStays
		}
		return result, nil
	}
	result.Cancel = func(source workflowcontext.Source) error {
		return r.cancelSelectionLoser(history, loser, source)
	}
	return result, nil
}

// admitsSelectionPair reports whether a selection pair that Native 3.67.0
// added may run. Replay takes the selection recorded at the cursor: where
// history records none, the Server refused it when the run executed. A new
// selection needs the pair in the Server's selection_member_pairs. Offline,
// without the list, it is admitted only when history records such a pair.
func (r *workflowReplay) admitsSelectionPair(first, second string) bool {
	if r.cursor < len(r.steps) {
		return r.steps[r.cursor].selectionHistory != nil
	}
	if r.selectionPairs == nil && r.offline {
		return addedSelectionPairRecorded(r.steps)
	}
	return r.selectionPairs.lists(first, second)
}

// addedSelectionPairRecorded reports whether history records a selection of
// a pair that Native 3.67.0 added.
func addedSelectionPairRecorded(steps []replayStep) bool {
	for _, step := range steps {
		if step.selectionHistory == nil || step.selection.index != 0 || step.selection.reopen {
			continue
		}
		if block, complete := selectionSteps(steps, step.selection.base); complete &&
			selectionPairAdded(block[0].selection.kind, block[len(block)-1].selection.kind) {
			return true
		}
	}
	return false
}

// prepareSelectionCondition builds a condition member's wait. It reports
// true when the predicate already holds, before any member starts.
func (r *workflowReplay) prepareSelectionCondition(condition *selectionCondition, member workflowcontext.SelectMember, view workflowcontext.ReadOnlyContext, base int, source workflowcontext.Source) (bool, error) {
	if len(r.updateHandlers) != 0 || r.claimedUpdate != nil {
		// An update can change what the predicate reads. Native has no
		// selection-level condition re-evaluation after an update.
		r.fault = errors.New("selections with a condition member require a workflow without update handlers")
		return false, r.fault
	}
	fields, err := makeCondition(member.Condition, r.conditionOccurrence(nil, r.nextCondition))
	if err == nil && member.Predicate == nil {
		err = errors.New("condition requires a predicate")
	}
	if err != nil {
		r.fault = err
		return false, err
	}
	r.nextCondition++
	if r.anchorConditions && fields.Timeout != nil {
		fields.Policy, fields.Budget = "occurrence", fields.Timeout
	}
	condition.fields = fields
	if err := r.applyDeliveredSignals(view); err != nil {
		return false, err
	}
	satisfied := r.evaluateCondition(condition.predicate)
	if r.fault != nil {
		return false, r.fault
	}
	if satisfied && r.recordsCondition(condition, base) {
		return false, r.conditionMismatch("condition_wait_predicate_mismatch", "predicate resolved before a recorded selection opened", source)
	}
	return satisfied, nil
}

// scheduleSelection sends every member's command in one batch.
func (r *workflowReplay) scheduleSelection(leaves []selectionLeaf, delays []int64, condition *selectionCondition, source workflowcontext.Source) error {
	if r.offline {
		return r.yield(nil)
	}
	base := leaves[0].planned.base
	if err := r.requestGroupCancellation(base, len(leaves)); err != nil {
		return err
	}
	explicitPolicy := false
	for _, leaf := range leaves {
		explicitPolicy = explicitPolicy || leaf.Activity.CancellationPolicy != "" || leaf.Child.CancellationPolicy != ""
	}
	if !r.timerSelection || len(r.prefix)+len(leaves) > parallelBatchLimit || explicitPolicy {
		r.fault = errors.New("workflow selection is unavailable for this server, command batch, or cancellation policy")
		return r.fault
	}
	if condition != nil && condition.fields.Policy == "occurrence" && !r.anchorConditions {
		r.fault = errors.New("condition reopen requires the Server's occurrence deadline support")
		return r.fault
	}
	for index, leaf := range leaves {
		var command workflowCommand
		switch leaf.Kind {
		case "activity":
			command = activityCommand(leaf.Name, leaf.Arguments, leaf.Activity, source)
		case "timer":
			command = workflowCommand{Type: "start_timer", DelaySeconds: delays[index], source: source}
		case "child":
			if leaf.Child.ParentClosePolicy == "request_cancellation" && !r.cooperativeCancellation {
				r.fault = errors.New("child workflow cancellation policy requires a negotiated cooperative worker")
				return r.fault
			}
			if err := r.checkChildOptions(leaf.Child); err != nil {
				return err
			}
			command = childWorkflowCommand(leaf.Name, leaf.Arguments, leaf.Child, source)
		case "signal":
			command = workflowCommand{Type: "open_signal_wait", SignalName: leaf.Name, source: source}
		case "condition":
			command = workflowCommand{Type: "open_condition_wait", conditionFields: condition.fields, source: source}
		}
		command.Sequence, command.parallelGroup = base+index, leaf.planned.wire()
		r.prefix = append(r.prefix, command)
	}
	return r.yield(nil)
}

// selectionConditionWakes replays a condition member's wakes that came
// before the selection resolved. A false wake reopens the member's wait. It
// returns the selection's step span and whether the condition wins on this
// live task.
func (r *workflowReplay) selectionConditionWakes(condition *selectionCondition, history *selectionHistory, view workflowcontext.ReadOnlyContext, span int, source workflowcontext.Source) (int, bool, error) {
	current := r.cursor + condition.position
	var deadline time.Time
	for {
		step := r.steps[current]
		wait := step.condition
		if deadline.IsZero() {
			deadline = wait.deadline
		}
		wake := wait.signal
		if wake == nil || wait.fired || step.resolved.IsZero() {
			return span, false, nil
		}
		if history.resolvedAt != 0 && history.terminal != current && (wake.application == 0 || wake.application > history.resolvedAt) {
			// The wake follows another member's win.
			return span, false, nil
		}
		condition.wokenAt = wake.at
		if err := r.applyConditionSignal(wake, view); err != nil {
			r.fault = err
			return span, false, err
		}
		satisfied := r.evaluateCondition(condition.predicate)
		if r.fault != nil {
			return span, false, r.fault
		}
		if !wake.applied {
			if satisfied {
				return span, true, nil
			}
			fields := condition.fields
			fields.Timeout = remainingConditionTime(deadline, wake.at, condition.budget)
			condition.fields = fields
			if len(r.prefix) == parallelBatchLimit {
				r.fault = errors.New("workflow selection condition reopen exceeds the command batch limit")
				return span, false, r.fault
			}
			planned := step.selection
			planned.reopen = false
			r.prefix = append(r.prefix, workflowCommand{
				Type: "open_condition_wait", Sequence: r.nextSequence() + span,
				conditionFields: fields, parallelGroup: planned.wire(), source: source,
			})
			return span, false, r.yield(nil)
		}
		if satisfied != !wait.reopened || (satisfied && (history.resolvedAt == 0 || history.terminal != current)) {
			return span, false, r.conditionMismatch("condition_wait_predicate_mismatch",
				"selection condition no longer reproduces its recorded wake", source)
		}
		if satisfied {
			return span, false, nil
		}
		next := r.cursor + span
		if next >= len(r.steps) || !r.steps[next].selection.reopen || r.steps[next].selectionHistory != history {
			return span, false, r.conditionMismatch("selection_condition_reopen_missing", "recorded false wake is missing its reopened wait", source)
		}
		fields := condition.fields
		fields.Timeout = remainingConditionTime(deadline, wake.at, condition.budget)
		if fields.Policy == "occurrence" && !deadline.Equal(r.steps[next].condition.deadline) && !r.steps[next].condition.deadline.IsZero() {
			return span, false, r.conditionMismatch("selection_condition_deadline_mismatch", "condition reopen changed its occurrence deadline", source)
		}
		if err := r.matchCondition(fields, *r.steps[next].condition, condition.budget, source); err != nil {
			return span, false, err
		}
		condition.fields = fields
		current = next
		span++
	}
}

// selectionWinnerOutcome reads the recorded winner's result or failure. It
// returns the workflow clock after the selection.
func (r *workflowReplay) selectionWinnerOutcome(result *workflowcontext.Selection, member workflowcontext.SelectMember, block []replayStep, history *selectionHistory, condition *selectionCondition) (time.Time, error) {
	winner := r.steps[history.terminal]
	switch member.Kind {
	case "group":
		if winner.child.failure != nil {
			result.Failure = winner.child.failure
			return winner.resolved, nil
		}
		offset := 0
		for _, step := range block {
			if step.selection.member != result.Winner {
				continue
			}
			if err := r.decodeChildResult(step.child, member.Group[offset].Destination); err != nil {
				return time.Time{}, err
			}
			offset++
		}
		return winner.resolved, nil
	case "condition":
		if !winner.condition.fired {
			// The wake replay evaluated the predicate before the win.
			result.Satisfied = true
			return condition.fields.clockAfterInput(r.now, condition.wokenAt, winner.condition.clock), nil
		}
		// A timeout evaluates the predicate at the fired clock.
		if winner.resolved.Before(r.now) {
			r.fault = errors.New("command history moved the replay clock backwards")
			return time.Time{}, r.fault
		}
		r.now = winner.resolved
		result.Satisfied = r.evaluateCondition(condition.predicate)
		return winner.resolved, r.fault
	}
	switch {
	case winner.activity != nil:
		if winner.activity.failure != nil {
			result.Failure = winner.activity.failure
		} else if err := r.decodeActivityResult(winner.activity, member.Destination); err != nil {
			return time.Time{}, err
		}
	case winner.child != nil:
		if winner.child.failure != nil {
			result.Failure = winner.child.failure
		} else if err := r.decodeChildResult(winner.child, member.Destination); err != nil {
			return time.Time{}, err
		}
	case winner.signal != nil:
		if err := winner.signal.input.Decode(member.Destination); err != nil {
			r.fault = &workflowHistoryDecodeError{
				event: "SignalReceived", sequence: winner.signal.receiptSequence, reason: "payload_type_mismatch", cause: err,
			}
			return time.Time{}, r.fault
		}
	}
	return winner.resolved, nil
}

func (r *workflowReplay) nextSelectionCancellation() *selectionHistory {
	var next *selectionHistory
	for _, group := range r.cancelSelections {
		if !group.consumed && (next == nil || group.cancelledAt < next.cancelledAt) {
			next = group
		}
	}
	return next
}

func (r *workflowReplay) cancelSelectionLoser(group *selectionHistory, loser replayStep, source workflowcontext.Source) error {
	if err := r.canExecute(); err != nil {
		return err
	}
	if group.consumed {
		return nil
	}
	if group.cancelledAt != 0 {
		if r.nextSelectionCancellation() != group || r.cursor != group.cancelCursor ||
			(len(r.turns) != 0 && r.turnIndex != group.cancelTurn) {
			r.fault = errors.New("workflow selection cancellation moved from its recorded position")
			return r.fault
		}
		group.consumed = true
		return nil
	}
	cut := r.historySize
	if len(r.turns) != 0 {
		cut = r.turns[r.turnIndex].HistoryStart
	} else if r.cursor < len(r.steps) {
		cut = r.steps[r.cursor].openedAt - 1
	}
	if loser.resolvedAt != 0 && loser.resolvedAt <= cut {
		group.consumed = true
		return nil
	}
	if r.offline && r.cursor == len(r.steps) {
		return r.yield(nil)
	}
	if r.offline || r.cursor < len(r.steps) || !r.timerSelection || len(r.prefix) >= parallelBatchLimit {
		r.fault = errors.New("workflow selection cancellation has no matching recorded command or live capability")
		return r.fault
	}
	group.consumed = true
	r.prefix = append(r.prefix, workflowCommand{
		Type: cancelSelectionCommand, selectionReceipt: loser.selection.cancellation(loser.id), source: source,
	})
	return nil
}
