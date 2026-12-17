package worker

import "errors"

// bindSelection binds a selection's steps, from its command block through a
// condition member's reopened waits, to logical turns.
func (plan replayTurnPlan) bindSelection(span []replayStep, applications map[int]int, opened, nextCommand int, mayWait bool) (int, bool, error) {
	first := span[0].selection.base - 1
	for _, member := range span {
		if !member.selection.reopen && !opensOnTurn(member, plan.projection.Turns[opened]) {
			return 0, false, errors.New("selection members were not opened on the same logical turn")
		}
	}
	updateTurn, err := bindGroupUpdates(span[0], applications, opened)
	if err != nil {
		return 0, false, err
	}
	group := span[0].selectionHistory
	// Each false wake of a condition member applies on a turn that reopens
	// the member's wait.
	wakeTurn := opened
	for index := range span {
		step := &span[index]
		if step.selection.reopen && !opensOnTurn(*step, plan.projection.Turns[wakeTurn]) {
			return 0, false, errors.New("reopened selection condition is outside the turn of its false wake")
		}
		if step.condition == nil || !step.condition.reopened {
			continue
		}
		reference := conditionWakeReference(*step)
		turn, applied := applications[reference]
		if !applied || turn <= wakeTurn {
			return 0, false, errors.New("selection condition wake has no applying logical turn")
		}
		delete(applications, reference)
		wakeTurn = turn
		step.resumeTurn = turn
	}
	if group.resolvedAt == 0 {
		if !mayWait {
			return 0, false, errors.New("selection has no recorded winner")
		}
		// A live claim can apply a signal to a member. Native records the
		// winner when that task completes, so the claim's input resumes
		// the selection.
		for index := range span {
			reference, live := liveSelectionInput(span[index])
			if !live {
				continue
			}
			turn, applied := applications[reference]
			if !applied || turn <= wakeTurn {
				continue
			}
			delete(applications, reference)
			for member := range span {
				span[member].resumeTurn = turn
			}
			return turn, true, nil
		}
		return wakeTurn, true, nil
	}
	winner := span[group.terminal-first]
	physical := winner.resolvedAt
	if winner.condition != nil && winner.condition.signal != nil {
		physical = conditionWakeReference(winner)
	}
	resume, applied := applications[physical]
	if !applied {
		if group.cancelledAt != 0 && (nextCommand == 0 || group.cancelledAt < nextCommand) {
			nextCommand = group.cancelledAt
		}
		resume, applied = plan.legacyGroupedWakeTurn(group.resolvedAt, max(opened, wakeTurn), nextCommand)
	}
	raced := false
	if !applied && winner.signal == nil && winner.condition == nil {
		resume, raced = plan.racedSelectionTurn(group.resolvedAt, max(opened, wakeTurn))
		applied = raced
	}
	if !applied {
		if mayWait && group.cancelledAt == 0 {
			return wakeTurn, true, nil
		}
		return 0, false, errors.New("selection winner has no applying logical turn")
	}
	// Native records a signal or condition winner when the task that
	// applies the signal completes, inside the applying turn.
	recordedBy := plan.projection.Turns[resume].HistoryStart
	if end := plan.projection.Turns[resume].HistoryEnd; (winner.signal != nil || winner.condition != nil || raced) && end != nil {
		recordedBy = *end
	} else if raced {
		recordedBy = group.resolvedAt
	}
	if resume <= opened || resume < wakeTurn || resume < updateTurn || group.resolvedAt > recordedBy {
		return 0, false, errors.New("selection resolved outside its applying logical turn")
	}
	delete(applications, physical)
	if group.cancelledAt != 0 {
		group.cancelTurn = plan.projection.commandTurn(group.cancelledAt)
		if group.cancelTurn < resume {
			return 0, false, errors.New("selection cancellation precedes its applying turn")
		}
	}
	group.applied = true
	for index := range span {
		span[index].resumeTurn = resume
	}
	return resume, false, nil
}

// racedSelectionTurn is the turn whose history holds a child or group
// winner that Native resolved after the turn opened on another input, such
// as a signal claimed for the losing member. Native resolves those members
// without a workflow task, so the winner is final, and the task that
// applies the turn's input sees it.
func (plan replayTurnPlan) racedSelectionTurn(resolved, opened int) (int, bool) {
	for index := opened + 1; index < len(plan.projection.Turns); index++ {
		turn := plan.projection.Turns[index]
		if resolved > turn.HistoryStart && (turn.HistoryEnd == nil || resolved <= *turn.HistoryEnd) {
			return index, true
		}
	}
	return 0, false
}

// liveSelectionInput is the history sequence of a signal that a live claim
// applies to a selection member: a signal wait's receipt, or the wake of a
// condition wait.
func liveSelectionInput(step replayStep) (int, bool) {
	if step.signal != nil && step.signal.pendingApplication {
		return step.resolvedAt, true
	}
	if step.condition != nil && step.condition.signal != nil && !step.condition.signal.applied && !step.condition.reopened {
		return conditionWakeReference(step), true
	}
	return 0, false
}

// conditionWakeReference is the history sequence of the input that woke a
// condition wait: its signal's application, or the satisfaction.
func conditionWakeReference(step replayStep) int {
	if signal := step.condition.signal; signal != nil && signal.application != 0 {
		return signal.application
	}
	return step.resolvedAt
}
