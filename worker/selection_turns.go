package worker

import "errors"

func (plan replayTurnPlan) bindSelection(pair []replayStep, applications map[int]int, opened, nextCommand int, mayWait bool) (int, bool, error) {
	for _, member := range pair {
		if !opensOnTurn(member, plan.projection.Turns[opened]) {
			return 0, false, errors.New("selection members were not opened on the same logical turn")
		}
	}
	updateTurn, err := bindGroupUpdates(pair[0], applications, opened)
	if err != nil {
		return 0, false, err
	}
	group := pair[0].selectionHistory
	if group.resolvedAt == 0 {
		if mayWait {
			return opened, true, nil
		}
		return 0, false, errors.New("selection has no recorded winner")
	}
	physical := pair[group.winner].resolvedAt
	resume, applied := applications[physical]
	if !applied {
		if group.cancelledAt != 0 && (nextCommand == 0 || group.cancelledAt < nextCommand) {
			nextCommand = group.cancelledAt
		}
		resume, applied = plan.legacyGroupedWakeTurn(group.resolvedAt, opened, nextCommand)
	}
	if !applied {
		if mayWait && group.cancelledAt == 0 {
			return opened, true, nil
		}
		return 0, false, errors.New("selection winner has no applying logical turn")
	}
	if resume <= opened || resume < updateTurn || group.resolvedAt > plan.projection.Turns[resume].HistoryStart {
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
	for index := range pair {
		pair[index].resumeTurn = resume
	}
	return resume, false, nil
}
