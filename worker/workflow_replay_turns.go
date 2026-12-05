package worker

import (
	"errors"
	"fmt"
)

// bindColdReplay ties each potential yield to the turn that applies its
// outcome. An inline command leaves the workflow in the same turn.
func (projection workflowTurnProjection) bindColdReplay(history []historyEvent, steps []replayStep) error {
	grouped, err := projection.groupInputs(history)
	if err != nil {
		return err
	}
	lastTurn := len(projection.Turns) - 1
	if lastTurn < 0 || projection.Turns[lastTurn].HistoryEnd == nil ||
		*projection.Turns[lastTurn].HistoryEnd != history[len(history)-1].Sequence {
		return errors.New("tracked workflow replay requires a closed final turn at completion")
	}
	applications := make(map[int]int)
	for index, inputs := range grouped {
		for _, sequence := range inputs {
			applications[sequence] = index
		}
	}

	turnIndex := 0
	for i := range steps {
		step := &steps[i]
		turn := projection.Turns[turnIndex]
		if step.openedAt <= turn.HistoryStart || step.openedAt > *turn.HistoryEnd {
			return fmt.Errorf("history command at sequence %d lies outside applying workflow turn %d", step.openedAt, turn.Sequence)
		}
		if step.patch != nil || step.sideEffect != nil {
			continue
		}
		sequence := step.resolvedAt
		if step.condition != nil && step.condition.signal != nil {
			sequence = step.condition.signal.application
		}
		resume, recorded := applications[sequence]
		if !recorded || resume <= turnIndex {
			return fmt.Errorf("history command at sequence %d has no input application on a later workflow turn", step.openedAt)
		}
		delete(applications, sequence)
		step.resumeTurn = resume
		turnIndex = resume
	}
	if len(applications) != 0 || turnIndex != lastTurn {
		return errors.New("tracked workflow replay did not reach its final turn through recorded input applications")
	}
	return nil
}
