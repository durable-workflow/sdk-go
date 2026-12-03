package worker

import "errors"

type workflowTaskTurnInput struct {
	HistorySequence int `json:"history_sequence"`
	TurnSequence    int `json:"turn_sequence"`
}

type workflowTurnProjection struct {
	Turns  []workflowTaskTurn      `json:"workflow_task_turns"`
	Inputs []workflowTaskTurnInput `json:"workflow_task_turn_inputs"`
}

// groupInputs preserves every logical turn even when its cuts and command
// cursor equal its predecessor's. Each entry contains portable history
// references in their original order.
func (projection workflowTurnProjection) groupInputs(historySequence int) ([][]int, error) {
	if historySequence < 0 {
		return nil, errors.New("invalid workflow history sequence")
	}
	byTurn := make([][]int, len(projection.Turns))
	previousEnd := 0
	for index, turn := range projection.Turns {
		if turn.Sequence != index+1 || turn.HistoryStart < previousEnd || turn.HistoryStart > historySequence {
			return nil, errors.New("invalid logical workflow turn start or ordinal")
		}
		if turn.HistoryEnd == nil {
			if index != len(projection.Turns)-1 {
				return nil, errors.New("only the last logical workflow turn may remain open")
			}
			continue
		}
		if *turn.HistoryEnd < turn.HistoryStart || *turn.HistoryEnd > historySequence {
			return nil, errors.New("invalid logical workflow turn end")
		}
		previousEnd = *turn.HistoryEnd
	}

	previousInput := 0
	for _, input := range projection.Inputs {
		if input.HistorySequence <= previousInput || input.HistorySequence > historySequence ||
			input.TurnSequence < 1 || input.TurnSequence > len(projection.Turns) {
			return nil, errors.New("invalid workflow input application reference")
		}
		index := input.TurnSequence - 1
		if end := projection.Turns[index].HistoryEnd; end != nil && input.HistorySequence > *end {
			return nil, errors.New("workflow input lies past its applying turn")
		}
		byTurn[index] = append(byTurn[index], input.HistorySequence)
		previousInput = input.HistorySequence
	}
	return byTurn, nil
}
