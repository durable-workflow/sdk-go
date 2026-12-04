package worker

import (
	"encoding/json"
	"errors"
)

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
func (projection workflowTurnProjection) groupInputs(history []historyEvent) ([][]int, error) {
	if len(projection.Turns) == 0 {
		if len(projection.Inputs) != 0 {
			return nil, errors.New("workflow input applications require logical turns")
		}
		return nil, nil
	}
	applications := make(map[int]struct{})
	receivedSignals := make(map[string]struct{})
	explicitSignals := make(map[string]struct{})
	conditionSignals := make(map[int]string)
	for index, event := range history {
		if event.Sequence != index+1 || event.Kind == "" {
			return nil, errors.New("logical workflow turns require complete ordered history")
		}
		switch event.Kind {
		case "UpdateApplied":
			applications[event.Sequence] = struct{}{}
		case "SignalReceived", "SignalApplied", "ConditionWaitSatisfied":
			var identity struct {
				SignalID         string `json:"signal_id"`
				WorkflowSignalID string `json:"workflow_signal_id"`
			}
			if len(event.Payload) != 0 && json.Unmarshal(event.Payload, &identity) != nil {
				return nil, errors.New("invalid workflow signal application payload")
			}
			switch event.Kind {
			case "SignalReceived":
				receivedSignals[identity.SignalID] = struct{}{}
			case "SignalApplied":
				applications[event.Sequence] = struct{}{}
				explicitSignals[identity.SignalID] = struct{}{}
			case "ConditionWaitSatisfied":
				if identity.WorkflowSignalID == "" {
					continue
				}
				if _, received := receivedSignals[identity.WorkflowSignalID]; !received {
					return nil, errors.New("condition application has no recorded signal receipt")
				}
				conditionSignals[event.Sequence] = identity.WorkflowSignalID
			}
		}
	}
	// A condition consuming a signal can be the only replay-visible result.
	// When a distinct SignalApplied exists, its sequence is the reference.
	for sequence, id := range conditionSignals {
		if _, explicit := explicitSignals[id]; !explicit {
			applications[sequence] = struct{}{}
		}
	}
	historySequence := len(history)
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
		if _, found := applications[input.HistorySequence]; !found {
			return nil, errors.New("workflow input reference does not name a recorded application")
		}
		index := input.TurnSequence - 1
		if end := projection.Turns[index].HistoryEnd; end != nil && input.HistorySequence > *end {
			return nil, errors.New("workflow input lies past its applying turn")
		}
		byTurn[index] = append(byTurn[index], input.HistorySequence)
		delete(applications, input.HistorySequence)
		previousInput = input.HistorySequence
	}
	if len(applications) != 0 {
		return nil, errors.New("recorded workflow input application has no logical turn")
	}
	return byTurn, nil
}
