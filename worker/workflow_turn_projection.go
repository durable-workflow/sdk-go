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

type turnTimerOutcome struct {
	ID          string `json:"timer_id"`
	Kind        string `json:"timer_kind"`
	ConditionID string `json:"condition_wait_id"`
	InputOrder  string `json:"condition_wait_input_order"`
	Step        int    `json:"sequence"`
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
	acceptedUpdates := make(map[string]struct{})
	explicitUpdates := make(map[string]struct{})
	failedUpdates := make(map[int]string)
	scheduledTimers := make(map[string]turnTimerOutcome)
	firedTimers := make(map[int]turnTimerOutcome)
	for index, event := range history {
		if event.Sequence != index+1 || event.Kind == "" {
			return nil, errors.New("logical workflow turns require complete ordered history")
		}
		switch event.Kind {
		case "UpdateAccepted", "UpdateApplied", "UpdateCompleted":
			var update struct {
				ID             string `json:"update_id"`
				FailureID      string `json:"failure_id"`
				TerminalReason string `json:"terminal_reason"`
				Step           int    `json:"sequence"`
			}
			if len(event.Payload) != 0 && json.Unmarshal(event.Payload, &update) != nil {
				return nil, errors.New("invalid workflow update application payload")
			}
			switch event.Kind {
			case "UpdateAccepted":
				acceptedUpdates[update.ID] = struct{}{}
			case "UpdateApplied":
				applications[event.Sequence] = struct{}{}
				explicitUpdates[update.ID] = struct{}{}
			case "UpdateCompleted":
				if update.ID != "" && update.FailureID != "" && update.Step > 0 && update.TerminalReason == "" {
					if _, accepted := acceptedUpdates[update.ID]; !accepted {
						return nil, errors.New("failed update application has no recorded acceptance")
					}
					failedUpdates[event.Sequence] = update.ID
				}
			}
		case "TimerScheduled", "TimerFired":
			var timer turnTimerOutcome
			if len(event.Payload) != 0 && json.Unmarshal(event.Payload, &timer) != nil {
				return nil, errors.New("invalid workflow timer outcome payload")
			}
			if timer.ID == "" || timer.Step <= 0 {
				continue
			}
			if event.Kind == "TimerScheduled" {
				scheduledTimers[timer.ID] = timer
			} else if scheduledTimers[timer.ID] == timer {
				firedTimers[event.Sequence] = timer
				delete(scheduledTimers, timer.ID)
			}
		case "ConditionWaitTimedOut":
			var condition struct {
				turnTimerOutcome
				TimerFireSequence int `json:"timer_fired_sequence"`
			}
			if len(event.Payload) != 0 && json.Unmarshal(event.Payload, &condition) != nil {
				return nil, errors.New("invalid condition timeout application payload")
			}
			if condition.InputOrder == "durable_receipt_order" {
				fired, ok := firedTimers[condition.TimerFireSequence]
				if !ok || fired.Kind != "condition_timeout" || fired.InputOrder != condition.InputOrder ||
					fired.ID != condition.ID || fired.ConditionID == "" || fired.ConditionID != condition.ConditionID || fired.Step != condition.Step {
					return nil, errors.New("condition timeout application has no matching timer outcome")
				}
				applications[event.Sequence] = struct{}{}
			}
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
	for sequence, id := range failedUpdates {
		if _, explicit := explicitUpdates[id]; !explicit {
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
		index := input.TurnSequence - 1
		if _, found := applications[input.HistorySequence]; !found {
			timer, fired := firedTimers[input.HistorySequence]
			if !fired || timer.InputOrder != "" || input.HistorySequence > projection.Turns[index].HistoryStart {
				return nil, errors.New("workflow input reference does not name a recorded application")
			}
		}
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
