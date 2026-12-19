package worker

import (
	"encoding/json"
	"errors"
	"slices"
	"strings"
)

const sdkBehaviorFlagActivation = "SdkBehaviorFlagsActivated"

type workflowTaskTurnInput struct {
	HistorySequence int `json:"history_sequence"`
	TurnSequence    int `json:"turn_sequence"`
}

type workflowTurnProjection struct {
	Turns  []workflowTaskTurn      `json:"workflow_task_turns"`
	Inputs []workflowTaskTurnInput `json:"workflow_task_turn_inputs"`
}

// liveBehaviorFlags validates the complete turn and application streams
// before the worker uses flag evidence or invokes any workflow handler.
func (projection workflowTurnProjection) liveBehaviorFlags(history []historyEvent, current *workflowTaskTurn, effective []string) (*replayBehaviorFlags, error) {
	if current == nil {
		if len(effective) != 0 {
			return nil, errors.New("effective SDK behavior flags require a live workflow turn")
		}
		for _, event := range history {
			if event.Kind == sdkBehaviorFlagActivation {
				return nil, errors.New("SDK behavior flag history requires a live workflow turn")
			}
		}
		return nil, nil
	}
	if current.Sequence < 1 || len(projection.Turns) != current.Sequence || current.HistoryEnd != nil {
		return nil, errors.New("workflow history does not reach its live turn")
	}
	tail := projection.Turns[len(projection.Turns)-1]
	if tail.Sequence != current.Sequence || tail.HistoryStart != current.HistoryStart || tail.HistoryEnd != nil {
		return nil, errors.New("workflow history does not match its live turn")
	}
	if _, err := projection.groupInputs(history); err != nil {
		return nil, err
	}
	flags, err := projection.behaviorFlagHistory(history, *current)
	if err != nil {
		return nil, err
	}
	wanted := make(map[string]struct{})
	for _, activation := range flags.activations {
		wanted[activation.id] = struct{}{}
	}
	for _, id := range effective {
		if _, valid := wanted[id]; !valid {
			return nil, errors.New("effective SDK behavior flags do not match the live turn")
		}
		delete(wanted, id)
	}
	if len(wanted) != 0 {
		return nil, errors.New("effective SDK behavior flags do not match the live turn")
	}
	return flags, nil
}

func (projection workflowTurnProjection) snapshotBehaviorFlags(history []historyEvent, allowOpenTurn bool) (*replayBehaviorFlags, error) {
	if !slices.ContainsFunc(history, func(event historyEvent) bool { return event.Kind == sdkBehaviorFlagActivation }) {
		return nil, nil
	}
	if len(projection.Turns) == 0 {
		return nil, errors.New("SDK behavior flag history requires recorded workflow turns")
	}
	tail := projection.Turns[len(projection.Turns)-1]
	if tail.HistoryEnd == nil && !allowOpenTurn {
		return nil, errors.New("completed SDK behavior flag history requires a closed final turn")
	}
	if _, err := projection.groupInputs(history); err != nil {
		return nil, err
	}
	return projection.behaviorFlagHistory(history, tail)
}

func (projection workflowTurnProjection) behaviorFlagHistory(history []historyEvent, target workflowTaskTurn) (*replayBehaviorFlags, error) {
	flags := &replayBehaviorFlags{turn: target}
	seen := make(map[string]struct{})
	for _, event := range history {
		if event.Kind != sdkBehaviorFlagActivation {
			continue
		}
		var activation struct {
			Version int      `json:"schema_version"`
			Turn    int      `json:"turn_sequence"`
			Cut     int      `json:"effective_history_sequence"`
			Added   []string `json:"added_sdk_behavior_flags"`
		}
		if err := json.Unmarshal(event.Payload, &activation); err != nil || activation.Version != 1 ||
			activation.Turn < 1 || activation.Turn > target.Sequence || activation.Cut != event.Sequence || len(activation.Added) == 0 {
			return nil, errors.New("invalid SDK behavior flag activation record")
		}
		emitter := projection.Turns[activation.Turn-1]
		if emitter.HistoryEnd == nil || activation.Cut <= emitter.HistoryStart || activation.Cut > *emitter.HistoryEnd {
			return nil, errors.New("SDK behavior flag activation is outside its emitting turn")
		}
		for _, id := range activation.Added {
			if _, duplicate := seen[id]; duplicate || id == "" || strings.TrimSpace(id) != id {
				return nil, errors.New("invalid or repeated SDK behavior flag activation")
			}
			seen[id] = struct{}{}
			flags.activations = append(flags.activations, behaviorFlagActivation{
				id: id, emittingTurn: activation.Turn, effectiveHistoryFrom: activation.Cut,
			})
		}
	}
	return flags, nil
}

type turnTimerOutcome struct {
	ID          string `json:"timer_id"`
	Kind        string `json:"timer_kind"`
	ConditionID string `json:"condition_wait_id"`
	InputOrder  string `json:"condition_wait_input_order"`
	Step        int    `json:"sequence"`
}

type turnActivityOutcome struct {
	parallelGroup
	ID       string `json:"activity_execution_id"`
	Step     int    `json:"sequence"`
	Activity struct {
		Local bool `json:"local_activity"`
	} `json:"activity"`
}

func isChildTerminalEvent(kind string) bool {
	switch kind {
	case "ChildRunCompleted", "ChildRunFailed", "ChildRunCancelled", "ChildRunTerminated":
		return true
	default:
		return false
	}
}

func (projection workflowTurnProjection) hasChildInputs(history []historyEvent, pending *workflowTaskTurnInput) bool {
	isChildInput := func(input workflowTaskTurnInput) bool {
		sequence := input.HistorySequence
		return sequence > 0 && sequence <= len(history) && isChildTerminalEvent(history[sequence-1].Kind)
	}
	return pending != nil && isChildInput(*pending) || slices.ContainsFunc(projection.Inputs, isChildInput)
}

// A plain child result wakes the next turn after its terminal event was
// recorded. Grouped children use a separate barrier or selection decision.
func (projection workflowTurnProjection) acceptsChildInput(event historyEvent, turnIndex int) bool {
	if !isChildTerminalEvent(event.Kind) {
		return false
	}
	if turnIndex < 1 || event.Sequence > projection.Turns[turnIndex].HistoryStart {
		return false
	}
	priorEnd := projection.Turns[turnIndex-1].HistoryEnd
	if priorEnd == nil || event.Sequence <= *priorEnd {
		return false
	}
	var payload struct {
		CallID string          `json:"child_call_id"`
		RunID  string          `json:"child_workflow_run_id"`
		Group  json.RawMessage `json:"parallel_group_id"`
	}
	return json.Unmarshal(event.Payload, &payload) == nil && payload.CallID != "" &&
		payload.RunID != "" && len(payload.Group) == 0
}

// isCommandOutcomeEvent reports whether kind resolves a service call or an
// external signal.
func isCommandOutcomeEvent(kind string) bool {
	switch kind {
	case "ServiceCallStarted", "ServiceCallCompleted", "ServiceCallFailed", "ServiceCallCancelled",
		"ExternalSignalDelivered", "ExternalSignalFailed":
		return true
	default:
		return false
	}
}

// acceptsCommandOutcomeInput reports whether event can be the recorded input
// of the turn at turnIndex. For a worker that negotiates
// command_outcome_turn_inputs, Native records a service call's or external
// signal's outcome as the input of the turn it resumes, only when the outcome
// lies after the previous turn's start and no later than this turn's start
// (Server #1906). That is the first turn starting at or after the outcome,
// the turn bindServiceCall and bindExternalSignal infer when the input is
// absent, and they refuse an input on any other turn.
func (projection workflowTurnProjection) acceptsCommandOutcomeInput(event historyEvent, turnIndex int) bool {
	if !isCommandOutcomeEvent(event.Kind) || turnIndex < 1 || turnIndex >= len(projection.Turns) ||
		event.Sequence <= projection.Turns[turnIndex-1].HistoryStart || event.Sequence > projection.Turns[turnIndex].HistoryStart {
		return false
	}
	var payload struct {
		Sequence int `json:"sequence"`
	}
	return json.Unmarshal(event.Payload, &payload) == nil && payload.Sequence > 0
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
	scheduledActivities := make(map[string]turnActivityOutcome)
	settledActivities := make(map[int]struct{})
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
		case "ActivityScheduled", "ActivityCompleted", "ActivityFailed", "ActivityTimedOut":
			var activity turnActivityOutcome
			if len(event.Payload) != 0 && json.Unmarshal(event.Payload, &activity) != nil {
				return nil, errors.New("invalid workflow activity outcome payload")
			}
			if activity.ID == "" || activity.Step <= 0 || activity.Activity.Local {
				continue
			}
			member, err := activity.parallelGroup.barrier(activity.Step, "activity")
			if err != nil {
				continue
			}
			if event.Kind == "ActivityScheduled" {
				scheduledActivities[activity.ID] = activity
			} else if scheduled, ok := scheduledActivities[activity.ID]; ok && scheduled.Step == activity.Step {
				expected, _ := scheduled.parallelGroup.barrier(scheduled.Step, "activity")
				if member != expected {
					continue
				}
				// Binding the authored barrier checks that only the first failure
				// or final success can occupy the applying turn.
				settledActivities[event.Sequence] = struct{}{}
				delete(scheduledActivities, activity.ID)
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
			_, settledActivity := settledActivities[input.HistorySequence]
			plainWake := (settledActivity || fired && timer.InputOrder == "") &&
				input.HistorySequence <= projection.Turns[index].HistoryStart
			event := history[input.HistorySequence-1]
			if !plainWake && !projection.acceptsChildInput(event, index) && !projection.acceptsCommandOutcomeInput(event, index) {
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
