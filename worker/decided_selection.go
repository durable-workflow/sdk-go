package worker

import (
	"encoding/json"
	"errors"

	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/internal/workflowcontext"
)

// raceSignalKey marks the side effect that records which signal decided a
// selection when it began (durable-workflow/.github#942). Such a selection
// starts nothing. Without the record, replay couldn't tell it from the next
// selection, or from one that a release up to v1.23.0 started although the
// signal was there. That one replays as it was recorded.
const raceSignalKey = "durable_workflow.signal_taken"

// raceSignal returns the ID of the signal that a side effect records as the
// winner of a selection, or "".
func (step replayStep) raceSignal() string {
	if step.sideEffect == nil {
		return ""
	}
	var record map[string]string
	if step.sideEffect.result.Decode(&record) != nil || len(record) != 1 {
		return ""
	}
	return record[raceSignalKey]
}

// decidedBySignal reports the first signal member that has already arrived
// when the selection begins, or -1. It decodes the signal's input into the
// member's destination.
func (r *workflowReplay) decidedBySignal(members []workflowcontext.SelectMember, source workflowcontext.Source) (int, error) {
	recorded := ""
	if r.cursor < len(r.steps) {
		if recorded = r.steps[r.cursor].raceSignal(); recorded == "" {
			return -1, nil
		}
	}
	for index, member := range members {
		if member.Kind != "signal" || !r.hasDeliveredSignal(member.Name) {
			continue
		}
		if recorded == "" && (r.observing || r.offline) {
			// The record is a new step, which only a workflow task can take.
			return -1, r.yield(nil)
		}
		delivery := r.takeDeliveredSignal(member.Name)
		if recorded != "" && delivery.receipt.SignalID != recorded {
			delivery.consumed = false
			continue
		}
		if err := r.decodeDeliveredSignal(delivery, member.Name, member.Destination); err != nil {
			return -1, err
		}
		if recorded != "" {
			r.advanceReplayCursor()
			return index, nil
		}
		return index, r.recordSideEffect(func() (avro.Value, error) {
			return avro.ValueOf(map[string]string{raceSignalKey: delivery.receipt.SignalID})
		}, &map[string]string{})
	}
	if recorded != "" {
		return -1, r.wrongCommand("selection", "a selection that a signal had decided", source)
	}
	return -1, nil
}

// decidedByCondition reports whether a condition member already holds. Such a
// selection starts nothing and records nothing. It needs nothing of the
// Server, and on replay the next recorded step is the one after it.
func (r *workflowReplay) decidedByCondition(members []workflowcontext.SelectMember, view workflowcontext.ReadOnlyContext) (bool, error) {
	for _, member := range members {
		if member.Kind != "condition" || member.Predicate == nil || len(r.updateHandlers) != 0 || r.claimedUpdate != nil {
			continue
		}
		if err := r.applyDeliveredSignals(view); err != nil {
			return false, err
		}
		holds := r.evaluateCondition(member.Predicate)
		return holds && r.fault == nil, r.fault
	}
	return false, nil
}

// undeliveredSignals returns the names of the signals that history has
// received and not yet applied. Native delivers each of them in a workflow
// task of its own, except the one that the current task claims.
func undeliveredSignals(history []historyEvent, claim *claimedSignal) map[string]bool {
	names := make(map[string]string)
	for _, event := range history {
		if event.Kind != "SignalReceived" && event.Kind != "SignalApplied" {
			continue
		}
		var signal signalPayload
		if json.Unmarshal(event.Payload, &signal) != nil {
			continue
		}
		if event.Kind == "SignalReceived" {
			names[signal.SignalID] = signal.SignalName
		} else {
			delete(names, signal.SignalID)
		}
	}
	if claim != nil {
		delete(names, claim.ID)
	}
	undelivered := make(map[string]bool, len(names))
	for _, name := range names {
		undelivered[name] = true
	}
	return undelivered
}

// awaitsDecision reports whether a signal that can decide the selection has
// arrived but isn't delivered yet. The selection then starts nothing: the
// signal's own workflow task follows and decides it.
func (r *workflowReplay) awaitsDecision(members []workflowcontext.SelectMember) bool {
	if r.offline || r.observing || r.claimedUpdate != nil {
		return false
	}
	for _, member := range members {
		if member.Kind == "signal" && r.awaitsDelivery[member.Name] {
			return true
		}
		if member.Kind != "condition" {
			continue
		}
		for name := range r.signalHandlers {
			if r.awaitsDelivery[name] {
				return true
			}
		}
	}
	return false
}

// cancelUnstarted answers CancelLosers for a selection that started nothing.
// There is nothing to cancel. The kinds that can't be cancelled return the
// same error as after any other selection.
func cancelUnstarted(loser workflowcontext.SelectMember) func(workflowcontext.Source) error {
	return func(workflowcontext.Source) error {
		if loser.Kind != "activity" && loser.Kind != "timer" {
			return errLoserStays
		}
		return nil
	}
}

var errLoserStays = errors.New("the Server cancels only activity and timer selection losers")

// recordsCondition reports whether the next recorded step is the selection
// with this condition. After a selection that started nothing, the next one
// has the same first sequence. The occurrence of its condition tells them
// apart.
func (r *workflowReplay) recordsCondition(condition *selectionCondition, base int) bool {
	if r.cursor == len(r.steps) || r.steps[r.cursor].selectionHistory == nil || r.steps[r.cursor].selection.base != base {
		return false
	}
	block, _ := selectionSteps(r.steps, r.cursor+1)
	for _, step := range block {
		if step.condition != nil && step.condition.Occurrence != "" && step.condition.Occurrence != condition.fields.Occurrence {
			return false
		}
	}
	return true
}
