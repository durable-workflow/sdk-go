package worker

import (
	"errors"
	"fmt"
	"time"
)

type replayTurnPlan struct {
	projection            workflowTurnProjection
	current               *workflowTaskTurn
	pending               *workflowTaskTurnInput
	cancellation          *cancellationReplay
	cancellationWake      bool
	cancellationChild     *childCancellationWake
	patches               map[string]stagedPatchState
	readOnly              bool
	conditionUpdateWait   string
	conditionUpdateSource string
	legacyChildResumes    *legacyChildResumeEvidence
}

type childCancellationWake struct {
	runID      string
	openWaitID string
	eventKind  string
}

func (wake *childCancellationWake) matches(child *childStep) bool {
	return wake != nil && child.requestedStop != nil && child.identity.Cancellation == "wait_cancellation_completed" &&
		wake.runID == child.identity.ChildRunID && wake.openWaitID == "child:"+child.identity.CallID &&
		wake.eventKind == child.terminalKind
}

func (projection workflowTurnProjection) commandTurn(sequence int) int {
	for index, turn := range projection.Turns {
		if sequence > turn.HistoryStart && (turn.HistoryEnd == nil || sequence <= *turn.HistoryEnd) {
			return index
		}
	}
	return -1
}

// bind ties each potential yield to the turn that applies its
// outcome. An inline command leaves the workflow in the same turn.
func (plan replayTurnPlan) bind(history []historyEvent, steps []replayStep, deliveries ...*signalDelivery) error {
	projection := plan.projection
	grouped, err := projection.groupInputs(history)
	if err != nil {
		return err
	}
	lastTurn := len(projection.Turns) - 1
	if lastTurn < 0 || len(history) == 0 {
		return errors.New("tracked workflow replay requires a recorded turn")
	}
	tail := projection.Turns[lastTurn]
	if plan.readOnly {
		if plan.current != nil || plan.pending != nil {
			return errors.New("query replay cannot apply a pending workflow input")
		}
	} else if plan.current == nil {
		if tail.HistoryEnd == nil || *tail.HistoryEnd != history[len(history)-1].Sequence {
			return errors.New("tracked workflow replay requires a closed final turn at completion")
		}
	} else if tail.Sequence != plan.current.Sequence || tail.HistoryStart != plan.current.HistoryStart || tail.HistoryEnd != nil {
		return errors.New("tracked workflow replay does not match the open claim turn")
	}
	applications := make(map[int]int)
	for index, inputs := range grouped {
		for _, sequence := range inputs {
			applications[sequence] = index
		}
	}
	if pending := plan.pending; pending != nil {
		_, applied := applications[pending.HistorySequence]
		if plan.current == nil || pending.TurnSequence != tail.Sequence ||
			pending.HistorySequence < 1 || pending.HistorySequence > len(history) || applied {
			return errors.New("workflow claim has an inconsistent pending input reference")
		}
		event := history[pending.HistorySequence-1]
		switch event.Kind {
		case "TimerFired", "ActivityCompleted", "ActivityFailed", "ActivityTimedOut", "SignalReceived":
		default:
			if !projection.acceptsChildInput(event, lastTurn) && !projection.acceptsCommandOutcomeInput(event, lastTurn) {
				return errors.New("workflow claim pending input does not identify a resume outcome or receipt")
			}
		}
		applications[pending.HistorySequence] = lastTurn
	}
	if err := plan.bindSignalDeliveries(deliveries, applications); err != nil {
		return err
	}

	turnIndex := 0
	waiting := false
	for i := 0; i < len(steps); i++ {
		step := &steps[i]
		if end := parallelTurnGroupEnd(steps, i); end > i {
			mayWait := end == len(steps) && (plan.current != nil || plan.readOnly)
			if step.cancellation != nil {
				if turnIndex, err = plan.bindGroupCancellation(steps[i:end], applications, turnIndex); err != nil {
					return err
				}
				i = end - 1
				continue
			}
			if step.parallelBarrier.base != 0 || step.selectionHistory != nil {
				nextCommand := 0
				if end < len(steps) {
					nextCommand = steps[end].openedAt
				} else if tail.HistoryEnd != nil && !plan.readOnly {
					nextCommand = *tail.HistoryEnd
				}
				if step.selectionHistory != nil {
					turnIndex, waiting, err = plan.bindSelection(steps[i:end], applications, turnIndex, nextCommand, mayWait)
				} else {
					turnIndex, waiting, err = plan.bindParallelBarrier(steps[i:end], applications, turnIndex, nextCommand, mayWait)
				}
			} else {
				turnIndex, waiting, err = plan.bindParallelConditions(history, steps[i:end], applications, turnIndex, mayWait)
			}
			if err != nil {
				return err
			}
			i = end - 1
			continue
		}
		turn := projection.Turns[turnIndex]
		if !step.cancelledBeforeSchedule &&
			(step.openedAt <= turn.HistoryStart || (turn.HistoryEnd != nil && step.openedAt > *turn.HistoryEnd)) {
			return fmt.Errorf("history command at sequence %d lies outside applying workflow turn %d", step.openedAt, turn.Sequence)
		}
		if step.patch != nil || step.sideEffect != nil || step.metadata != nil || (step.activity != nil && step.activity.local) {
			// These resolve in the turn that records them.
			continue
		}
		if step.external != nil {
			if turnIndex, err = projection.bindExternalSignal(step, applications, turnIndex, lastTurn); err != nil {
				return err
			}
			continue
		}
		updateTurn := turnIndex
		updateSourceMatches := false
		for _, update := range step.updates {
			applied, recorded := applications[update.appliedAt]
			if !recorded || applied <= turnIndex || applied < updateTurn {
				return fmt.Errorf("workflow update at sequence %d has no ordered input application on a later workflow turn", update.appliedAt)
			}
			delete(applications, update.appliedAt)
			updateTurn = applied
			updateSourceMatches = history[update.appliedAt-1].ID == plan.conditionUpdateSource
		}
		if cancel := step.cancellation; cancel != nil {
			resume := projection.commandTurn(cancel.delivery)
			if resume < updateTurn || (!step.cancelledBeforeSchedule && resume <= turnIndex) {
				return errors.New("workflow cancellation delivery is outside its applying turn")
			}
			if err := step.bindCoalescedCancellationInput(applications, resume); err != nil {
				return err
			}
			if err := plan.bindPendingCancellationSignal(step, applications, resume); err != nil {
				return err
			}
			step.resumeTurn, turnIndex = resume, resume
			continue
		}
		if (plan.current != nil || plan.readOnly) && i == len(steps)-1 && step.resolved.IsZero() {
			if plan.cancellation != nil && plan.cancellation.delivery == 0 {
				if err := plan.bindPendingCancellationSignal(step, applications, lastTurn); err != nil {
					return err
				}
			}
			if plan.conditionUpdateWait != "" {
				if plan.current == nil || step.condition == nil || step.id != plan.conditionUpdateWait ||
					!updateSourceMatches || updateTurn != lastTurn-1 {
					return errors.New("condition input claim does not follow the committed update for its open wait")
				}
				step.resumeTurn = lastTurn
			}
			waiting = true
			break
		}
		if step.service != nil {
			if turnIndex, err = projection.bindServiceCall(step, applications, turnIndex, updateTurn, lastTurn); err != nil {
				return err
			}
			continue
		}
		if step.condition != nil && step.condition.updateReceipt != 0 {
			if len(step.updates) == 0 || step.updates[len(step.updates)-1].accepted.sequence != step.condition.updateReceipt {
				return errors.New("condition settlement does not identify its committed update")
			}
			resume := projection.commandTurn(step.resolvedAt)
			if resume < updateTurn || resume <= turnIndex {
				return errors.New("condition settlement does not follow its committed update turn")
			}
			step.resumeTurn = resume
			turnIndex = resume
			continue
		}
		sequence := step.resolvedAt
		if step.condition != nil && step.condition.signal != nil && step.condition.signal.application != 0 {
			sequence = step.condition.signal.application
		}
		resume, recorded := applications[sequence]
		if !recorded && plan.cancellation != nil && step.child != nil && i == len(steps)-1 &&
			turnIndex < lastTurn && sequence > plan.cancellation.request && sequence <= tail.HistoryStart &&
			(plan.cancellationWake || plan.cancellationChild.matches(step.child)) {
			// Cancellation owns the wake, either because its task was already
			// ready or because a released wait resumed on this child's close.
			waiting = true
			break
		}
		if plan.readOnly && !recorded && i == len(steps)-1 && sequence > step.openedAt {
			// History can contain a wake receipt before a workflow turn applies it.
			step.resolved = time.Time{}
			waiting = true
			break
		}
		if !recorded && step.child != nil && plan.legacyChildResumes != nil &&
			updateTurn == turnIndex && turnIndex < lastTurn && len(grouped[turnIndex+1]) == 0 {
			// Older Native exports retained the completing resume task even when
			// the plain child result was not in the explicit application list.
			nextCommand := history[len(history)-1].Sequence
			if i+1 < len(steps) {
				nextCommand = steps[i+1].openedAt
			}
			if plan.legacyChildResumes.matches(projection, history, sequence, nextCommand, turnIndex+1) {
				resume, recorded = turnIndex+1, true
			}
		}
		if !recorded || resume <= turnIndex || resume < updateTurn {
			return fmt.Errorf("history command at sequence %d has no input application on a later workflow turn", step.openedAt)
		}
		delete(applications, sequence)
		step.resumeTurn = resume
		turnIndex = resume
	}
	// Completing a durable prefix can release a pending cancellation onto
	// the next turn without any ordinary input application.
	if plan.cancellationWake && len(steps) != 0 && !waiting && turnIndex+1 == lastTurn &&
		projection.Turns[turnIndex].HistoryEnd != nil && *projection.Turns[turnIndex].HistoryEnd == tail.HistoryStart {
		steps[len(steps)-1].resumeTurn = lastTurn
		turnIndex = lastTurn
	}
	if len(applications) != 0 || (turnIndex != lastTurn && !waiting) {
		return errors.New("tracked workflow replay did not reach its final turn through recorded input applications")
	}
	return nil
}

// bindSignalDeliveries consumes the input application of each signal Native
// delivered while no wait could take it. Such a turn applies the signal and
// leaves the workflow where it was, so no command resumes on it. The signal
// the live claim delivers is its pending input.
func (plan replayTurnPlan) bindSignalDeliveries(deliveries []*signalDelivery, applications map[int]int) error {
	for _, delivery := range deliveries {
		sequence := delivery.applied
		if sequence == 0 {
			if plan.pending == nil || plan.pending.HistorySequence != delivery.receiptSequence {
				continue
			}
			sequence = delivery.receiptSequence
		}
		if _, recorded := applications[sequence]; !recorded {
			return fmt.Errorf("signal delivered at sequence %d has no input application", sequence)
		}
		delete(applications, sequence)
	}
	return nil
}

// A coalesced signal is still applied by the Server on completion. Its
// application stays on this turn even though cancellation resumes the callback.
func (step replayStep) bindCoalescedCancellationInput(applications map[int]int, turn int) error {
	sequence := step.resolvedAt
	requiresSignalApplication := step.signal != nil
	if step.condition != nil && step.condition.signal != nil && step.condition.signal.applied {
		sequence = step.condition.signal.application
		requiresSignalApplication = true
	}
	if sequence != 0 && sequence != step.cancellation.delivery {
		if applied, recorded := applications[sequence]; recorded {
			if applied != turn {
				return errors.New("coalesced cancellation input belongs to a different turn")
			}
			delete(applications, sequence)
		} else if requiresSignalApplication {
			return errors.New("coalesced cancellation signal has no recorded application")
		}
	}
	return nil
}

// A tracked claim may already carry the signal that woke it. Preserve that
// tentative receipt for Server completion while cancellation controls the callback.
func (plan replayTurnPlan) bindPendingCancellationSignal(step *replayStep, applications map[int]int, turn int) error {
	pending := plan.pending
	if pending == nil {
		return nil
	}
	var receipt int
	if step.signal != nil {
		receipt = step.signal.receiptSequence
	} else if step.condition != nil && step.condition.signal != nil {
		receipt = step.condition.signal.sequence
	}
	if pending.HistorySequence != receipt {
		return nil
	}
	if applied, ok := applications[pending.HistorySequence]; !ok || applied != turn {
		return errors.New("pending cancellation signal belongs to a different turn")
	}
	delete(applications, pending.HistorySequence)
	return nil
}

// bindGroupCancellation resumes a parallel group or selection on the turn
// that applies its cancellation delivery. Members that settled before the
// delivery don't wake the group on their own.
func (plan replayTurnPlan) bindGroupCancellation(steps []replayStep, applications map[int]int, turnIndex int) (int, error) {
	for _, step := range steps {
		if !opensOnTurn(step, plan.projection.Turns[turnIndex]) {
			return 0, errors.New("cancelled group members were not opened on the same logical turn")
		}
	}
	updateTurn, err := bindGroupUpdates(steps[0], applications, turnIndex)
	if err != nil {
		return 0, err
	}
	resume := plan.projection.commandTurn(steps[0].cancellation.delivery)
	if resume <= turnIndex || resume < updateTurn {
		return 0, errors.New("workflow cancellation delivery is outside its applying turn")
	}
	for i := range steps {
		if sequence := steps[i].resolvedAt; sequence != 0 {
			if applied, recorded := applications[sequence]; recorded && applied > resume {
				return 0, errors.New("cancelled group member applies after its cancellation")
			}
			delete(applications, sequence)
		}
		steps[i].resumeTurn = resume
	}
	return resume, nil
}
