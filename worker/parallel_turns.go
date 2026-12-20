package worker

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"
)

func hasParallelWaits(history []historyEvent) bool {
	for _, event := range history {
		if event.Kind != "TimerScheduled" && event.Kind != "ConditionWaitOpened" && event.Kind != "ActivityScheduled" &&
			event.Kind != "ChildWorkflowScheduled" {
			continue
		}
		var payload struct {
			ID   string               `json:"parallel_group_id"`
			Path []parallelGroupFrame `json:"parallel_group_path"`
		}
		if json.Unmarshal(event.Payload, &payload) == nil && (payload.ID != "" || len(payload.Path) != 0) {
			return true
		}
	}
	return false
}

func parallelTurnGroupEnd(steps []replayStep, first int) int {
	group := steps[first]
	if group.selectionHistory != nil {
		return first + selectionSpan(steps, first)
	}
	if group.parallelBarrier.base == 0 && group.parallelCondition.base == 0 {
		return first
	}
	end := first + 1
	for end < len(steps) &&
		steps[end].parallelBarrier.belongsTo(group.parallelBarrier) &&
		steps[end].parallelCondition.base == group.parallelCondition.base {
		end++
	}
	return end
}

func opensOnTurn(step replayStep, turn workflowTaskTurn) bool {
	return step.openedAt > turn.HistoryStart && (turn.HistoryEnd == nil || step.openedAt <= *turn.HistoryEnd)
}

func (plan replayTurnPlan) bindParallelBarrier(steps []replayStep, applications map[int]int, turnIndex, nextCommand int, mayWait bool) (int, bool, error) {
	for _, step := range steps {
		if !opensOnTurn(step, plan.projection.Turns[turnIndex]) {
			return 0, false, errors.New("parallel barrier members were not opened on the same logical turn")
		}
	}
	updateTurn, err := bindGroupUpdates(steps[0], applications, turnIndex)
	if err != nil {
		return 0, false, err
	}
	outcome := barrierOutcome(steps)
	resume, applied := applications[outcome.sequence]
	// Native records a group wake input only for a group of one kind of
	// member without the settle policy, and only once the run requires
	// group inputs. Other groups, including mixed groups, wake at the next
	// history cut.
	group := steps[0].parallelBarrier
	legacy := group.kind == "activity" || group.kind == "mixed" || group.policy == groupPolicySettle
	if !applied && outcome.sequence != 0 && legacy && !steps[0].requiresGroupInput {
		resume, applied = plan.legacyGroupedWakeTurn(steps[outcome.member].resolvedAt, turnIndex, nextCommand)
	}
	if !applied {
		if !mayWait {
			return 0, false, errors.New("parallel barrier has no recorded wake")
		}
		// A snapshot may contain a member resolution before the applying
		// turn. Keep the recorded opens and withhold their outcomes.
		for i := range steps {
			steps[i].resolved, steps[i].resolvedAt = time.Time{}, 0
		}
		return turnIndex, true, nil
	}
	if resume <= turnIndex || resume < updateTurn || outcome.sequence > plan.projection.Turns[resume].HistoryStart {
		return 0, false, errors.New("parallel barrier wakes outside its applying turn")
	}
	delete(applications, outcome.sequence)
	for i := range steps {
		steps[i].resumeTurn = resume
	}
	return resume, false, nil
}

// bindGroupUpdates consumes the input application of each update that
// Native committed while an activity/timer group or selection waited. They
// are bound to the group's first member. Each applies on its own later turn,
// in order, and the group can resume no earlier than the last of them.
func bindGroupUpdates(first replayStep, applications map[int]int, opened int) (int, error) {
	updateTurn := opened
	for _, update := range first.updates {
		applied, recorded := applications[update.appliedAt]
		if !recorded || applied <= opened || applied < updateTurn {
			return 0, fmt.Errorf("workflow update at sequence %d has no ordered input application while its group waited", update.appliedAt)
		}
		delete(applications, update.appliedAt)
		updateTurn = applied
	}
	return updateTurn, nil
}

// Legacy groups make their resolution available at the first subsequent
// history cut. A closed turn also needs a following authored command,
// since a waiting turn alone does not prove the outcome was applied.
func (plan replayTurnPlan) legacyGroupedWakeTurn(wake, opened, nextCommand int) (int, bool) {
	turns := plan.projection.Turns
	for index := opened + 1; index < len(turns); index++ {
		turn := turns[index]
		if wake > turn.HistoryStart {
			continue
		}
		priorEnd := turns[index-1].HistoryEnd
		if priorEnd == nil || wake <= *priorEnd {
			return 0, false
		}
		if turn.HistoryEnd != nil {
			return index, nextCommand > turn.HistoryStart && nextCommand <= *turn.HistoryEnd
		}
		return index, plan.current != nil && plan.pending == nil
	}
	return 0, false
}

func (plan replayTurnPlan) bindParallelConditions(history []historyEvent, steps []replayStep, applications map[int]int, entryTurn int, mayWait bool) (int, bool, error) {
	wakeTurns, err := plan.bindParallelConditionOutcomes(history, steps, applications)
	if err != nil {
		return 0, false, err
	}
	latest := make([]*replayStep, steps[0].parallelCondition.size)
	turnIndex := entryTurn
	for i := range steps {
		step := &steps[i]
		slot := step.parallelCondition.index
		previous := latest[slot]
		openTurn := entryTurn
		if previous != nil {
			if previous.resumeTurn <= previous.parallelOpenTurn || previous.condition.signal == nil {
				return 0, false, errors.New("parallel condition reopen has no earlier applying signal")
			}
			openTurn = previous.resumeTurn
		}
		if !opensOnTurn(*step, plan.projection.Turns[openTurn]) {
			return 0, false, fmt.Errorf("parallel condition opening at sequence %d is outside logical turn %d", step.openedAt, openTurn+1)
		}
		step.parallelOpenTurn = openTurn
		latest[slot] = step
		if step.resolvedAt == 0 {
			continue
		}
		if step.resumeTurn == 0 {
			// Native can fire early condition timers before a later sibling
			// wakes the barrier. The later input applies those timers too.
			for _, wake := range wakeTurns {
				if wake > openTurn && step.resolvedAt <= plan.projection.Turns[wake].HistoryStart {
					step.resumeTurn = wake
					break
				}
			}
		}
		if step.resumeTurn == 0 && mayWait && step.condition.fired {
			step.resolved, step.resolvedAt = time.Time{}, 0
			continue
		}
		if err := plan.checkParallelConditionWake(*step); err != nil {
			return 0, false, err
		}
		turnIndex = max(turnIndex, step.resumeTurn)
	}
	for _, step := range latest {
		if step.resolvedAt == 0 {
			if !mayWait {
				return 0, false, errors.New("parallel condition group still waits at completion")
			}
			return turnIndex, true, nil
		}
	}
	return turnIndex, false, nil
}

func (plan replayTurnPlan) bindParallelConditionOutcomes(history []historyEvent, steps []replayStep, applications map[int]int) ([]int, error) {
	signalTurns := make(map[*conditionSignal]int)
	var wakeTurns []int
	for i := range steps {
		step := &steps[i]
		if step.resolvedAt == 0 {
			continue
		}
		ref := step.resolvedAt
		signal := step.condition.signal
		if signal != nil {
			if !signal.applied {
				if plan.pending == nil || plan.pending.HistorySequence != signal.sequence {
					return nil, errors.New("parallel condition claim lacks its pending signal reference")
				}
				ref = signal.sequence
			} else if signal.application > 0 && history[signal.application-1].Kind == "SignalApplied" {
				ref = signal.application
			}
		}
		turn, applied := applications[ref]
		if signal != nil {
			if earlier, shared := signalTurns[signal]; shared {
				if applied && turn != earlier {
					return nil, errors.New("parallel condition siblings applied one signal on different turns")
				}
				if !applied && ref == step.resolvedAt && signal.applied &&
					history[ref-1].Kind == "ConditionWaitSatisfied" {
					return nil, errors.New("parallel condition sibling lacks its recorded input reference")
				}
				turn, applied = earlier, true
			} else if applied {
				signalTurns[signal] = turn
			} else {
				return nil, errors.New("parallel condition signal has no applying logical turn")
			}
		}
		if applied {
			delete(applications, ref)
			step.resumeTurn = turn
			wakeTurns = append(wakeTurns, turn)
		}
	}
	slices.Sort(wakeTurns)
	return slices.Compact(wakeTurns), nil
}

func (plan replayTurnPlan) checkParallelConditionWake(step replayStep) error {
	if step.resumeTurn <= step.parallelOpenTurn {
		return errors.New("parallel condition wake does not follow its opening turn")
	}
	turn := plan.projection.Turns[step.resumeTurn]
	if signal := step.condition.signal; signal != nil {
		if signal.sequence > turn.HistoryStart ||
			(signal.applied && (step.resolvedAt <= turn.HistoryStart ||
				(turn.HistoryEnd != nil && step.resolvedAt > *turn.HistoryEnd))) {
			return errors.New("parallel condition signal or satisfaction is outside its applying turn")
		}
	} else if step.resolvedAt > turn.HistoryStart {
		return errors.New("parallel condition timer fired after its applying turn began")
	}
	return nil
}
