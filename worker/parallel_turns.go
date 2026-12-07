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
		if event.Kind != "TimerScheduled" && event.Kind != "ConditionWaitOpened" {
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
	if group.parallelTimer.base == 0 && group.parallelCondition.base == 0 {
		return first
	}
	end := first + 1
	for end < len(steps) &&
		steps[end].parallelTimer.base == group.parallelTimer.base &&
		steps[end].parallelCondition.base == group.parallelCondition.base {
		end++
	}
	return end
}

func opensOnTurn(step replayStep, turn workflowTaskTurn) bool {
	return step.openedAt > turn.HistoryStart && (turn.HistoryEnd == nil || step.openedAt <= *turn.HistoryEnd)
}

func (plan replayTurnPlan) bindParallelTimers(steps []replayStep, applications map[int]int, turnIndex int, mayWait bool) (int, bool, error) {
	lastFiring, allFired := 0, true
	for _, step := range steps {
		if !opensOnTurn(step, plan.projection.Turns[turnIndex]) {
			return 0, false, errors.New("parallel timers were not opened on the same logical turn")
		}
		lastFiring = max(lastFiring, step.resolvedAt)
		allFired = allFired && step.resolvedAt != 0
	}
	resume, applied := applications[lastFiring]
	if !allFired || !applied {
		if !mayWait || applied {
			return 0, false, errors.New("parallel timer barrier has no complete recorded wake")
		}
		// A snapshot may contain a timer firing before the barrier applies
		// it. Keep the recorded opens and withhold their outcomes.
		for i := range steps {
			steps[i].resolved, steps[i].resolvedAt = time.Time{}, 0
		}
		return turnIndex, true, nil
	}
	if resume <= turnIndex || lastFiring > plan.projection.Turns[resume].HistoryStart {
		return 0, false, errors.New("parallel timer barrier wakes outside its applying turn")
	}
	delete(applications, lastFiring)
	for i := range steps {
		steps[i].resumeTurn = resume
	}
	return resume, false, nil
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
