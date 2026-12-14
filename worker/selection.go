package worker

import (
	"errors"
	"time"

	"go.durable-workflow.com/sdk/internal/workflowcontext"
)

const cancelSelectionCommand = "cancel_selection_operation"

func (r *workflowReplay) selectActivityTimer(name, arguments string, options workflowcontext.ActivityOptions, duration time.Duration, destination any, source workflowcontext.Source) (workflowcontext.Selection, error) {
	var result workflowcontext.Selection
	if err := r.canRun(); err != nil {
		return result, err
	}
	if len(r.updateHandlers) != 0 || r.claimedUpdate != nil {
		r.fault = errors.New("activity/timer selection requires a workflow without update handlers")
		return result, r.fault
	}
	delay, err := r.timerDelay(duration)
	if err != nil {
		r.fault = err
		return result, err
	}
	base := r.nextSequence()
	activity := selectionMember{base: base, index: 0, key: `"activity"`, kind: "activity"}
	timer := selectionMember{base: base, index: 1, key: `"timer"`, kind: "timer"}
	if cancelled, err := r.groupCancellation(base, selectionSize, source); cancelled {
		return result, err
	}
	if r.cursor == len(r.steps) {
		if r.offline {
			return result, r.yield(nil)
		}
		if err := r.requestGroupCancellation(base, selectionSize); err != nil {
			return result, err
		}
		if !r.timerSelection || len(r.prefix)+selectionSize > parallelBatchLimit ||
			options.CancellationPolicy != "" {
			r.fault = errors.New("activity/timer selection is unavailable for this server, command batch, or cancellation policy")
			return result, r.fault
		}
		scheduledActivity := activityCommand(name, arguments, options, source)
		scheduledActivity.Sequence, scheduledActivity.parallelGroup = base, activity.wire()
		timerCommand := workflowCommand{
			Type: "start_timer", Sequence: base + 1, DelaySeconds: delay, parallelGroup: timer.wire(), source: source,
		}
		r.prefix = append(r.prefix, scheduledActivity, timerCommand)
		return result, r.yield(nil)
	}
	pair, complete := selectionSteps(r.steps, r.cursor+1)
	if !complete || pair[0].selection != activity || pair[1].selection != timer ||
		pair[0].activity == nil || !pair[0].activity.matches(name, arguments, options) || pair[1].delay != delay {
		return result, r.wrongCommand("recorded activity/timer selection", r.steps[r.cursor].kind(), source)
	}
	group := pair[0].selectionHistory
	if cancel := r.cancellation; cancel != nil && cancel.delivery == 0 &&
		(group.resolvedAt == 0 || group.resolvedAt >= cancel.request) {
		return result, r.requestGroupCancellation(base, selectionSize)
	}
	if group.resolvedAt == 0 || (len(r.turns) != 0 && !group.applied) {
		return result, r.yield(nil)
	}
	winner := pair[group.winner]
	if winner.activity != nil {
		result.ActivityWon = true
		if winner.activity.failure != nil {
			result.Failure = winner.activity.failure
		} else if err := r.decodeActivityResult(winner.activity, destination); err != nil {
			return result, err
		}
	}
	for range pair {
		if err := r.advance(winner.resolved); err != nil {
			return result, err
		}
	}
	loser := pair[1-group.winner]
	result.Cancel = func(source workflowcontext.Source) error {
		return r.cancelSelectionLoser(group, loser, source)
	}
	return result, nil
}

func (r *workflowReplay) nextSelectionCancellation() *selectionHistory {
	var next *selectionHistory
	for _, group := range r.cancelSelections {
		if !group.consumed && (next == nil || group.cancelledAt < next.cancelledAt) {
			next = group
		}
	}
	return next
}

func (r *workflowReplay) cancelSelectionLoser(group *selectionHistory, loser replayStep, source workflowcontext.Source) error {
	if err := r.canExecute(); err != nil {
		return err
	}
	if group.consumed {
		return nil
	}
	if group.cancelledAt != 0 {
		if r.nextSelectionCancellation() != group || r.cursor != group.cancelCursor ||
			(len(r.turns) != 0 && r.turnIndex != group.cancelTurn) {
			r.fault = errors.New("workflow selection cancellation moved from its recorded position")
			return r.fault
		}
		group.consumed = true
		return nil
	}
	cut := r.historySize
	if len(r.turns) != 0 {
		cut = r.turns[r.turnIndex].HistoryStart
	} else if r.cursor < len(r.steps) {
		cut = r.steps[r.cursor].openedAt - 1
	}
	if loser.resolvedAt != 0 && loser.resolvedAt <= cut {
		group.consumed = true
		return nil
	}
	if r.offline && r.cursor == len(r.steps) {
		return r.yield(nil)
	}
	if r.offline || r.cursor < len(r.steps) || !r.timerSelection || len(r.prefix) >= parallelBatchLimit {
		r.fault = errors.New("workflow selection cancellation has no matching recorded command or live capability")
		return r.fault
	}
	group.consumed = true
	r.prefix = append(r.prefix, workflowCommand{
		Type: cancelSelectionCommand, selectionReceipt: loser.selection.cancellation(loser.id), source: source,
	})
	return nil
}
