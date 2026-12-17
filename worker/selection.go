package worker

import (
	"encoding/json"
	"errors"

	"go.durable-workflow.com/sdk/internal/workflowcontext"
)

const cancelSelectionCommand = "cancel_selection_operation"

func selectionKeyOf(member workflowcontext.SelectMember) string {
	if member.Kind == "signal" {
		encoded, _ := json.Marshal(member.Name)
		return string(encoded)
	}
	return `"` + member.Kind + `"`
}

func (r *workflowReplay) selectMembers(members []workflowcontext.SelectMember, source workflowcontext.Source) (workflowcontext.Selection, error) {
	var result workflowcontext.Selection
	if err := r.canRun(); err != nil {
		return result, err
	}
	if err := r.scopeMember(r.takeScope(), "a selection"); err != nil {
		return result, err
	}
	group, admitted := selectionPair(members[0].Kind, members[1].Kind)
	if len(members) != selectionSize || !admitted {
		r.fault = errors.New("workflow selection has an unsupported member pair")
		return result, r.fault
	}
	delays := make([]int64, len(members))
	waits := false
	for index, member := range members {
		switch member.Kind {
		case "timer":
			delay, err := r.timerDelay(member.Delay)
			if err != nil {
				r.fault = err
				return result, err
			}
			delays[index] = delay
		case "child", "signal":
			waits = true
		}
	}
	base := r.nextSequence()
	planned := make([]selectionMember, len(members))
	for index, member := range members {
		planned[index] = selectionMember{base: base, index: index, key: selectionKeyOf(member), kind: member.Kind, group: group}
	}
	if waits && r.cancellation != nil {
		// Native delivers cancellation to activity/timer selections only.
		r.fault = errors.New("child and signal selections require a workflow without cancellation delivery")
		return result, r.fault
	}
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
		explicitPolicy := false
		for _, member := range members {
			explicitPolicy = explicitPolicy || member.Activity.CancellationPolicy != "" || member.Child.CancellationPolicy != ""
		}
		if !r.timerSelection || len(r.prefix)+selectionSize > parallelBatchLimit || explicitPolicy {
			r.fault = errors.New("workflow selection is unavailable for this server, command batch, or cancellation policy")
			return result, r.fault
		}
		for index, member := range members {
			var command workflowCommand
			switch member.Kind {
			case "activity":
				command = activityCommand(member.Name, member.Arguments, member.Activity, source)
			case "timer":
				command = workflowCommand{Type: "start_timer", DelaySeconds: delays[index], source: source}
			case "child":
				if member.Child.ParentClosePolicy == "request_cancellation" && !r.cooperativeCancellation {
					r.fault = errors.New("child workflow cancellation policy requires a negotiated cooperative worker")
					return result, r.fault
				}
				command = workflowCommand{
					Type: "start_child_workflow", WorkflowType: member.Name, Arguments: &avroEnvelope{Codec: "avro", Blob: member.Arguments},
					ParentClosePolicy: member.Child.ParentClosePolicy, source: source,
				}
			case "signal":
				command = workflowCommand{Type: "open_signal_wait", SignalName: member.Name, source: source}
			}
			command.Sequence, command.parallelGroup = base+index, planned[index].wire()
			r.prefix = append(r.prefix, command)
		}
		return result, r.yield(nil)
	}
	pair, complete := selectionSteps(r.steps, r.cursor+1)
	matches := complete
	for index, member := range members {
		if !matches {
			break
		}
		step := pair[index]
		matches = step.selection == planned[index]
		switch member.Kind {
		case "activity":
			matches = matches && step.activity != nil && step.activity.matches(member.Name, member.Arguments, member.Activity)
		case "timer":
			matches = matches && step.delay == delays[index]
		case "child":
			matches = matches && step.child != nil && step.child.identity.WorkflowType == member.Name &&
				step.child.identity.RequestedID == "" && childPolicy(step.child.identity.Cancellation) == "abandon" &&
				childPolicy(step.child.identity.ParentClose) == childPolicy(member.Child.ParentClosePolicy)
		case "signal":
			matches = matches && step.signal != nil && step.signal.name == member.Name
		}
	}
	if !matches {
		return result, r.wrongCommand("recorded selection", r.steps[r.cursor].kind(), source)
	}
	history := pair[0].selectionHistory
	if cancel := r.cancellation; cancel != nil && cancel.delivery == 0 &&
		(history.resolvedAt == 0 || history.resolvedAt >= cancel.request) {
		return result, r.requestGroupCancellation(base, selectionSize)
	}
	winnerIndex := history.winner
	if history.resolvedAt == 0 {
		// A claimed signal wins when this task applies it: the Server
		// records the winner on completion.
		winnerIndex = -1
		for index, step := range pair {
			if step.signal != nil && step.signal.pendingApplication && pair[1-index].resolvedAt == 0 {
				winnerIndex = index
			}
		}
	}
	if winnerIndex < 0 || (history.resolvedAt != 0 && len(r.turns) != 0 && !history.applied) {
		return result, r.yield(nil)
	}
	result.Winner = winnerIndex
	winner := pair[winnerIndex]
	destination := members[winnerIndex].Destination
	switch {
	case winner.activity != nil:
		if winner.activity.failure != nil {
			result.Failure = winner.activity.failure
		} else if err := r.decodeActivityResult(winner.activity, destination); err != nil {
			return result, err
		}
	case winner.child != nil:
		if winner.child.failure != nil {
			result.Failure = winner.child.failure
		} else if err := r.decodeChildResult(winner.child, destination); err != nil {
			return result, err
		}
	case winner.signal != nil:
		if err := winner.signal.input.Decode(destination); err != nil {
			r.fault = &workflowHistoryDecodeError{
				event: "SignalReceived", sequence: winner.signal.receiptSequence, reason: "payload_type_mismatch", cause: err,
			}
			return result, r.fault
		}
	}
	for range pair {
		if err := r.advance(winner.resolved); err != nil {
			return result, err
		}
	}
	loser := pair[1-winnerIndex]
	if waits {
		result.Cancel = func(workflowcontext.Source) error {
			return errors.New("the Server cancels only activity and timer selection losers")
		}
		return result, nil
	}
	result.Cancel = func(source workflowcontext.Source) error {
		return r.cancelSelectionLoser(history, loser, source)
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
