package worker

import (
	"cmp"
	"encoding/json"
	"slices"
)

// Delete this file with old_server.go.

// replayOrder is the order in which replay reads a run's events. It is the
// recorded one, except where a step was recorded before the message that led
// to it.
//
// A Server before 3.77.0 records some steps while their task still runs, such
// as the opening of a cancellation scope, and the task's message only when the
// task completes. Server 3.77.0 records the message when it hands out the
// task.
//
//	SignalWaitOpened#1, SignalReceived, CancellationScopeOpened#2, MessageCursorAdvanced, SignalApplied#1
type replayOrder struct {
	history []historyEvent
	indexes []int
	// places holds how far each event is read before its recorded place.
	places map[int]int
}

func newReplayOrder(history []historyEvent, start int) *replayOrder {
	order := &replayOrder{history: history, places: make(map[int]int)}
	for index := start; index < len(history); index++ {
		order.indexes = append(order.indexes, index)
	}
	return order
}

func (order *replayOrder) more() bool { return len(order.indexes) != 0 }

func (order *replayOrder) next() int {
	index := order.indexes[0]
	order.indexes = order.indexes[1:]
	return index
}

// messageFirst puts the next application of a message that had arrived
// before the event at index ahead of it. It reports whether there is one.
func (order *replayOrder) messageFirst(index int) bool {
	from := 0
	for from < len(order.indexes) && !messageApplication(order.history[order.indexes[from]]) {
		from++
	}
	to := from
	for to < len(order.indexes) && messageApplication(order.history[order.indexes[to]]) {
		to++
	}
	if from == to || !order.receivedBefore(index, order.indexes[from:to]) {
		return false
	}
	moved := slices.Clone(order.indexes[from:to])
	for _, at := range moved {
		order.places[order.history[at].Sequence] = order.history[at].Sequence - order.history[index].Sequence + 1
	}
	moved = append(moved, index)
	moved = append(moved, order.indexes[:from]...)
	order.indexes = append(moved, order.indexes[to:]...)
	return true
}

// receivedBefore reports whether the applied message is received before the
// event at index.
func (order *replayOrder) receivedBefore(index int, application []int) bool {
	for _, at := range application {
		signal := appliedSignal(order.history[at])
		if signal != "" {
			return signalReceived(order.history[:index], signal)
		}
	}
	return false
}

func signalReceived(history []historyEvent, id string) bool {
	return slices.ContainsFunc(history, func(event historyEvent) bool {
		var received struct {
			SignalID string `json:"signal_id"`
		}
		return event.Kind == "SignalReceived" && json.Unmarshal(event.Payload, &received) == nil && received.SignalID == id
	})
}

// appliedSignal is the ID of the signal that the event applies, if any.
func appliedSignal(event historyEvent) string {
	var signal struct {
		ID          string `json:"signal_id"`
		ConditionID string `json:"workflow_signal_id"`
	}
	switch event.Kind {
	case "SignalApplied", "ConditionWaitSatisfied":
		if json.Unmarshal(event.Payload, &signal) != nil {
			return ""
		}
	}
	return cmp.Or(signal.ID, signal.ConditionID)
}

func messageEvent(kind string) bool {
	switch kind {
	case "SignalReceived", "MessageCursorAdvanced", "SignalApplied", "ConditionWaitSatisfied", "SelectionResolved",
		"UpdateAccepted", "UpdateApplied", "UpdateCompleted", "UpdateRejected":
		return true
	}
	return false
}

// messageApplication reports whether the event belongs to the application of
// a message at the end of its task.
func messageApplication(event historyEvent) bool {
	switch event.Kind {
	case "MessageCursorAdvanced", "SignalApplied", "ConditionWaitSatisfied", "SelectionResolved":
		return true
	case "TimerCancelled":
		var timer struct {
			Kind string `json:"timer_kind"`
		}
		return json.Unmarshal(event.Payload, &timer) == nil && timer.Kind == "condition_timeout"
	}
	return false
}

// awaitsMessage reports whether the workflow's last step waits for a message.
func awaitsMessage(steps []replayStep) bool {
	at := lastOperation(steps)
	if at == 0 || acceptsNextSchedule(steps, parallelBarrierMember{}) {
		return false
	}
	step := steps[at-1]
	return step.signal != nil || step.condition != nil || step.selectionHistory != nil
}
