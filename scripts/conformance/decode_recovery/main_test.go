package main

import (
	"reflect"
	"testing"
)

// The two rows of the hand-out belong to the history that a task gets for a
// signal. A third row still counts as a change.
func TestThroughHandOutTakesExactlyItsTwoRows(t *testing.T) {
	type payload = map[string]any
	rows := func(later ...event) []event {
		events := append([]event{
			{Type: "WorkflowStarted"}, {Type: "SignalWaitOpened", Payload: payload{"sequence": 1.0}},
			{Type: "SignalReceived", Payload: payload{"signal_id": "signal-1", "command": payload{"message_sequence": 4.0}}},
		}, later...)
		for i := range events {
			events[i].Sequence = i + 1
		}
		return events
	}
	applied := event{Type: "SignalApplied", Payload: payload{"signal_id": "signal-1"}}
	cursor := event{Type: "MessageCursorAdvanced", Payload: payload{"stream_key": "instance:run", "new_position": 4.0}}
	otherSignal := event{Type: "SignalApplied", Payload: payload{"signal_id": "signal-2"}}
	timer := event{Type: "TimerScheduled", Payload: payload{"sequence": 2.0}}

	handedOut := eventKeys(rows(applied, cursor))
	if got := throughHandOut(rows(applied, cursor), 3); !reflect.DeepEqual(got, handedOut) {
		t.Fatalf("the hand-out ends at %v", got)
	}
	for _, third := range []event{cursor, timer, otherSignal} {
		events := rows(applied, cursor, third)
		if got := throughHandOut(events, 3); !reflect.DeepEqual(got, handedOut) || reflect.DeepEqual(got, eventKeys(events)) {
			t.Errorf("%s after the hand-out counts as a part of it: %v", third.Type, got)
		}
	}
	for name, later := range map[string][]event{
		"nothing":            nil,
		"no cursor":          {applied},
		"another order":      {cursor, applied},
		"another signal":     {otherSignal, cursor},
		"another position":   {applied, {Type: cursor.Type, Payload: payload{"stream_key": "instance:run", "new_position": 5.0}}},
		"another stream":     {applied, {Type: cursor.Type, Payload: payload{"stream_key": "orders", "new_position": 4.0}}},
		"a row between them": {applied, timer, cursor},
	} {
		if got := throughHandOut(rows(later...), 3); !reflect.DeepEqual(got, eventKeys(rows())) {
			t.Errorf("%s: the history goes on after the signal: %v", name, got)
		}
	}
}
