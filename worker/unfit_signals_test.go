package worker

import (
	"encoding/json"
	"testing"
)

// A withdrawn event keeps its place, so later sequences still name the same events.
func TestAWithdrawnSignalKeepsItsPlaceInHistory(t *testing.T) {
	history := []historyEvent{
		{Sequence: 1, Kind: "WorkflowStarted"},
		{Sequence: 2, Kind: "SignalReceived"},
		{Sequence: 3, Kind: "SignalApplied"},
		{Sequence: 4, Kind: "SignalRejected", Payload: json.RawMessage(`{"withdrawn_history_sequences":[2,3]}`)},
		{Sequence: 5, Kind: "SignalReceived"},
	}
	left, err := withoutWithdrawn(history)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"WorkflowStarted", "SignalRejected", "SignalRejected", "SignalRejected", "SignalReceived"}
	if len(left) != len(want) {
		t.Fatalf("got %d events, want %d", len(left), len(want))
	}
	for index, kind := range want {
		if left[index].Kind != kind || left[index].Sequence != history[index].Sequence {
			t.Errorf("event %d is %s at %d, want %s", index, left[index].Kind, left[index].Sequence, kind)
		}
	}
	if history[1].Kind != "SignalReceived" {
		t.Error("the history of the caller changed")
	}
}
