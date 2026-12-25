package worker

import (
	"testing"
)

// What Server 3.79.0 records if a worker is lost during a local activity that
// has no attempt left: a message, and no type.
func TestInterruptedLocalActivityFailureCanBeReplayed(t *testing.T) {
	message := "Local activity attempt was interrupted before a terminal event."
	event := historyEvent{Kind: "ActivityFailed", Sequence: 14}
	payload := stepEvent{Activity: "refund", ActivityID: "execution", AttemptID: "attempt", FailureID: "failure", Message: message}

	failure, err := recordedActivityFailure(event, payload, replayPayloadReader{})
	if err != nil {
		t.Fatalf("the run would stand still: %v", err)
	}
	application := failure.Cause
	if application == nil || application.Type != "interrupted" || application.Message != message {
		t.Fatalf("cause = %#v", application)
	}

	payload.Message = ""
	if _, err := recordedActivityFailure(event, payload, replayPayloadReader{}); err == nil {
		t.Fatal("a failure without a message was accepted")
	}
}
