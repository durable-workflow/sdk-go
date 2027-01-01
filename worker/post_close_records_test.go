package worker

import (
	"slices"
	"testing"
)

func TestReplayEndsAtTheOutcomeOfAClosedRun(t *testing.T) {
	for _, test := range []struct {
		name    string
		history []string
		want    []string
	}{
		{"closed run", []string{"WorkflowStarted", "ActivityCancelled", "WorkflowCancelled", "ActivityCancellationAcknowledged"},
			[]string{"WorkflowStarted", "ActivityCancelled", "WorkflowCancelled"}},
		{"closed run with policies", []string{"WorkflowStarted", "WorkflowFailed", "ParentClosePolicyApplied", "ActivityCancellationAcknowledged", "ParentClosePolicyFailed"},
			[]string{"WorkflowStarted", "WorkflowFailed"}},
		{"closed run that asked a child to cancel", []string{"WorkflowStarted", "WorkflowCompleted", "ParentCloseCancellationRequested", "ParentClosePolicyApplied", "SignalRejected", "ActivityCancellationAcknowledged"},
			[]string{"WorkflowStarted", "WorkflowCompleted"}},
		{"closed run that answered an update", []string{"WorkflowStarted", "WorkflowCompleted", "UpdateCompleted", "MessageCursorAdvanced", "ParentClosePolicyApplied", "UpdateRejected"},
			[]string{"WorkflowStarted", "WorkflowCompleted"}},
		{"open run", []string{"WorkflowStarted", "ActivityCancelled", "ActivityCancellationAcknowledged"},
			[]string{"WorkflowStarted", "ActivityCancelled", "ActivityCancellationAcknowledged"}},
		{"closed run that left an activity behind", []string{"WorkflowStarted", "WorkflowCancelled", "ActivityHeartbeatRecorded", "ActivityRetryScheduled", "ActivityStarted", "ActivityCompleted"},
			[]string{"WorkflowStarted", "WorkflowCancelled"}},
		{"open run with an activity", []string{"WorkflowStarted", "ActivityScheduled", "ActivityStarted", "ActivityCompleted"},
			[]string{"WorkflowStarted", "ActivityScheduled", "ActivityStarted", "ActivityCompleted"}},
		{"only an acknowledgement", []string{"ActivityCancellationAcknowledged"}, []string{"ActivityCancellationAcknowledged"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			got := untilOutcome(test.history, func(kind string) string { return kind })
			if !slices.Equal(got, test.want) {
				t.Fatalf("history = %v, want %v", got, test.want)
			}
		})
	}
}
