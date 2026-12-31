package worker

import (
	"encoding/json"
	"os"
	"slices"
	"testing"
)

// What replay does with an event type of the Server.
const (
	// The type is a step of the workflow, or changes how one ends.
	replayed = "replayed"
	// The type authors nothing. Replay passes over it, also in an open run.
	passedOver = "passed over"
	// The type is only recorded after a run's outcome, where replay ends.
	afterOutcome = "after the outcome"
	// The type ends a run.
	outcome = "outcome"
	// The Server records the type only for something that this SDK doesn't
	// author, or only in a schedule's own history. Replay refuses it.
	refused = "refused"
)

// serverHistoryEvents holds the decision for each type in the Server's list.
var serverHistoryEvents = map[string]string{
	"WorkflowStarted": replayed,

	"ActivityScheduled": replayed, "ActivityStarted": replayed, "ActivityHeartbeatRecorded": replayed, "ActivityRetryScheduled": replayed,
	"ActivityCompleted": replayed, "ActivityFailed": replayed, "ActivityCancelled": replayed, "ActivityTimedOut": replayed,
	"ActivityCancellationAcknowledged": replayed,

	"ChildWorkflowScheduled": replayed, "ChildRunStarted": replayed, "ChildRunCompleted": replayed, "ChildRunFailed": replayed,
	"ChildRunCancelled": replayed, "ChildRunTerminated": replayed, "ChildCancellationRequested": replayed, "ChildCancellationResolved": replayed,

	"ConditionWaitOpened": replayed, "ConditionWaitSatisfied": replayed, "ConditionWaitCancelled": replayed,
	"SignalWaitOpened": replayed, "SignalReceived": replayed, "SignalApplied": replayed, "SignalWaitCancelled": replayed,
	"MessageCursorAdvanced": replayed,
	"UpdateAccepted":        replayed, "UpdateApplied": replayed, "UpdateCompleted": replayed, "UpdateRejected": replayed,

	"TimerScheduled": replayed, "TimerFired": replayed, "TimerCancelled": replayed,
	"SideEffectRecorded": replayed, "VersionMarkerRecorded": replayed, "SearchAttributesUpserted": replayed, "MemoUpserted": replayed,
	"ExternalSignalRequested": replayed, "ExternalSignalDelivered": replayed, "ExternalSignalFailed": replayed,
	"ServiceCallStarted": replayed, "ServiceCallCompleted": replayed, "ServiceCallFailed": replayed, "ServiceCallCancelled": replayed,
	"SelectionResolved": replayed, "SelectionOperationCancelled": replayed,

	"CooperativeCancellationRequested": replayed, "CooperativeCancellationDelivered": replayed, "WorkflowTimeoutCleanupStarted": replayed,
	"CancellationScopeOpened": replayed, "ScopeCancellationRequested": replayed, "CancellationScopeRequested": replayed,
	"CancellationScopeDeliveryPrepared": replayed, "CancellationScopeDelivered": replayed, "CancellationScopeRequestConflicted": replayed,

	"StartAccepted": passedOver, "StartRejected": passedOver, "RepairRequested": passedOver, "ScheduleTriggered": passedOver,

	"ParentClosePolicyApplied": afterOutcome, "ParentClosePolicyFailed": afterOutcome, "ParentCloseCancellationRequested": afterOutcome,
	"SignalRejected": afterOutcome, "ArchiveRequested": afterOutcome, "WorkflowArchived": afterOutcome,

	"WorkflowCompleted": outcome, "WorkflowFailed": outcome, "WorkflowCancelled": outcome, "WorkflowTerminated": outcome,
	"WorkflowTimedOut": outcome, "WorkflowContinuedAsNew": outcome,
	// Each comes right before the outcome that it asked for.
	"CancelRequested": outcome, "TerminateRequested": outcome,

	// Go awaits a child through its own step, never through a selection handle.
	"ChildWorkflowAwaited": refused,
	// Only with SDK behavior flags, which the worker doesn't offer.
	"SdkBehaviorFlagsActivated": refused,
	// Go conditions don't request the input order that this needs.
	"SelectionCandidateReady": refused,
	// Only in runs imported from the PHP package.
	"FailureHandled": refused, "ConditionWaitTimedOut": refused, "ServiceOperationScheduled": refused, "ActivityOutcomeRejected": refused,
	// Only in a schedule's own history.
	"ScheduleCreated": refused, "SchedulePaused": refused, "ScheduleResumed": refused, "ScheduleUpdated": refused,
	"ScheduleDeleted": refused, "ScheduleTriggerSkipped": refused,
}

// A type that the Server adds needs a decision here, before a run has it in
// its history. CI also runs this with the list on the Server's main branch.
func TestEveryServerHistoryEventIsDecided(t *testing.T) {
	path, listed := os.Getenv("SERVER_HISTORY_EVENTS"), struct {
		Types []string
		Defs  struct {
			HistoryEventType struct{ Enum []string }
		} `json:"$defs"`
	}{}
	if path == "" {
		path = "../testdata/server-history-event-types.json"
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(data, &listed); err != nil {
		t.Fatal(err)
	}
	types := append(listed.Types, listed.Defs.HistoryEventType.Enum...)
	if len(types) < 80 {
		t.Fatalf("the Server's list has only %d types", len(types))
	}
	for _, kind := range types {
		if serverHistoryEvents[kind] == "" {
			t.Errorf("the Server can record %s, and nothing here says what replay does with it", kind)
		}
	}
	for kind := range serverHistoryEvents {
		if !slices.Contains(types, kind) {
			t.Errorf("the Server doesn't record %s", kind)
		}
	}
}

// What the Server records after a run's outcome doesn't stop its replay, so a
// closed run still answers queries.
func TestReplayEndsAtTheOutcome(t *testing.T) {
	export, err := os.ReadFile("testdata/native-3.70.1-duplicate-starts-export.json")
	if err != nil {
		t.Fatal(err)
	}
	registry := duplicateStartRegistry(t, "fixture.dev-server-start-options", "fixture.dev-server-start-options.release")
	for kind, decision := range serverHistoryEvents {
		// The Server also records the refusal of a late update there.
		if decision != afterOutcome && kind != "UpdateRejected" {
			continue
		}
		var bundle map[string]any
		if err := json.Unmarshal(export, &bundle); err != nil {
			t.Fatal(err)
		}
		events := bundle["history_events"].([]any)
		late := map[string]any{}
		for key, value := range events[len(events)-1].(map[string]any) {
			late[key] = value
		}
		late["id"], late["sequence"], late["type"], late["payload"] = "01MAFLATEEVENT000000000000", len(events)+1, kind, map[string]any{}
		bundle["history_events"] = append(events, late)
		bundle["workflow"].(map[string]any)["last_history_sequence"] = len(events) + 1
		changed, err := json.Marshal(bundle)
		if err != nil {
			t.Fatal(err)
		}
		if err := ReplayExport(t.Context(), registry, changed); err != nil {
			t.Errorf("%s after the outcome: %v", kind, err)
		}
	}
}
