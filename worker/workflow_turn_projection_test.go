package worker

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"reflect"
	"testing"
)

func TestSharedLogicalWorkflowTurnVectors(t *testing.T) {
	data, err := os.ReadFile("testdata/workflow-task-turn-v1-vectors.json")
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(data)
	if hex.EncodeToString(sum[:]) != "aa0270e989c6a5f8ffe638024d6fe6ae04af29d40331d8c05a5687e3caa7707e" {
		t.Fatal("workflow turn vectors differ from the merged Workflow source")
	}
	var fixture struct {
		Vectors []struct {
			workflowTurnProjection
			ID              string            `json:"id"`
			HistorySequence int               `json:"history_sequence"`
			Current         *workflowTaskTurn `json:"workflow_task_turn"`
			CommandBefore   int               `json:"last_command_sequence_before"`
			CommandAfter    int               `json:"last_command_sequence_after"`
		} `json:"vectors"`
	}
	if err := json.Unmarshal(data, &fixture); err != nil {
		t.Fatal(err)
	}
	seen := map[string]bool{}
	for _, vector := range fixture.Vectors {
		t.Run(vector.ID, func(t *testing.T) {
			seen[vector.ID] = true
			kinds := []string{"StartAccepted", "WorkflowStarted", "TimerScheduled", "TimerFired", "SdkBehaviorFlagsActivated", "WorkflowCompleted"}
			switch vector.ID {
			case "one_input_application_across_two_equal_cut_turns", "application_outcome_predates_applying_turn_start":
				kinds[2], kinds[3], kinds[4] = "SignalReceived", "SignalApplied", "TimerScheduled"
			}
			perTurn, err := vector.groupInputs(turnFixtureHistory(kinds[:vector.HistorySequence]...))
			if err != nil || len(perTurn) != len(vector.Turns) {
				t.Fatalf("invalid turn projection: %v", err)
			}
			if vector.Current != nil {
				index := vector.Current.Sequence - 1
				if index < 0 || index >= len(vector.Turns) || !reflect.DeepEqual(*vector.Current, vector.Turns[index]) {
					t.Fatal("the current claim does not identify its recorded turn")
				}
			}
			switch vector.ID {
			case "one_input_application_across_two_equal_cut_turns":
				if vector.CommandAfter != vector.CommandBefore || !reflect.DeepEqual(perTurn, [][]int{nil, {4}}) {
					t.Fatalf("equal cuts scheduled the input on the wrong turn: %v", perTurn)
				}
			case "application_outcome_predates_applying_turn_start":
				if !reflect.DeepEqual(perTurn, [][]int{nil, {4}}) || vector.Turns[1].HistoryStart <= perTurn[1][0] {
					t.Fatalf("an earlier outcome lost its applying turn: %v", perTurn)
				}
			case "legacy_history_has_no_turn_projection":
				if len(perTurn) != 0 {
					t.Fatal("legacy history acquired turn ordinals")
				}
			}
		})
	}
	for _, name := range []string{
		"one_input_application_across_two_equal_cut_turns",
		"application_outcome_predates_applying_turn_start",
		"legacy_history_has_no_turn_projection",
	} {
		if !seen[name] {
			t.Errorf("shared vectors omitted %s", name)
		}
	}
}

func turnFixtureHistory(kinds ...string) []historyEvent {
	history := make([]historyEvent, len(kinds))
	for index, kind := range kinds {
		history[index] = historyEvent{Sequence: index + 1, Kind: kind}
	}
	return history
}

func TestWorkflowTurnProjectionRefusesInconsistentEvidence(t *testing.T) {
	end := 4
	for _, tc := range []struct {
		name   string
		mutate func(*workflowTurnProjection)
	}{
		{name: "missing ordinal", mutate: func(p *workflowTurnProjection) { p.Turns[1].Sequence = 3 }},
		{name: "open predecessor", mutate: func(p *workflowTurnProjection) { p.Turns[0].HistoryEnd = nil }},
		{name: "missing applying turn", mutate: func(p *workflowTurnProjection) { p.Inputs[0].TurnSequence = 3 }},
		{name: "missing history event", mutate: func(p *workflowTurnProjection) { p.Inputs[0].HistorySequence = 6 }},
		{name: "missing application reference", mutate: func(p *workflowTurnProjection) { p.Inputs = nil }},
		{name: "future event for applying turn", mutate: func(p *workflowTurnProjection) {
			p.Inputs[0] = workflowTaskTurnInput{HistorySequence: 5, TurnSequence: 1}
		}},
		{name: "duplicate application", mutate: func(p *workflowTurnProjection) { p.Inputs = append(p.Inputs, p.Inputs[0]) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			projection := workflowTurnProjection{
				Turns: []workflowTaskTurn{
					{Sequence: 1, HistoryStart: 4, HistoryEnd: &end},
					{Sequence: 2, HistoryStart: 4},
				},
				Inputs: []workflowTaskTurnInput{{HistorySequence: 4, TurnSequence: 2}},
			}
			tc.mutate(&projection)
			history := turnFixtureHistory("StartAccepted", "WorkflowStarted", "SignalReceived", "SignalApplied", "UpdateApplied")
			if tc.name != "future event for applying turn" {
				history[4].Kind = "TimerScheduled"
			}
			if got, err := projection.groupInputs(history); err == nil || got != nil {
				t.Fatalf("inconsistent evidence produced %v, error %v", got, err)
			}
		})
	}
}

func TestWorkflowTurnInputMustReferenceApplicationEvidence(t *testing.T) {
	ending := 4
	projection := workflowTurnProjection{
		Turns:  []workflowTaskTurn{{Sequence: 1, HistoryStart: 3, HistoryEnd: &ending}},
		Inputs: []workflowTaskTurnInput{{HistorySequence: 4, TurnSequence: 1}},
	}
	for _, test := range []struct {
		kind string
		ok   bool
	}{
		{kind: "SignalApplied", ok: true},
		{kind: "UpdateApplied", ok: true},
		{kind: "SignalReceived"},
		{kind: "UpdateAccepted"},
		{kind: "ConditionWaitSatisfied"},
		{kind: "TimerFired"},
		{kind: "WorkflowStarted"},
	} {
		t.Run(test.kind, func(t *testing.T) {
			history := turnFixtureHistory("StartAccepted", "WorkflowStarted", "TimerScheduled", test.kind)
			got, err := projection.groupInputs(history)
			if test.ok {
				if err != nil || !reflect.DeepEqual(got, [][]int{{4}}) {
					t.Fatalf("application evidence yielded %v, error %v", got, err)
				}
			} else if err == nil || got != nil {
				t.Fatalf("in-range non-application yielded %v, error %v", got, err)
			}
		})
	}
}

func TestWorkflowTurnPrefersExplicitSignalApplication(t *testing.T) {
	for _, scenario := range []struct {
		name         string
		withApplied  bool
		withReceipt  bool
		reference    int
		wantSequence int
	}{
		{name: "uncontracted condition", withReceipt: true, reference: 6, wantSequence: 6},
		{name: "declared signal", withApplied: true, withReceipt: true, reference: 6, wantSequence: 6},
		{name: "condition cannot replace explicit application", withApplied: true, withReceipt: true, reference: 7},
		{name: "received signal cannot serve as application", withReceipt: true, reference: 4},
		{name: "satisfaction without signal receipt", reference: 6},
		{name: "missing condition application", withReceipt: true},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			history := turnFixtureHistory("StartAccepted", "WorkflowStarted", "ConditionWaitOpened",
				"SignalReceived", "MessageCursorAdvanced")
			history[3].Payload = json.RawMessage(`{"signal_id":"signal-1"}`)
			if !scenario.withReceipt {
				history[3].Payload = json.RawMessage(`{"signal_id":"other-signal"}`)
			}
			if scenario.withApplied {
				history = append(history, historyEvent{Sequence: 6, Kind: "SignalApplied",
					Payload: json.RawMessage(`{"signal_id":"signal-1"}`)})
			}
			history = append(history, historyEvent{Sequence: len(history) + 1, Kind: "ConditionWaitSatisfied",
				Payload: json.RawMessage(`{"workflow_signal_id":"signal-1"}`)})
			ending := len(history)
			opening := 3
			projection := workflowTurnProjection{Turns: []workflowTaskTurn{
				{Sequence: 1, HistoryStart: 2, HistoryEnd: &opening},
				{Sequence: 2, HistoryStart: 4, HistoryEnd: &ending},
			}}
			if scenario.reference != 0 {
				projection.Inputs = []workflowTaskTurnInput{{HistorySequence: scenario.reference, TurnSequence: 2}}
			}
			grouped, err := projection.groupInputs(history)
			if scenario.wantSequence == 0 {
				if err == nil || grouped != nil {
					t.Fatalf("invalid application yielded %v, error %v", grouped, err)
				}
			} else if err != nil || !reflect.DeepEqual(grouped, [][]int{nil, {scenario.wantSequence}}) {
				t.Fatalf("application evidence yielded %v, error %v", grouped, err)
			}
		})
	}
}

func TestWorkflowTurnBindsEarlierTimerOutcome(t *testing.T) {
	const timer = `{"timer_id":"timer-1","sequence":1}`
	const ordered = `{"timer_id":"timer-1","sequence":1,"timer_kind":"condition_timeout","condition_wait_id":"wait-1","condition_wait_input_order":"durable_receipt_order"}`
	const timeout = `{"timer_id":"timer-1","sequence":1,"condition_wait_id":"wait-1","condition_wait_input_order":"durable_receipt_order","timer_fired_sequence":4}`
	for _, tc := range []struct {
		name     string
		schedule string
		fire     string
		outcome  string
		start    int
		ref      int
		valid    bool
	}{
		{name: "earlier outcome", schedule: timer, fire: timer, start: 5, ref: 4, valid: true},
		{name: "unapplied outcome", schedule: timer, fire: timer, start: 5, valid: true},
		{name: "outcome after claim cut", schedule: timer, fire: timer, start: 3, ref: 4},
		{name: "unmatched firing", schedule: timer, fire: `{"timer_id":"another","sequence":1}`, start: 5, ref: 4},
		{name: "ordered decision", schedule: ordered, fire: ordered, outcome: timeout, start: 4, ref: 5, valid: true},
		{name: "ordered firing is only a boundary", schedule: ordered, fire: ordered, outcome: timeout, start: 4, ref: 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			history := turnFixtureHistory("StartAccepted", "WorkflowStarted", "TimerScheduled", "TimerFired", "WorkflowCompleted")
			history[2].Payload, history[3].Payload = json.RawMessage(tc.schedule), json.RawMessage(tc.fire)
			if tc.outcome != "" {
				history[4].Kind, history[4].Payload = "ConditionWaitTimedOut", json.RawMessage(tc.outcome)
			}
			end := 3
			projection := workflowTurnProjection{Turns: []workflowTaskTurn{
				{Sequence: 1, HistoryStart: 2, HistoryEnd: &end},
				{Sequence: 2, HistoryStart: tc.start},
			}}
			want := [][]int{nil, nil}
			if tc.ref != 0 {
				projection.Inputs = []workflowTaskTurnInput{{HistorySequence: tc.ref, TurnSequence: 2}}
				want[1] = []int{tc.ref}
			}
			got, err := projection.groupInputs(history)
			if tc.valid && (err != nil || !reflect.DeepEqual(got, want)) || !tc.valid && (err == nil || got != nil) {
				t.Fatalf("timer evidence yielded %v, error %v", got, err)
			}
		})
	}
}

func TestWorkflowTurnUsesAnExecutedUpdateFailure(t *testing.T) {
	for _, tc := range []struct {
		completion string
		valid      bool
	}{
		{completion: `{"update_id":"update-1","sequence":1,"failure_id":"failure-1"}`, valid: true},
		{completion: `{"update_id":"update-1","sequence":1,"failure_id":"failure-1","terminal_reason":"completed"}`},
		{completion: `{"update_id":"update-2","sequence":1,"failure_id":"failure-1"}`},
	} {
		history := turnFixtureHistory("StartAccepted", "WorkflowStarted", "UpdateAccepted", "UpdateCompleted")
		history[2].Payload = json.RawMessage(`{"update_id":"update-1"}`)
		history[3].Payload = json.RawMessage(tc.completion)
		projection := workflowTurnProjection{
			Turns:  []workflowTaskTurn{{Sequence: 1, HistoryStart: 3}},
			Inputs: []workflowTaskTurnInput{{HistorySequence: 4, TurnSequence: 1}},
		}
		got, err := projection.groupInputs(history)
		if tc.valid && (err != nil || !reflect.DeepEqual(got, [][]int{{4}})) || !tc.valid && (err == nil || got != nil) {
			t.Fatalf("update outcome %s yielded %v, error %v", tc.completion, got, err)
		}
	}
}

func TestWorkflowTurnBindsEarlierActivityOutcome(t *testing.T) {
	const activity = `{"activity_execution_id":"activity-1","sequence":1}`
	for _, tc := range []struct {
		name    string
		kind    string
		payload string
		start   int
		valid   bool
	}{
		{name: "completion", kind: "ActivityCompleted", payload: activity, start: 4, valid: true},
		{name: "failure", kind: "ActivityFailed", payload: activity, start: 4, valid: true},
		{name: "timeout", kind: "ActivityTimedOut", payload: activity, start: 4, valid: true},
		{name: "after the claim cut", kind: "ActivityCompleted", payload: activity, start: 3},
		{name: "different activity", kind: "ActivityCompleted", payload: `{"activity_execution_id":"other","sequence":1}`, start: 4},
		{name: "different command", kind: "ActivityCompleted", payload: `{"activity_execution_id":"activity-1","sequence":2}`, start: 4},
		{name: "retry lacks a terminal outcome", kind: "ActivityRetryScheduled", payload: activity, start: 4},
		{name: "parallel group", kind: "ActivityCompleted", payload: `{"activity_execution_id":"activity-1","sequence":1,"parallel_group_id":"group"}`, start: 4},
		{name: "local activity", kind: "ActivityCompleted", payload: `{"activity_execution_id":"activity-1","sequence":1,"activity":{"local_activity":true}}`, start: 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			history := turnFixtureHistory("StartAccepted", "WorkflowStarted", "ActivityScheduled", tc.kind)
			history[2].Payload, history[3].Payload = json.RawMessage(activity), json.RawMessage(tc.payload)
			end := 3
			projection := workflowTurnProjection{
				Turns: []workflowTaskTurn{
					{Sequence: 1, HistoryStart: 2, HistoryEnd: &end},
					{Sequence: 2, HistoryStart: tc.start},
				},
				Inputs: []workflowTaskTurnInput{{HistorySequence: 4, TurnSequence: 2}},
			}
			grouped, err := projection.groupInputs(history)
			if tc.valid {
				if err != nil || !reflect.DeepEqual(grouped, [][]int{nil, {4}}) {
					t.Fatalf("activity application yielded %v, error %v", grouped, err)
				}
			} else if err == nil || grouped != nil {
				t.Fatalf("invalid activity application yielded %v, error %v", grouped, err)
			}
		})
	}
}
