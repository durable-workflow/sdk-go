package worker

import (
	"encoding/json"
	"errors"
	"net/http"
	"testing"
	"time"

	"go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/workflow"
)

func TestLiveTurnUsesOnlyRecordedEffectiveFlags(t *testing.T) {
	end := 3
	current := workflowTaskTurn{Sequence: 2, HistoryStart: end}
	projection := workflowTurnProjection{Turns: []workflowTaskTurn{{Sequence: 1, HistoryStart: 2, HistoryEnd: &end}, current}}
	history := []historyEvent{{Sequence: 1, Kind: "StartAccepted"}, {Sequence: 2, Kind: "WorkflowStarted"}, {
		Sequence: 3, Kind: "SdkBehaviorFlagsActivated", Payload: json.RawMessage(`{
			"schema_version":1,"turn_sequence":1,"effective_history_sequence":3,"added_sdk_behavior_flags":["go.fixture.future"]
		}`),
	}}
	flags, err := projection.liveBehaviorFlags(history, &current, []string{"go.fixture.future"})
	if err != nil {
		t.Fatal(err)
	}
	var unsupported *unsupportedBehaviorFlag
	if err := flags.validate(); !errors.As(err, &unsupported) || unsupported.turn != 2 {
		t.Fatalf("expected the effective flag to require a compatible worker, got %v", err)
	}
	input, err := avro.Marshal(durableworkflow.Unit{})
	if err != nil {
		t.Fatal(err)
	}
	calls := 0
	handler := bindHandler(RegistrationSite{}, func(workflow.Context, durableworkflow.Unit) (string, error) {
		calls++
		return "completed", nil
	})
	result, abandoned := runWorkflowReplay(t.Context(), history, time.Time{}, input, handler, replayOptions{behaviorFlags: flags})
	if abandoned || !errors.As(result.err, &unsupported) || calls != 0 {
		t.Fatalf("the recorded activation did not stop unknown-flag replay before the callback: %v, calls=%d", result.err, calls)
	}
	knownHistory := append([]historyEvent(nil), history...)
	knownHistory[2].Payload = json.RawMessage(`{
		"schema_version":1,"turn_sequence":1,"effective_history_sequence":3,"added_sdk_behavior_flags":["go.timer-ceil-v1"]
	}`)
	flags, err = projection.liveBehaviorFlags(knownHistory, &current, []string{timerCeilBehaviorFlag})
	if err != nil {
		t.Fatal(err)
	}
	result, abandoned = runWorkflowReplay(t.Context(), knownHistory, time.Time{}, input, handler, replayOptions{behaviorFlags: flags})
	if abandoned || result.err != nil || result.command == nil || calls != 1 {
		t.Fatalf("a verified activation occupied a command position: %v, calls=%d", result.err, calls)
	}
	if _, err := projection.liveBehaviorFlags(history, &current, nil); err == nil {
		t.Fatal("a claim omitted the inherited flag")
	}
	if _, err := projection.liveBehaviorFlags(history, nil, nil); err == nil {
		t.Fatal("an activation without logical turns was accepted as legacy history")
	}
	history[2].Payload = json.RawMessage(`{
		"schema_version":1,"turn_sequence":1,"effective_history_sequence":2,"added_sdk_behavior_flags":["go.fixture.future"]
	}`)
	if _, err := projection.liveBehaviorFlags(history, &current, []string{"go.fixture.future"}); err == nil {
		t.Fatal("activation was accepted at a different event position")
	}
}

func TestBehaviorFlagUsesTheLogicalTurnEvenWithTheSameCommandCursor(t *testing.T) {
	start := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	history := []historyEvent{{Sequence: 1, Kind: "StartAccepted"}, {Sequence: 2, Kind: "WorkflowStarted"}}
	frame, err := avro.Marshal(durableworkflow.Unit{})
	if err != nil {
		t.Fatal(err)
	}
	const flag = "go.fixture.replay-order"
	calls := 0
	handler := bindHandler(RegistrationSite{}, func(workflow.Context, durableworkflow.Unit) (string, error) {
		calls++
		return "completed", nil
	})
	replay := func(turn workflowTaskTurn, id string) replayResult {
		t.Helper()
		activations := []behaviorFlagActivation{{id: id, emittingTurn: 7, effectiveHistoryFrom: 36}}
		result, abandoned := runWorkflowReplay(t.Context(), history, start, frame, handler, replayOptions{
			offline: true, behaviorFlags: &replayBehaviorFlags{turn: turn, activations: activations},
		})
		if abandoned {
			t.Fatal("fixture abandoned its coroutine")
		}
		return result
	}
	end := 36
	emitter := workflowTaskTurn{Sequence: 7, HistoryStart: 31, HistoryEnd: &end}
	for range 2 {
		if result := replay(emitter, flag); result.err != nil || result.command == nil {
			t.Fatalf("emitting turn and its retry must use inherited behavior: %v", result.err)
		}
	}
	successor := workflowTaskTurn{Sequence: 8, HistoryStart: 36}
	result := replay(successor, flag)
	var refusal *unsupportedBehaviorFlag
	if !errors.As(result.err, &refusal) || refusal.id != flag || refusal.turn != 8 || calls != 2 || result.command != nil {
		t.Fatalf("unsupported flag did not stop the successor before workflow code: %v, calls=%d", result.err, calls)
	}
	if result := replay(successor, timerCeilBehaviorFlag); result.err != nil || result.command == nil || calls != 3 {
		t.Fatalf("compatible worker could not replay the successor: %v, calls=%d", result.err, calls)
	}
	bad := successor
	bad.HistoryStart = 35
	if result := replay(bad, flag); result.err == nil || errors.As(result.err, &refusal) || calls != 3 {
		t.Fatalf("inconsistent turn position must be a history error: %v, calls=%d", result.err, calls)
	}
	bad = emitter
	earlyEnd := 35
	bad.HistoryEnd = &earlyEnd
	if result := replay(bad, flag); result.err == nil || errors.As(result.err, &refusal) || calls != 3 {
		t.Fatalf("activation beyond the emitter's end must be a history error: %v, calls=%d", result.err, calls)
	}
	if result := replay(workflowTaskTurn{Sequence: 1}, flag); result.err != nil || result.command == nil || calls != 4 {
		t.Fatalf("an earlier turn can start at an empty history cut: %v, calls=%d", result.err, calls)
	}
}

func TestTimerCeilingRequiresTheRecordedSuccessorTurn(t *testing.T) {
	start := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	wake := start.Add(time.Second)
	history := []historyEvent{
		{Sequence: 1, Kind: "StartAccepted"}, {Sequence: 2, Kind: "WorkflowStarted"},
		timerEvent(3, "TimerScheduled", 1, "timer-1", 1, start),
		{Sequence: 4, Kind: sdkBehaviorFlagActivation, Recorded: start, Payload: json.RawMessage(`{
			"schema_version":1,"turn_sequence":1,"effective_history_sequence":4,"added_sdk_behavior_flags":["go.timer-ceil-v1"]
		}`)},
		timerEvent(5, "TimerFired", 1, "timer-1", 1, wake),
	}
	frame, err := avro.Marshal(durableworkflow.Unit{})
	if err != nil {
		t.Fatal(err)
	}
	end := 4
	emitter := workflowTaskTurn{Sequence: 1, HistoryStart: 2, HistoryEnd: &end}
	successor := workflowTaskTurn{Sequence: 2, HistoryStart: 5}
	projection := workflowTurnProjection{Turns: []workflowTaskTurn{emitter, successor}}
	flags, err := projection.liveBehaviorFlags(history, &successor, []string{timerCeilBehaviorFlag})
	if err != nil {
		t.Fatal(err)
	}
	plan := &replayTurnPlan{projection: projection, current: &successor,
		pending: &workflowTaskTurnInput{HistorySequence: 5, TurnSequence: 2}}
	handler := bindHandler(RegistrationSite{}, func(ctx workflow.Context, _ durableworkflow.Unit) (durableworkflow.Unit, error) {
		if err := workflow.Sleep(ctx, time.Second); err != nil {
			return durableworkflow.Unit{}, err
		}
		return durableworkflow.Unit{}, workflow.Sleep(ctx, 1500*time.Millisecond)
	})
	result, abandoned := runWorkflowReplay(t.Context(), history, start, frame, handler, replayOptions{turnPlan: plan, behaviorFlags: flags})
	if abandoned || result.err != nil || result.command == nil || result.command.Type != "start_timer" || result.command.DelaySeconds != 2 {
		t.Fatalf("the successor should round its timer delay up: %#v, abandoned=%t", result, abandoned)
	}

	first := bindHandler(RegistrationSite{}, func(ctx workflow.Context, _ durableworkflow.Unit) (durableworkflow.Unit, error) {
		return durableworkflow.Unit{}, workflow.Sleep(ctx, 1500*time.Millisecond)
	})
	result, abandoned = runWorkflowReplay(t.Context(), history, start, frame, first, replayOptions{turnPlan: plan, behaviorFlags: flags})
	if abandoned || result.command != nil || result.err == nil || result.err.Error() != "workflow timer requires a positive whole-second duration" {
		t.Fatalf("the activation must preserve the emitting turn's timer validation: %#v, abandoned=%t", result, abandoned)
	}
}

func TestUnsupportedBehaviorFlagDoesNotMaskInvalidHistory(t *testing.T) {
	flags := &replayBehaviorFlags{
		turn:        workflowTaskTurn{Sequence: 2, HistoryStart: 3},
		activations: []behaviorFlagActivation{{id: "go.fixture.unknown", emittingTurn: 1, effectiveHistoryFrom: 3}},
	}
	var refusal *unsupportedBehaviorFlag
	if err := flags.validate(); !errors.As(err, &refusal) {
		t.Fatalf("control must have an effective unknown flag: %v", err)
	}
	for _, test := range []struct {
		name, expected string
		event          historyEvent
	}{
		{name: "command sequence", expected: "commands are outside sequential replay order",
			event: historyEvent{Sequence: 3, Kind: "TimerScheduled", Payload: []byte(`{"sequence":2,"timer_id":"timer","delay_seconds":1}`)}},
		{name: "update projection", expected: "workflow update history is missing its run or command identity",
			event: historyEvent{Sequence: 3, Kind: "UpdateApplied", Payload: []byte(`{}`)}},
	} {
		t.Run(test.name, func(t *testing.T) {
			history := []historyEvent{{Sequence: 1, Kind: "StartAccepted"}, {Sequence: 2, Kind: "WorkflowStarted"}, test.event}
			calls := 0
			handler := bindHandler(RegistrationSite{}, func(workflow.Context, durableworkflow.Unit) (durableworkflow.Unit, error) {
				calls++
				return durableworkflow.Unit{}, nil
			})
			result, abandoned := runWorkflowReplay(t.Context(), history, time.Time{}, nil, handler, replayOptions{behaviorFlags: flags})
			if abandoned || calls != 0 || result.command != nil || result.err == nil || result.err.Error() != test.expected || errors.As(result.err, &refusal) {
				t.Fatalf("invalid history must stop before capability refusal or workflow code: %v, calls=%d", result.err, calls)
			}
		})
	}
}

func TestReplayExportRefusesAnUnknownFlagFromAnEarlierTurn(t *testing.T) {
	bundle := trackedTimerBundle(t)
	events := bundle["history_events"].([]any)
	activation := map[string]any{
		"type": sdkBehaviorFlagActivation, "recorded_at": events[2].(map[string]any)["recorded_at"],
		"payload": map[string]any{"schema_version": 1, "turn_sequence": 1,
			"effective_history_sequence": 4, "added_sdk_behavior_flags": []string{"go.fixture.future"}},
	}
	updated := append([]any{}, events[:3]...)
	updated = append(updated, activation)
	updated = append(updated, events[3:]...)
	for index, event := range updated {
		event.(map[string]any)["sequence"] = index + 1
	}
	bundle["history_events"] = updated
	bundle["workflow"].(map[string]any)["last_history_sequence"] = len(updated)
	firstEnd, lastEnd := 4, len(updated)
	bundle["workflow_task_turns"] = []workflowTaskTurn{
		{Sequence: 1, HistoryStart: 2, HistoryEnd: &firstEnd},
		{Sequence: 2, HistoryStart: 4, HistoryEnd: &firstEnd},
		{Sequence: 3, HistoryStart: 5, HistoryEnd: &lastEnd},
	}
	bundle["workflow_task_turn_inputs"] = []workflowTaskTurnInput{{HistorySequence: 5, TurnSequence: 3}}
	raw, err := json.Marshal(bundle)
	if err != nil {
		t.Fatal(err)
	}
	var registry Registry
	ref := durableworkflow.Workflow[durableworkflow.Unit, string]("fixture.timer")
	if err := RegisterWorkflow(&registry, ref, func(workflow.Context, durableworkflow.Unit) (string, error) {
		t.Error("workflow ran with an unknown effective flag")
		return "", nil
	}); err != nil {
		t.Fatal(err)
	}
	var refusal *unsupportedBehaviorFlag
	if err := ReplayExport(t.Context(), &registry, raw); !errors.As(err, &refusal) || refusal.id != "go.fixture.future" || refusal.turn != 3 {
		t.Fatalf("cold replay did not report the unknown effective flag: %v", err)
	}
}

func TestRunOneWorkflowReleasesUnsupportedEffectiveFlag(t *testing.T) {
	const flag = "go.fixture.future"
	claim := newWorkflowClaimFixture(t)
	claim.Events = append(claim.Events, historyEvent{
		Sequence: 3, Kind: sdkBehaviorFlagActivation, Recorded: claim.Clock.Start,
		Payload: json.RawMessage(`{"schema_version":1,"turn_sequence":1,"effective_history_sequence":3,"added_sdk_behavior_flags":["go.fixture.future"]}`),
	})
	claim.LastSequence = 3
	end := 3
	claim.Turn = &workflowTaskTurn{Sequence: 3, HistoryStart: end}
	claim.Turns = []workflowTaskTurn{{Sequence: 1, HistoryStart: 2, HistoryEnd: &end}, {Sequence: 2, HistoryStart: end, HistoryEnd: &end}, *claim.Turn}
	claim.Inputs = []workflowTaskTurnInput{}
	claim.EffectiveFlags = []string{flag}
	for _, wrongAttempt := range []bool{false, true} {
		name := "confirmed"
		if wrongAttempt {
			name = "wrong attempt"
		}
		t.Run(name, func(t *testing.T) {
			reported := make(chan struct{}, 1)
			worker := newWorkflowTaskHTTPWorker(t, func(workflow.Context, durableworkflow.Unit) (durableworkflow.Unit, error) {
				t.Error("workflow ran with an unsupported effective flag")
				return durableworkflow.Unit{}, nil
			}, func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case workflowTaskPath + "/poll":
					writeWorkflowClaimFixture(w, claim)
				case workflowTaskPath + "/task-1/fail":
					select {
					case reported <- struct{}{}:
					default:
						t.Error("worker sent a duplicate incompatibility report")
					}
					var report struct {
						workflowFence
						RegistrationToken string          `json:"registration_token"`
						Failure           json.RawMessage `json:"failure"`
						Incompatibility   struct {
							FlagID       string `json:"flag_id"`
							TurnSequence int    `json:"turn_sequence"`
						} `json:"sdk_behavior_flag_incompatibility"`
					}
					if err := json.NewDecoder(r.Body).Decode(&report); err != nil || report.workflowFence != claim.workflowFence ||
						report.RegistrationToken != fixtureFence || len(report.Failure) != 0 ||
						report.Incompatibility.FlagID != flag || report.Incompatibility.TurnSequence != claim.Turn.Sequence ||
						r.Header.Get(protocolHeader) != workflowTurnsProtocol {
						t.Error("report did not bind the effective flag to the claiming registration and task turn")
					}
					attempt := claim.Attempt
					if wrongAttempt {
						attempt++
					}
					_ = json.NewEncoder(w).Encode(map[string]any{
						"task_id": claim.TaskID, "run_id": claim.RunID, "workflow_task_attempt": attempt,
						"outcome": "released", "recorded": true, "reason": "unsupported_sdk_behavior_flag",
					})
				default:
					t.Errorf("unexpected route %s", r.URL.Path)
					w.WriteHeader(http.StatusNotFound)
				}
			}, workflowTurnsProtocol)
			worker.flagReader = true
			worker.token = fixtureFence
			worked, err := worker.RunOneWorkflow(t.Context())
			if !worked || len(reported) != 1 {
				t.Fatal("worker did not send the incompatibility report")
			}
			if wrongAttempt {
				expectTransportCode(t, err, "invalid_workflow_release_receipt", 0)
			} else if err != nil {
				t.Fatal(err)
			}
		})
	}
}
