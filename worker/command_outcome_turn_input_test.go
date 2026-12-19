package worker

import (
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"
)

// Native 3.67.0 exports recorded by a worker that negotiates
// command_outcome_turn_inputs (Server #1906). Each service call and
// external signal outcome is the recorded input of the turn it resumes. See
// testdata/README.md.
func outcomeInputExport(name string) string {
	if name == "external-signal" {
		return "testdata/native-3.67.0-external-signal-turn-inputs-export.json"
	}
	return "testdata/native-3.67.0-service-operation-" + name + "-turn-inputs-export.json"
}

// outcomeInputCases names the recorded exports: the service-operation cases
// and the external signal sender.
var outcomeInputCases = append(slices.Clone(svcCases), "external-signal")

func outcomeInputRegistry(t *testing.T, name string) *Registry {
	t.Helper()
	if name == "external-signal" {
		return externalSignalRegistry(t, nil)
	}
	return svcRegistry(t, nil)
}

func readOutcomeInputExport(t *testing.T, name string) []byte {
	t.Helper()
	export, err := os.ReadFile(outcomeInputExport(name))
	if err != nil {
		t.Fatal(err)
	}
	return export
}

// outcomeInputs returns each recorded input whose event is a command outcome.
func outcomeInputs(t *testing.T, body map[string]any) []map[string]any {
	t.Helper()
	kinds := make(map[string]string)
	for _, raw := range body["history_events"].([]any) {
		event := raw.(map[string]any)
		kinds[fmt.Sprint(event["sequence"])] = event["type"].(string)
	}
	var inputs []map[string]any
	for _, raw := range body["workflow_task_turn_inputs"].([]any) {
		input := raw.(map[string]any)
		if isCommandOutcomeEvent(kinds[fmt.Sprint(input["history_sequence"])]) {
			inputs = append(inputs, input)
		}
	}
	return inputs
}

// withoutOutcomeInputs drops the command outcome inputs and keeps the others.
func withoutOutcomeInputs(t *testing.T, export []byte) []byte {
	t.Helper()
	return editPortableBody(t, export, func(body map[string]any) {
		outcomes := outcomeInputs(t, body)
		var kept []any
		for _, raw := range body["workflow_task_turn_inputs"].([]any) {
			if !slices.ContainsFunc(outcomes, func(input map[string]any) bool { return reflect.DeepEqual(input, raw) }) {
				kept = append(kept, raw)
			}
		}
		if kept == nil {
			kept = []any{}
		}
		body["workflow_task_turn_inputs"] = kept
	})
}

// A recorded outcome input replays, and the same history without it replays
// through the inferred turn. Replay refuses an input on a turn other than
// the one it infers, so passing both shows they agree.
func TestNativeCommandOutcomeTurnInputExportsReplay(t *testing.T) {
	for _, name := range outcomeInputCases {
		t.Run(name, func(t *testing.T) {
			registry := outcomeInputRegistry(t, name)
			export := readOutcomeInputExport(t, name)
			editPortableBody(t, export, func(body map[string]any) {
				if len(outcomeInputs(t, body)) == 0 {
					t.Fatal("export records no command outcome input")
				}
			})
			if err := ReplayExport(t.Context(), registry, export); err != nil {
				t.Fatalf("recorded outcome inputs: %v", err)
			}
			if err := ReplayExport(t.Context(), registry, withoutOutcomeInputs(t, export)); err != nil {
				t.Fatalf("inferred outcome turns: %v", err)
			}
		})
	}
}

// Native 3.64.0 recorded the same runs without the input. Their turns are
// the ones 3.67.0 recorded, so the 3.67.0 inputs placed on the 3.64.0
// histories replay too: the inference on old histories names the turns
// Native now records.
func TestCommandOutcomeTurnInputsMatchOlderHistories(t *testing.T) {
	for _, name := range svcCases {
		t.Run(name, func(t *testing.T) {
			var recorded map[string]any
			editPortableBody(t, readOutcomeInputExport(t, name), func(body map[string]any) { recorded = body })
			older := readSvcExport(t, name, true)
			changed := editPortableBody(t, older, func(body map[string]any) {
				if len(body["workflow_task_turn_inputs"].([]any)) != 0 {
					t.Fatal("the 3.64.0 export already records inputs")
				}
				if !reflect.DeepEqual(turnShape(body), turnShape(recorded)) {
					t.Fatalf("3.64.0 turns %v differ from 3.67.0 turns %v", turnShape(body), turnShape(recorded))
				}
				body["workflow_task_turn_inputs"] = recorded["workflow_task_turn_inputs"]
			})
			if err := ReplayExport(t.Context(), svcRegistry(t, nil), changed); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func turnInput(history, turn int) map[string]any {
	return map[string]any{"history_sequence": json.Number(fmt.Sprint(history)), "turn_sequence": json.Number(fmt.Sprint(turn))}
}

// turnShape is a body's turn table and event types.
func turnShape(body map[string]any) []string {
	var shape []string
	for _, raw := range body["workflow_task_turns"].([]any) {
		turn := raw.(map[string]any)
		shape = append(shape, fmt.Sprint(turn["turn_sequence"], turn["history_start_sequence"], turn["history_end_sequence"]))
	}
	for _, raw := range body["history_events"].([]any) {
		shape = append(shape, raw.(map[string]any)["type"].(string))
	}
	return shape
}

func TestCommandOutcomeTurnInputOnAnotherTurnIsRefused(t *testing.T) {
	for _, name := range outcomeInputCases {
		export := readOutcomeInputExport(t, name)
		var count int
		editPortableBody(t, export, func(body map[string]any) { count = len(outcomeInputs(t, body)) })
		for index := range count {
			for _, shift := range []int64{-1, 1} {
				t.Run(fmt.Sprintf("%s/input %d/turn %+v", name, index, shift), func(t *testing.T) {
					changed := editPortableBody(t, export, func(body map[string]any) {
						input := outcomeInputs(t, body)[index]
						turn, err := input["turn_sequence"].(json.Number).Int64()
						if err != nil {
							t.Fatal(err)
						}
						input["turn_sequence"] = json.Number(fmt.Sprint(turn + shift))
					})
					if err := ReplayExport(t.Context(), outcomeInputRegistry(t, name), changed); err == nil {
						t.Fatal("replayed an outcome input moved off its inferred turn")
					}
				})
			}
		}
	}
	t.Run("admission that does not resolve the call", func(t *testing.T) {
		// start waits for completion, so its ServiceCallStarted at 3 lies in
		// turn 2's window but resumes nothing.
		changed := editPortableBody(t, readOutcomeInputExport(t, "start"), func(body map[string]any) {
			body["workflow_task_turn_inputs"] = append([]any{turnInput(3, 2)},
				body["workflow_task_turn_inputs"].([]any)...)
		})
		if err := ReplayExport(t.Context(), svcRegistry(t, nil), changed); err == nil {
			t.Fatal("replayed an admission that does not resolve its call as a turn input")
		}
	})
	t.Run("outcome outside the applying turn's window", func(t *testing.T) {
		// failure's first outcome at 4 lies before turn 3's predecessor's
		// start, so Native never records it for turn 3.
		changed := editPortableBody(t, readOutcomeInputExport(t, "failure"), func(body map[string]any) {
			body["workflow_task_turn_inputs"] = []any{
				turnInput(4, 3), turnInput(6, 4),
			}
		})
		err := ReplayExport(t.Context(), svcRegistry(t, nil), changed)
		if err == nil || !strings.Contains(err.Error(), "does not name a recorded application") {
			t.Fatalf("replayed an outcome outside its turn window with %v", err)
		}
	})
}

func TestCommandOutcomeTurnInputWindow(t *testing.T) {
	first, second := 4, 8
	projection := workflowTurnProjection{Turns: []workflowTaskTurn{
		{Sequence: 1, HistoryStart: 2, HistoryEnd: &first},
		{Sequence: 2, HistoryStart: 6, HistoryEnd: &second},
		{Sequence: 3, HistoryStart: 8},
	}}
	event := func(kind string, sequence int) historyEvent {
		return historyEvent{Kind: kind, Sequence: sequence, Payload: json.RawMessage(`{"sequence":1}`)}
	}
	for _, test := range []struct {
		event historyEvent
		turn  int
		want  bool
	}{
		{event("ServiceCallCompleted", 8), 2, true},
		{event("ServiceCallStarted", 7), 2, true},
		{event("ServiceCallFailed", 8), 2, true},
		{event("ServiceCallCancelled", 6), 2, false},
		{event("ExternalSignalDelivered", 8), 2, true},
		{event("ExternalSignalFailed", 5), 1, true},
		{event("ExternalSignalFailed", 2), 1, false},
		{event("ServiceCallCompleted", 3), 0, false},
		{event("ServiceCallCompleted", 9), 2, false},
		{event("ExternalSignalRequested", 8), 2, false},
		{event("ChildRunCompleted", 8), 2, false},
		{historyEvent{Kind: "ServiceCallCompleted", Sequence: 8, Payload: json.RawMessage(`{}`)}, 2, false},
		{event("ServiceCallCompleted", 8), 3, false},
	} {
		if got := projection.acceptsCommandOutcomeInput(test.event, test.turn); got != test.want {
			t.Errorf("%s at %d on turn index %d = %v, want %v", test.event.Kind, test.event.Sequence, test.turn, got, test.want)
		}
	}
}

// Every workflow task a recorded outcome input resumed, replayed live from
// the history it claimed with the input pending, authors the same command
// as the claim without any outcome input, which infers the turn.
func TestCommandOutcomeTurnInputClaimsMatchInference(t *testing.T) {
	for _, name := range outcomeInputCases {
		if name == "cancellation" {
			// The delivery claim replays a cooperative cancellation; the
			// export replay above covers its input.
			continue
		}
		t.Run(name, func(t *testing.T) {
			path := outcomeInputExport(name)
			fixture := loadClaimFixture(t, path, outcomeInputRegistry(t, name))
			fixture.options.serviceOperations = true
			fixture.options.externalSignals = true
			bundle, _, err := decodeReplayExport(readOutcomeInputExport(t, name), nil)
			if err != nil {
				t.Fatal(err)
			}
			var projection workflowTurnProjection
			if json.Unmarshal(bundle.Turns, &projection.Turns) != nil || json.Unmarshal(bundle.Inputs, &projection.Inputs) != nil {
				t.Fatal("export has no turn projection")
			}
			claims := 0
			for index, turn := range projection.Turns {
				var pending *workflowTaskTurnInput
				var committed, inferred []workflowTaskTurnInput
				for _, input := range projection.Inputs {
					outcome := isCommandOutcomeEvent(fixture.history[input.HistorySequence-1].Kind)
					switch {
					case input.TurnSequence < turn.Sequence:
						committed = append(committed, input)
						if !outcome {
							inferred = append(inferred, input)
						}
					case input.TurnSequence == turn.Sequence:
						pending = &input
					}
				}
				if pending == nil || !isCommandOutcomeEvent(fixture.history[pending.HistorySequence-1].Kind) {
					continue
				}
				claims++
				current := workflowTaskTurn{Sequence: turn.Sequence, HistoryStart: turn.HistoryStart}
				turns := append(slices.Clone(projection.Turns[:index]), current)
				replay := func(inputs []workflowTaskTurnInput, pending *workflowTaskTurnInput) replayResult {
					claim := fixture
					claim.options.turnPlan = &replayTurnPlan{
						projection: workflowTurnProjection{Turns: turns, Inputs: append([]workflowTaskTurnInput{}, inputs...)},
						current:    &current, pending: pending,
					}
					return claim.replay(t, turn.HistoryStart, nil)
				}
				recorded := replay(committed, pending)
				inference := replay(inferred, nil)
				if recorded.err != nil || recorded.command == nil {
					t.Fatalf("turn %d with pending input %+v: command %+v, err %v", turn.Sequence, *pending, recorded.command, recorded.err)
				}
				if inference.err != nil || !reflect.DeepEqual(recorded.command, inference.command) {
					t.Fatalf("turn %d: recorded input authored %+v, inference authored %+v (err %v)",
						turn.Sequence, recorded.command, inference.command, inference.err)
				}
			}
			if claims == 0 {
				t.Fatal("export has no claim resumed by a command outcome")
			}
		})
	}
}
