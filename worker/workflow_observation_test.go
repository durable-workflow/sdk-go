package worker

import (
	"encoding/json"
	"errors"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/workflow"
)

// #339: a query or update validation can read a committed snapshot that ends
// at a wake no workflow task has consumed yet. The workflow code after that
// wake authors a side effect the history has not recorded. The observation
// must stop there, as it does at a new timer, without running the callback.
// Replay of an exported history keeps side_effect_result_missing.
func TestObservationStopsAtASideEffectPastTheProcessedHistory(t *testing.T) {
	type phaseKey struct{}
	type view struct {
		Time  string
		Phase string
	}
	type input struct{ Phase string }
	start := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	wake := start.Add(time.Second)
	flow := durableworkflow.Workflow[durableworkflow.Unit, durableworkflow.Unit]("fixture.frontier")
	query := durableworkflow.Query[durableworkflow.Unit, view]("observe")
	update := durableworkflow.Update[input, durableworkflow.Unit]("expect")
	var computations atomic.Int32
	var registry Registry
	if err := RegisterWorkflow(&registry, flow, func(ctx workflow.Context, _ durableworkflow.Unit) (durableworkflow.Unit, error) {
		ctx = workflow.WithValue(ctx, phaseKey{}, "sleeping")
		if err := workflow.Sleep(ctx, time.Second); err != nil {
			return durableworkflow.Unit{}, err
		}
		ctx = workflow.WithValue(ctx, phaseKey{}, "woke")
		phase, err := workflow.SideEffect(ctx, func() (string, error) {
			computations.Add(1)
			return "computed", nil
		})
		if err != nil {
			return durableworkflow.Unit{}, err
		}
		ctx = workflow.WithValue(ctx, phaseKey{}, phase)
		return durableworkflow.Unit{}, workflow.Sleep(ctx, time.Second)
	}); err != nil {
		t.Fatal(err)
	}
	if err := RegisterQuery(&registry, flow, query, func(ctx workflow.ReadOnlyContext, _ durableworkflow.Unit) (view, error) {
		phase, _ := ctx.Value(phaseKey{}).(string)
		return view{Time: ctx.Now().Format(time.RFC3339Nano), Phase: phase}, nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := RegisterUpdate(&registry, flow, update, func(workflow.Context, input) (durableworkflow.Unit, error) {
		return durableworkflow.Unit{}, nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := RegisterUpdateValidator(&registry, flow, update, func(ctx workflow.ReadOnlyContext, in input) error {
		if phase, _ := ctx.Value(phaseKey{}).(string); phase != in.Phase {
			return errors.New("phase is " + phase)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	decl, err := registry.declaration()
	if err != nil {
		t.Fatal(err)
	}

	arguments := encodeHistoryValue(t, []any{durableworkflow.Unit{}})
	frontier := []historyEvent{
		{Sequence: 1, Kind: "StartAccepted"}, {Sequence: 2, Kind: "WorkflowStarted"},
		timerEvent(3, "TimerScheduled", 1, "timer-1", 1, start),
		timerEvent(4, "TimerFired", 1, "timer-1", 1, wake),
	}
	processed := append(slices.Clone(frontier),
		historyEvent{Sequence: 5, Kind: "SideEffectRecorded", Recorded: wake,
			Payload: json.RawMessage(`{"sequence":2,"result":{"codec":"avro","blob":"` + encodeHistoryValue(t, "recorded") + `"}}`)},
		timerEvent(6, "TimerScheduled", 3, "timer-3", 1, wake),
	)
	observation := func(history []historyEvent, turns bool) workflowObservation {
		task := workflowObservation{
			Run: "run-1", Workflow: flow.Name(), Codec: "avro",
			WorkflowArguments: json.RawMessage(`"` + arguments + `"`),
			History:           history, LastSequence: history[len(history)-1].Sequence,
			Clock: replayClock{
				Schema: "durable-workflow.worker-replay-clock/v1", Source: "run_started_at", RunID: "run-1", Start: start,
			},
		}
		if turns {
			// Turn enrollment: Native projects turns the history does not need (#334).
			end := 3
			task.Turns = []workflowTaskTurn{{Sequence: 1, HistoryStart: 2, HistoryEnd: &end}, {Sequence: 2, HistoryStart: 4}}
			task.Inputs = []workflowTaskTurnInput{}
		}
		return task
	}

	for _, enrollment := range []struct {
		name   string
		worker *Registration
	}{
		{name: "enrollment off", worker: &Registration{
			queries: decl.QueryHandlers, workflows: decl.WorkflowHandlers,
			updates: decl.UpdateHandlers, validators: decl.UpdateValidators,
		}},
		{name: "enrollment on", worker: &Registration{
			queries: decl.QueryHandlers, workflows: decl.WorkflowHandlers,
			updates: decl.UpdateHandlers, validators: decl.UpdateValidators,
			turnHistory: true, flagReader: true, childTurnInputs: true,
		}},
	} {
		turns := enrollment.name == "enrollment on"
		for _, cut := range []struct {
			name    string
			history []historyEvent
			want    view
		}{
			{name: "unprocessed wake", history: frontier, want: view{Time: wake.Format(time.RFC3339Nano), Phase: "woke"}},
			{name: "processed wake", history: processed, want: view{Time: wake.Format(time.RFC3339Nano), Phase: "recorded"}},
		} {
			t.Run(enrollment.name+"/"+cut.name+"/query", func(t *testing.T) {
				queryArguments, err := json.Marshal(avroEnvelope{Codec: "avro", Blob: arguments})
				if err != nil {
					t.Fatal(err)
				}
				claim := queryClaim{Name: query.Name(), QueryArguments: queryArguments, workflowObservation: observation(cut.history, turns)}
				frame, fault, abandoned := enrollment.worker.executeQuery(t.Context(), &claim)
				if fault != nil || abandoned {
					t.Fatalf("query failed at the snapshot's end: %+v, abandoned=%t", fault, abandoned)
				}
				var got view
				if err := avro.Unmarshal(frame, &got); err != nil {
					t.Fatal(err)
				}
				if got != cut.want {
					t.Fatalf("query observed %+v, want %+v", got, cut.want)
				}
			})
			t.Run(enrollment.name+"/"+cut.name+"/validator", func(t *testing.T) {
				for _, expected := range []string{cut.want.Phase, "elsewhere"} {
					claim := updateValidationClaim{
						workflowObservation: observation(cut.history, turns),
						ID:                  "validation-1", UpdateID: "validation-1", Kind: "update_validation", Name: update.Name(),
						Arguments: json.RawMessage(`"` + encodeHistoryValue(t, []any{input{Phase: expected}}) + `"`),
					}
					failure, fault, abandoned := enrollment.worker.executeUpdateValidation(t.Context(), &claim)
					if fault != nil || abandoned {
						t.Fatalf("validation failed at the snapshot's end: %v, abandoned=%t", fault, abandoned)
					}
					if expected == cut.want.Phase && failure != nil {
						t.Fatalf("validator rejected the observed phase %q: %s", expected, failure.Message)
					}
					if expected != cut.want.Phase && (failure == nil || failure.Message != "phase is "+cut.want.Phase) {
						t.Fatalf("validator verdict for %q = %+v, want phase is %s", expected, failure, cut.want.Phase)
					}
				}
			})
		}
	}
	if computations.Load() != 0 {
		t.Fatalf("an observation ran a side-effect callback %d times", computations.Load())
	}

	// An exported history that ends before its side effect is still a mismatch.
	entry, err := avro.Marshal(durableworkflow.Unit{})
	if err != nil {
		t.Fatal(err)
	}
	exported, abandoned := runWorkflowReplay(t.Context(), frontier, start, entry, decl.WorkflowHandlers[flow.Name()], replayOptions{offline: true})
	var mismatch *ShapeMismatch
	if abandoned || !errors.As(exported.err, &mismatch) || mismatch.Reason != "side_effect_result_missing" || computations.Load() != 0 {
		t.Fatalf("export replay past its side effect = %+v, abandoned=%t, computations=%d", exported, abandoned, computations.Load())
	}
}

// #341: a terminate or an immediate cancel closes the run in one server
// transaction: its request, the stops of the run's open work, then the
// terminal event. A query or update validation that reads that snapshot sees
// the state before the close, as Python and Rust do. It is not an
// unsupported-history failure.
func TestObservationOfARunClosedByTheServerReadsTheStateBeforeTheClose(t *testing.T) {
	type phaseKey struct{}
	type input struct{ Phase string }
	start := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	closed := start.Add(time.Second)
	flow := durableworkflow.Workflow[durableworkflow.Unit, durableworkflow.Unit]("fixture.closed")
	query := durableworkflow.Query[durableworkflow.Unit, string]("phase")
	update := durableworkflow.Update[input, durableworkflow.Unit]("expect")
	var registry Registry
	if err := RegisterWorkflow(&registry, flow, func(ctx workflow.Context, _ durableworkflow.Unit) (durableworkflow.Unit, error) {
		ctx = workflow.WithValue(ctx, phaseKey{}, "sleeping")
		if err := workflow.Sleep(ctx, time.Hour); err != nil {
			return durableworkflow.Unit{}, err
		}
		ctx = workflow.WithValue(ctx, phaseKey{}, "woke")
		return durableworkflow.Unit{}, workflow.Sleep(ctx, time.Hour)
	}); err != nil {
		t.Fatal(err)
	}
	if err := RegisterQuery(&registry, flow, query, func(ctx workflow.ReadOnlyContext, _ durableworkflow.Unit) (string, error) {
		phase, _ := ctx.Value(phaseKey{}).(string)
		return phase, nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := RegisterUpdate(&registry, flow, update, func(workflow.Context, input) (durableworkflow.Unit, error) {
		return durableworkflow.Unit{}, nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := RegisterUpdateValidator(&registry, flow, update, func(ctx workflow.ReadOnlyContext, in input) error {
		if phase, _ := ctx.Value(phaseKey{}).(string); phase != in.Phase {
			return errors.New("phase is " + phase)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	decl, err := registry.declaration()
	if err != nil {
		t.Fatal(err)
	}

	arguments := encodeHistoryValue(t, []any{durableworkflow.Unit{}})
	open := []historyEvent{
		{Sequence: 1, Kind: "StartAccepted"}, {Sequence: 2, Kind: "WorkflowStarted"},
		timerEvent(3, "TimerScheduled", 1, "timer-1", 3600, start),
	}
	// As Native records them (server tests/execution.rs,
	// immediate_cancellation_and_termination_close_original_work_once).
	closedBy := func(requested, terminal string) []historyEvent {
		command := `"command_type":"` + map[string]string{"TerminateRequested": "terminate", "CancelRequested": "cancel"}[requested] +
			`","workflow_command_id":"command-9","reason":"stop"`
		return append(slices.Clone(open),
			historyEvent{Sequence: 4, Kind: requested, Recorded: closed, Payload: json.RawMessage(`{` + command + `}`)},
			timerEvent(5, "TimerCancelled", 1, "timer-1", 3600, closed),
			historyEvent{Sequence: 6, Kind: terminal, Recorded: closed, Payload: json.RawMessage(`{` + command + `,"closed_reason":"x"}`)},
		)
	}
	observation := func(history []historyEvent, turns bool) workflowObservation {
		task := workflowObservation{
			Run: "run-1", Workflow: flow.Name(), Codec: "avro",
			WorkflowArguments: json.RawMessage(`"` + arguments + `"`),
			History:           history, LastSequence: history[len(history)-1].Sequence,
			Clock: replayClock{
				Schema: "durable-workflow.worker-replay-clock/v1", Source: "run_started_at", RunID: "run-1", Start: start,
			},
		}
		if turns {
			end := 3
			task.Turns = []workflowTaskTurn{{Sequence: 1, HistoryStart: 2, HistoryEnd: &end}}
			task.Inputs = []workflowTaskTurnInput{}
		}
		return task
	}
	for _, enrollment := range []struct {
		name   string
		worker *Registration
	}{
		{name: "enrollment off", worker: &Registration{
			queries: decl.QueryHandlers, workflows: decl.WorkflowHandlers,
			updates: decl.UpdateHandlers, validators: decl.UpdateValidators,
		}},
		{name: "enrollment on", worker: &Registration{
			queries: decl.QueryHandlers, workflows: decl.WorkflowHandlers,
			updates: decl.UpdateHandlers, validators: decl.UpdateValidators,
			turnHistory: true, flagReader: true, childTurnInputs: true,
		}},
	} {
		turns := enrollment.name == "enrollment on"
		for _, cut := range []struct {
			name    string
			history []historyEvent
		}{
			{name: "open", history: open},
			{name: "terminated", history: closedBy("TerminateRequested", "WorkflowTerminated")},
			{name: "cancelled", history: closedBy("CancelRequested", "WorkflowCancelled")},
		} {
			t.Run(enrollment.name+"/"+cut.name+"/query", func(t *testing.T) {
				queryArguments, err := json.Marshal(avroEnvelope{Codec: "avro", Blob: arguments})
				if err != nil {
					t.Fatal(err)
				}
				claim := queryClaim{Name: query.Name(), QueryArguments: queryArguments, workflowObservation: observation(cut.history, turns)}
				frame, fault, abandoned := enrollment.worker.executeQuery(t.Context(), &claim)
				if fault != nil || abandoned {
					t.Fatalf("query failed: %+v, abandoned=%t", fault, abandoned)
				}
				var got string
				if err := avro.Unmarshal(frame, &got); err != nil {
					t.Fatal(err)
				}
				if got != "sleeping" {
					t.Fatalf("query observed %q, want sleeping", got)
				}
			})
			t.Run(enrollment.name+"/"+cut.name+"/validator", func(t *testing.T) {
				for _, expected := range []string{"sleeping", "woke"} {
					claim := updateValidationClaim{
						workflowObservation: observation(cut.history, turns),
						ID:                  "validation-1", UpdateID: "validation-1", Kind: "update_validation", Name: update.Name(),
						Arguments: json.RawMessage(`"` + encodeHistoryValue(t, []any{input{Phase: expected}}) + `"`),
					}
					failure, fault, abandoned := enrollment.worker.executeUpdateValidation(t.Context(), &claim)
					if fault != nil || abandoned {
						t.Fatalf("validation failed: %v, abandoned=%t", fault, abandoned)
					}
					if expected == "sleeping" && failure != nil {
						t.Fatalf("validator rejected the state before the close: %s", failure.Message)
					}
					if expected != "sleeping" && (failure == nil || failure.Message != "phase is sleeping") {
						t.Fatalf("validator verdict for %q = %+v, want phase is sleeping", expected, failure)
					}
				}
			})
		}
	}
}
