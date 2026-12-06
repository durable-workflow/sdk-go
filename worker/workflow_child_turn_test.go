package worker

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/workflow"
)

func TestReplayTrackedPlainChild(t *testing.T) {
	var registry Registry
	parent := dw.Workflow[dw.Unit, string]("fixture.child-parent")
	child := dw.Workflow[dw.Unit, string]("fixture.child")
	if err := RegisterWorkflow(&registry, parent, func(ctx workflow.Context, input dw.Unit) (string, error) {
		return workflow.CallChildWorkflow(ctx, child, input)
	}); err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name string
		edit func(*workflowTurnProjection, map[string]any)
		want string
	}{
		{name: "result applied in the successor"},
		{name: "wrong child", edit: func(_ *workflowTurnProjection, payload map[string]any) {
			payload["child_workflow_run_id"] = "unrelated"
		}, want: "child outcome differs from its active run"},
		{name: "grouped result", edit: func(_ *workflowTurnProjection, payload map[string]any) {
			payload["parallel_group_id"] = "group-1"
		}, want: "does not name a recorded application"},
		{name: "startup event is not a result", edit: func(p *workflowTurnProjection, _ map[string]any) {
			p.Inputs[0].HistorySequence = 4
		}, want: "does not name a recorded application"},
		{name: "result already inside the previous turn", edit: func(p *workflowTurnProjection, _ map[string]any) {
			previousEnd := 5
			p.Turns[0].HistoryEnd = &previousEnd
		}, want: "does not name a recorded application"},
		{name: "legacy tracked export lacks the application", edit: func(p *workflowTurnProjection, _ map[string]any) {
			p.Inputs = []workflowTaskTurnInput{}
		}, want: "has no input application on a later workflow turn"},
	} {
		t.Run(test.name, func(t *testing.T) {
			start := time.Date(2026, 12, 6, 0, 0, 0, 0, time.UTC)
			finished := start.Add(time.Second)
			childBlob := encodeHistoryValue(t, "same")
			childEvent := func(kind string, seq, runNumber int, at time.Time) historyEvent {
				payload, err := json.Marshal(map[string]any{
					"sequence": 1, "workflow_link_id": "child-link", "child_call_id": "child-link",
					"child_workflow_instance_id": "child-instance", "child_workflow_run_id": "child-run",
					"child_workflow_type": "fixture.child", "child_run_number": runNumber,
				})
				if err != nil {
					t.Fatal(err)
				}
				return historyEvent{Kind: kind, Sequence: seq, Recorded: at, Payload: payload}
			}
			scheduled := childEvent("ChildWorkflowScheduled", 3, 0, start)
			started := childEvent("ChildRunStarted", 4, 1, start)
			result := childEvent("ChildRunCompleted", 5, 1, finished)
			var bundle, resultPayload map[string]any
			if err := json.Unmarshal(timerResultBundle(t, start, scheduled, started, childBlob), &bundle); err != nil {
				t.Fatal(err)
			}
			if err := json.Unmarshal(result.Payload, &resultPayload); err != nil {
				t.Fatal(err)
			}
			resultPayload["child_status"], resultPayload["closed_reason"] = "completed", "completed"
			resultPayload["result"] = avroEnvelope{Codec: "avro", Blob: childBlob}
			firstEnd, finalEnd := 4, 6
			projection := workflowTurnProjection{
				Turns: []workflowTaskTurn{
					{Sequence: 1, HistoryStart: 2, HistoryEnd: &firstEnd},
					{Sequence: 2, HistoryStart: 5, HistoryEnd: &finalEnd},
				},
				Inputs: []workflowTaskTurnInput{{HistorySequence: 5, TurnSequence: 2}},
			}
			if test.edit != nil {
				test.edit(&projection, resultPayload)
			}
			bundle["schema_version"] = 3
			bundle["workflow_task_turns"], bundle["workflow_task_turn_inputs"] = projection.Turns, projection.Inputs
			run := bundle["workflow"].(map[string]any)
			run["workflow_type"], run["last_history_sequence"] = "fixture.child-parent", finalEnd
			events := bundle["history_events"].([]any)
			completion := events[4].(map[string]any)
			completion["sequence"], completion["recorded_at"] = finalEnd, finished
			bundle["history_events"] = append(events[:4], map[string]any{
				"type": result.Kind, "sequence": result.Sequence, "recorded_at": result.Recorded, "payload": resultPayload,
			}, completion)
			raw, err := json.Marshal(bundle)
			if err != nil {
				t.Fatal(err)
			}
			err = ReplayExport(t.Context(), &registry, raw)
			if test.want == "" && err != nil || test.want != "" && (err == nil || !strings.Contains(err.Error(), test.want)) {
				t.Fatalf("replay error = %v, want %q", err, test.want)
			}
		})
	}
}

func TestTrackedChildPendingInputBindsToOpenTurn(t *testing.T) {
	for _, outcome := range []string{"ChildRunCompleted", "ChildRunFailed", "ChildRunCancelled", "ChildRunTerminated", "ChildRunStarted"} {
		t.Run(outcome, func(t *testing.T) {
			history := turnFixtureHistory("StartAccepted", "WorkflowStarted", "ChildWorkflowScheduled", "ChildRunStarted", outcome)
			history[4].Payload = json.RawMessage(`{"child_call_id":"child-link","child_workflow_run_id":"child-run"}`)
			firstEnd := 4
			current := workflowTaskTurn{Sequence: 2, HistoryStart: 5}
			plan := replayTurnPlan{
				projection: workflowTurnProjection{
					Turns: []workflowTaskTurn{{Sequence: 1, HistoryStart: 2, HistoryEnd: &firstEnd}, current},
				},
				current: &current,
				pending: &workflowTaskTurnInput{HistorySequence: 5, TurnSequence: 2},
			}
			step := []replayStep{{child: &childStep{}, openedAt: 3, resolvedAt: 5, resolved: time.Unix(1, 0)}}
			err := plan.bind(history, step)
			if outcome == "ChildRunStarted" {
				if err == nil {
					t.Fatal("child startup was accepted as a pending terminal outcome")
				}
				return
			}
			if err != nil || step[0].resumeTurn != 1 {
				t.Fatalf("resume turn = %d, error = %v", step[0].resumeTurn, err)
			}
			history[4].Payload = json.RawMessage(`{"child_call_id":"child-link","child_workflow_run_id":"child-run","parallel_group_id":"group"}`)
			if err := plan.bind(history, step); err == nil {
				t.Fatal("grouped outcome was accepted as a plain child's pending input")
			}
			history[4].Payload = json.RawMessage(`{"child_call_id":"child-link"}`)
			if err := plan.bind(history, step); err == nil {
				t.Fatal("outcome without a child run was accepted as a pending input")
			}
		})
	}
}
