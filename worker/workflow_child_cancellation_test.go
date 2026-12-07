package worker

import (
	"encoding/json"
	"errors"
	"os"
	"strings"
	"testing"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/workflow"
)

func TestReplayChildCancellationRequiresTheRecordedChildExit(t *testing.T) {
	bundle, err := os.ReadFile("../testdata/replay-regressions/cooperative-cancellation-child.json")
	if err != nil {
		t.Fatal(err)
	}
	var registry Registry
	callbacks := 0
	if err := RegisterWorkflow(&registry, dw.Workflow[dw.Unit, dw.Unit]("echo"), func(ctx workflow.Context, _ dw.Unit) (dw.Unit, error) {
		callbacks++
		_, err := workflow.CallChildWorkflowWithOptions(ctx, dw.Workflow[dw.Unit, dw.Unit]("fixture.child"), dw.Unit{}, workflow.ChildWorkflowOptions{
			CancellationPolicy: workflow.ChildCancellationWaitForCompletion,
		})
		var cancelled *workflow.CancellationError
		if !errors.As(err, &cancelled) || cancelled.Reason != "fixture cleanup" {
			return dw.Unit{}, errors.New("child wait lost the recorded cancellation")
		}
		out, err := workflow.SideEffect(ctx, func() (int, error) {
			return 0, errors.New("cold replay re-executed cleanup")
		})
		if err != nil || out != 7 {
			return dw.Unit{}, errors.New("child cancellation lost its recorded cleanup")
		}
		return dw.Unit{}, nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := ReplayExport(t.Context(), &registry, bundle); err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name, field, value, want string
	}{
		{"missing resolution", "", "", "lacks the required child request or resolution"},
		{"wrong child run", "child_workflow_run_id", `"different-run"`, "does not match its recorded call"},
		{"wrong terminal kind", "child_terminal_event_type", `"WorkflowCompleted"`, "does not match its recorded terminal outcome"},
		{"wrong child request", "child_request_id", `"different-request"`, "does not match the accepted child request"},
	} {
		t.Run(test.name, func(t *testing.T) {
			var control map[string]json.RawMessage
			if err := json.Unmarshal(bundle, &control); err != nil {
				t.Fatal(err)
			}
			var events []exportedHistoryEvent
			if err := json.Unmarshal(control["history_events"], &events); err != nil {
				t.Fatal(err)
			}
			if len(events) <= 7 || events[7].Type != "ChildCancellationResolved" {
				t.Fatal("fixture does not identify the child resolution at event eight")
			}
			marker := &events[7]
			if test.field == "" {
				marker.Type, marker.Payload = "RepairRequested", json.RawMessage(`{}`)
			} else {
				var payload map[string]json.RawMessage
				if err := json.Unmarshal(marker.Payload, &payload); err != nil {
					t.Fatal(err)
				}
				payload[test.field] = json.RawMessage(test.value)
				marker.Payload, err = json.Marshal(payload)
				if err != nil {
					t.Fatal(err)
				}
			}
			control["history_events"], err = json.Marshal(events)
			if err != nil {
				t.Fatal(err)
			}
			body, err := json.Marshal(control)
			if err != nil {
				t.Fatal(err)
			}
			err = ReplayExport(t.Context(), &registry, body)
			if err == nil || !strings.Contains(err.Error(), test.want) {
				t.Fatalf("invalid child cancellation resolution was not refused: %v", err)
			}
			if callbacks != 1 {
				t.Fatal("invalid child history ran workflow code")
			}
		})
	}
}

func TestReleasedChildCancellationBindsTheSuccessorWake(t *testing.T) {
	body, err := os.ReadFile("../testdata/replay-regressions/cooperative-cancellation-child.json")
	if err != nil {
		t.Fatal(err)
	}
	var bundle exportedHistoryBundle
	if err := json.Unmarshal(body, &bundle); err != nil {
		t.Fatal(err)
	}
	var history []historyEvent
	for _, item := range bundle.Events {
		if item.Type == "ChildCancellationResolved" {
			break
		}
		item.Kind = item.Type
		history = append(history, item.historyEvent)
	}
	var projection workflowTurnProjection
	if err := json.Unmarshal(bundle.Turns, &projection.Turns); err != nil {
		t.Fatal(err)
	}
	current := &projection.Turns[len(projection.Turns)-1]
	current.HistoryEnd = nil
	cancel, err := readCancellationHistory(history, bundle.Workflow.RunID)
	if err != nil || cancel == nil || cancel.delivery != 0 {
		t.Fatalf("fixture has no pending cancellation: %v", err)
	}
	steps, err := collectWorkflowSteps(t.Context(), history, replayOptions{cancellation: cancel})
	if err != nil || len(steps) != 1 || steps[0].child == nil {
		t.Fatalf("fixture has no child wait: %v", err)
	}
	child := steps[0].child
	wake := &childCancellationWake{runID: child.identity.ChildRunID, openWaitID: "child:" + child.identity.CallID, eventKind: child.terminalKind}
	plan := replayTurnPlan{projection: projection, current: current, cancellation: cancel, cancellationChild: wake}
	if err := plan.bind(history, steps); err != nil {
		t.Fatal(err)
	}
	wake.runID = "unrelated-child"
	if err := plan.bind(history, steps); err == nil {
		t.Fatal("cancellation claim accepted a successor for a different child")
	}
}
