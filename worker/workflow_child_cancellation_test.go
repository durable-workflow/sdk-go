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
	t.Run("the child is still open at the end of the wait", func(t *testing.T) {
		var control map[string]json.RawMessage
		var events []exportedHistoryEvent
		if err := errors.Join(json.Unmarshal(bundle, &control), json.Unmarshal(control["history_events"], &events)); err != nil {
			t.Fatal(err)
		}
		for index := range events {
			if kind := events[index].Type; kind == "ChildRunCancelled" || kind == "ChildCancellationResolved" {
				events[index].Type, events[index].Payload = "RepairRequested", json.RawMessage(`{}`)
			}
		}
		changed, err := json.Marshal(events)
		if err != nil {
			t.Fatal(err)
		}
		control["history_events"] = changed
		if changed, err = json.Marshal(control); err != nil {
			t.Fatal(err)
		}
		if err := ReplayExport(t.Context(), &registry, changed); err != nil {
			t.Fatal(err)
		}
		callbacks = 1
	})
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
