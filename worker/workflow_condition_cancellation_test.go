package worker

import (
	"encoding/json"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/workflow"
)

func TestReplayConditionCancellationUsesItsRecordedTimeout(t *testing.T) {
	bundle, err := os.ReadFile("../testdata/replay-regressions/cooperative-cancellation-condition.json")
	if err != nil {
		t.Fatal(err)
	}
	var registry Registry
	ref := dw.Workflow[dw.Unit, dw.Unit]("echo")
	callbacks, signals := 0, 0
	if err := RegisterWorkflow(&registry, ref, func(ctx workflow.Context, _ dw.Unit) (dw.Unit, error) {
		callbacks++
		ready, err := workflow.AwaitCondition(ctx, workflow.ConditionOptions{
			Key: "fixture.ready", Revision: "v1", Timeout: 10 * time.Minute,
		}, func() bool { return false })
		var cancelled *workflow.CancellationError
		if ready || !errors.As(err, &cancelled) || cancelled.Reason != "fixture cleanup" {
			return dw.Unit{}, errors.New("condition did not reach its recorded cancellation")
		}
		out, err := workflow.SideEffect(ctx, func() (int, error) {
			return 0, errors.New("cold replay re-executed cleanup")
		})
		if err != nil || out != 7 {
			return dw.Unit{}, errors.New("condition cancellation lost its recorded cleanup")
		}
		return dw.Unit{}, nil
	}); err != nil {
		t.Fatal(err)
	}
	type signalInput struct{ Value int }
	if err := RegisterSignal(&registry, ref, dw.Signal[signalInput]("finish"), func(workflow.Context, signalInput) error {
		signals++
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := ReplayExport(t.Context(), &registry, bundle); err != nil {
		t.Fatal(err)
	}
	if callbacks != 1 || signals != 0 {
		t.Fatalf("cancellation replay ran %d workflow callbacks and %d signal handlers", callbacks, signals)
	}

	for _, test := range []struct {
		name, field, value, want string
	}{
		{"wrong wait", "condition_wait_id", `"other-wait"`, "condition timer does not identify"},
		{"wrong deadline", "fire_at", `"2030-01-01T00:00:00Z"`, "timer cancellation differs"},
		{"missing stop", "", "", "did not settle its recorded condition timeout"},
		{"missing signal application", "workflow_task_turn_inputs", "[]", "recorded workflow input application has no logical turn"},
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
			if len(events) <= 6 || events[6].Type != "TimerCancelled" {
				t.Fatal("fixture does not identify the cancelled timeout at event seven")
			}
			timer := &events[6]
			switch test.field {
			case "workflow_task_turn_inputs":
				control["workflow_task_turn_inputs"] = json.RawMessage(test.value)
			case "":
				timer.Type, timer.Payload = "RepairRequested", json.RawMessage(`{}`)
			default:
				var payload map[string]json.RawMessage
				if err := json.Unmarshal(timer.Payload, &payload); err != nil {
					t.Fatal(err)
				}
				payload[test.field] = json.RawMessage(test.value)
				timer.Payload, err = json.Marshal(payload)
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
				t.Fatalf("invalid condition timer was not refused: %v", err)
			}
			if callbacks != 1 {
				t.Fatal("invalid timer ran workflow code")
			}
		})
	}
}
