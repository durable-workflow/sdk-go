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
	callbacks := 0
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
	if err := ReplayExport(t.Context(), &registry, bundle); err != nil {
		t.Fatal(err)
	}
	if callbacks != 1 {
		t.Fatalf("cancellation replay ran %d workflow callbacks", callbacks)
	}

	for _, test := range []struct {
		name, field, value, want string
	}{
		{"wrong wait", "condition_wait_id", `"other-wait"`, "differs from its recorded condition timeout"},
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
