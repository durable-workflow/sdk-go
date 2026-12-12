package worker

import (
	"errors"
	"os"
	"strings"
	"testing"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/internal/workflowcontext"
	"go.durable-workflow.com/sdk/workflow"
)

func TestReplayActivityCancellationWaitsForTheRecordedStop(t *testing.T) {
	bundle, err := os.ReadFile("../testdata/replay-regressions/cooperative-cancellation-activity-stop.json")
	if err != nil {
		t.Fatal(err)
	}
	arguments, err := avro.EncodeBlob(avro.Array())
	if err != nil {
		t.Fatal(err)
	}
	var registry Registry
	callbacks := 0
	if err := RegisterWorkflow(&registry, dw.Workflow[dw.Unit, dw.Unit]("echo"), func(ctx workflow.Context, _ dw.Unit) (dw.Unit, error) {
		callbacks++
		var result dw.Unit
		err := workflowcontext.CallActivity(workflowcontext.Context(ctx), "fixture.activity", arguments, workflowcontext.ActivityOptions{
			CancellationPolicy: "wait_cancellation_completed",
		}, &result, workflowcontext.Source{})
		var cancelled *workflow.CancellationError
		if !errors.As(err, &cancelled) || cancelled.RequestID != "01M96CG0QH6RJQX37QHX0Y2TA9" {
			return dw.Unit{}, errors.New("activity wait did not reach its recorded cancellation")
		}
		out, err := workflow.SideEffect(ctx, func() (int, error) {
			return 0, errors.New("cold replay re-executed cleanup")
		})
		if err != nil || out != 7 {
			return dw.Unit{}, errors.New("activity cancellation lost its recorded cleanup")
		}
		return dw.Unit{}, nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := ReplayExport(t.Context(), &registry, bundle); err != nil {
		t.Fatal(err)
	}

	for _, test := range []struct {
		name, before, after, want string
	}{
		{"wrong stop", `"cancellation_history_event_id": "01M96CG0RMM8201NSKFA795JCP"`, `"cancellation_history_event_id": "different-stop"`, "acknowledgement does not match"},
		{"callback still running", `"callback_state": "stopped"`, `"callback_state": "running"`, "acknowledgement does not match"},
		{"missing acknowledgement", `"type": "ActivityCancellationAcknowledged"`, `"type": "RepairRequested"`, "lacks the required activity stop"},
	} {
		t.Run(test.name, func(t *testing.T) {
			control := strings.Replace(string(bundle), test.before, test.after, 1)
			if control == string(bundle) {
				t.Fatal("invalid control did not change the bundle")
			}
			err := ReplayExport(t.Context(), &registry, []byte(control))
			if err == nil || !strings.Contains(err.Error(), test.want) {
				t.Fatalf("invalid stop was not refused: %v", err)
			}
			if callbacks != 1 {
				t.Fatal("invalid stop ran workflow code")
			}
		})
	}
}
