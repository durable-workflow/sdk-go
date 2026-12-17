package worker

import (
	"encoding/json"
	"testing"
	"time"

	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/workflow"
)

// Native records the schedule fire that started a run in the run's history
// (sdk-go#289). Replay skips it, so a scheduled run can complete.
func TestScheduledRunReplaysPastItsTriggerEvent(t *testing.T) {
	trigger, err := json.Marshal(map[string]any{
		"schedule_id": "nightly", "schedule_ulid": "01JSCHEDULE", "overlap_policy": "skip", "trigger_number": 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	start := time.Date(2026, 12, 17, 3, 0, 0, 0, time.UTC)
	history := []historyEvent{
		{Sequence: 1, Kind: "StartAccepted"}, {Sequence: 2, Kind: "WorkflowStarted"},
		{Sequence: 3, Kind: "ScheduleTriggered", Payload: trigger, Recorded: start},
	}
	input, err := avro.Marshal("eu")
	if err != nil {
		t.Fatal(err)
	}
	handler := bindHandler(RegistrationSite{}, func(_ workflow.Context, region string) (string, error) {
		return "report:" + region, nil
	})
	result, _ := runWorkflowReplay(t.Context(), history, start, input, handler, replayOptions{runID: "run-1"})
	if result.err != nil || result.command == nil || result.command.Type != "complete_workflow" {
		t.Fatalf("scheduled run replay = %+v, %v", result.command, result.err)
	}
}
