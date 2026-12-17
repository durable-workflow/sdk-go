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
		"schedule_id": "nightly", "schedule_ulid": "01JSCHEDULE", "overlap_policy": "skip", "trigger_number": 4,
		"occurrence_time": "2026-12-17T03:00:02.5Z",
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
	var origin workflow.ScheduleOrigin
	var scheduled bool
	handler := bindHandler(RegistrationSite{}, func(ctx workflow.Context, region string) (string, error) {
		origin, scheduled = workflow.ScheduleOriginOf(ctx)
		return "report:" + region, nil
	})
	result, _ := runWorkflowReplay(t.Context(), history, start, input, handler, replayOptions{runID: "run-1"})
	if result.err != nil || result.command == nil || result.command.Type != "complete_workflow" {
		t.Fatalf("scheduled run replay = %+v, %v", result.command, result.err)
	}
	want := workflow.ScheduleOrigin{
		ScheduleID: "nightly", TriggerNumber: 4, OccurrenceTime: time.Date(2026, 12, 17, 3, 0, 2, 500000000, time.UTC),
	}
	if !scheduled || origin != want {
		t.Fatalf("schedule origin = %+v, %v; want %+v", origin, scheduled, want)
	}
}

func TestScheduleOriginIsAbsentOrPartialWhenHistoryLacksIt(t *testing.T) {
	if _, ok := scheduleOrigin([]historyEvent{{Sequence: 1, Kind: "WorkflowStarted"}}); ok {
		t.Error("an unscheduled run reported a schedule origin")
	}
	for payload, want := range map[string]bool{
		`{"schedule_id":"manual"}`: true,
		`{"schedule_id":"manual","trigger_number":0,"occurrence_time":"soon"}`: true,
		`{"schedule_id":""}`: false,
		`not json`:           false,
	} {
		origin, ok := scheduleOrigin([]historyEvent{{Kind: "ScheduleTriggered", Payload: json.RawMessage(payload)}})
		if ok != want || (ok && (origin.ScheduleID != "manual" || origin.TriggerNumber != 0 || !origin.OccurrenceTime.IsZero())) {
			t.Errorf("%s: origin = %+v, %v", payload, origin, ok)
		}
	}
}
