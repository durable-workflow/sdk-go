package workflowtest

import (
	"errors"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/client"
	"go.durable-workflow.com/sdk/worker"
	"go.durable-workflow.com/sdk/workflow"
)

type scheduledReport struct {
	Region string `json:"region"`
}

// The pinned dev server runs the Go schedules client (sdk-go#289): a paused
// schedule is created, described, listed, updated, resumed, triggered into a run the
// worker completes, backfilled, paused, deleted, and its audit
// history outlives it.
func TestPublishedDevServerRunsSchedules(t *testing.T) {
	server, sdk, ctx := requireDevServer(t)

	const queue = "fixture.dev-server-schedules"
	report := dw.Workflow[scheduledReport, string](queue + ".report")
	var registry worker.Registry
	if err := worker.RegisterWorkflow(&registry, report, func(ctx workflow.Context, in scheduledReport) (string, error) {
		origin, scheduled := workflow.ScheduleOriginOf(ctx)
		if !scheduled {
			return "", errors.New("the scheduled run has no schedule origin")
		}
		return "report:" + in.Region + "@" + origin.ScheduleID, nil
	}); err != nil {
		t.Fatal(err)
	}
	runWorker(t, server, &registry, queue)

	action, err := client.ScheduleWorkflow(report, queue, scheduledReport{Region: "eu"})
	if err != nil {
		t.Fatal(err)
	}
	schedule, err := sdk.CreateSchedule(ctx, client.ScheduleOptions{
		ID:     queue + ".nightly",
		Spec:   client.ScheduleSpec{CronExpressions: []string{"0 3 * * *"}, Timezone: "Europe/Budapest"},
		Action: action, OverlapPolicy: client.ScheduleOverlapAllowAll, Paused: true, Note: "created paused",
	})
	if err != nil {
		t.Fatal(err)
	}

	described, err := schedule.Describe(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if described.ID != schedule.ID || described.Status != client.ScheduleStatusPaused ||
		described.Action.WorkflowType != report.Name() || described.Action.TaskQueue != queue ||
		described.OverlapPolicy != client.ScheduleOverlapAllowAll || described.Spec.Timezone != "Europe/Budapest" {
		t.Fatalf("describe = %+v", described)
	}

	page, err := sdk.ListSchedules(ctx, client.ScheduleListOptions{Status: client.ScheduleStatusPaused, WorkflowType: report.Name()})
	if err != nil || len(page.Schedules) != 1 || page.Schedules[0].ID != schedule.ID {
		t.Fatalf("list = %+v, %v", page, err)
	}

	every := client.ScheduleSpec{Intervals: []client.ScheduleInterval{{Every: 6 * time.Hour, Offset: 30 * time.Minute}}}
	jitter := 5 * time.Second
	if err := schedule.Update(ctx, client.ScheduleUpdate{Spec: &every, Jitter: &jitter}); err != nil {
		t.Fatal(err)
	}
	updated, err := schedule.Describe(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(updated.Spec.Intervals) != 1 || updated.Spec.Intervals[0] != every.Intervals[0] || updated.Jitter != jitter {
		t.Fatalf("updated = %+v", updated)
	}

	if err := schedule.Resume(ctx, "resume"); err != nil {
		t.Fatal(err)
	}
	triggered, err := schedule.Trigger(ctx, "")
	if err != nil || triggered.Outcome != "triggered" || triggered.WorkflowID == "" || triggered.RunID == "" {
		t.Fatalf("trigger = %+v, %v", triggered, err)
	}
	run, err := client.SelectRun[string](sdk, triggered.WorkflowID, triggered.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := run.Result(ctx); err != nil || got != "report:eu@"+schedule.ID {
		t.Fatalf("scheduled run result = %q, %v", got, err)
	}

	end := time.Now().UTC().Truncate(time.Hour)
	backfilled, err := schedule.Backfill(ctx, end.Add(-13*time.Hour), end.Add(-time.Hour), client.ScheduleOverlapAllowAll)
	if err != nil || backfilled.Outcome != "backfill_started" || backfilled.FiresAttempted != 2 {
		t.Fatalf("backfill = %+v, %v", backfilled, err)
	}
	if err := schedule.Pause(ctx, "pause before delete"); err != nil {
		t.Fatal(err)
	}

	if err := schedule.Delete(ctx); err != nil {
		t.Fatal(err)
	}
	var missing *client.Error
	if _, err := schedule.Describe(ctx); !errors.As(err, &missing) || missing.StatusCode != 404 {
		t.Fatalf("describe after delete = %v", err)
	}
	var events []string
	for after := int64(0); ; {
		history, err := schedule.History(ctx, client.ScheduleHistoryOptions{Limit: 2, AfterSequence: after})
		if err != nil {
			t.Fatal(err)
		}
		for _, event := range history.Events {
			events = append(events, event.EventType)
		}
		if !history.HasMore {
			break
		}
		after = history.NextCursor
	}
	want := []string{"ScheduleCreated", "ScheduleUpdated", "ScheduleResumed", "ScheduleTriggered", "SchedulePaused"}
	if !containsInOrder(events, want) || events[len(events)-1] != "ScheduleDeleted" {
		t.Fatalf("history = %v, want %v in order ending with ScheduleDeleted", events, want)
	}
}

func containsInOrder(events, want []string) bool {
	next := 0
	for _, event := range events {
		if next < len(want) && event == want[next] {
			next++
		}
	}
	return next == len(want)
}
