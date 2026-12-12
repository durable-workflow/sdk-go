package worker

import (
	"encoding/json"
	"errors"
	"maps"
	"strings"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/workflow"
)

func TestActivityOptionsOnWireAndReplay(t *testing.T) {
	now := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	input, err := avro.Marshal(dw.Unit{})
	if err != nil {
		t.Fatal(err)
	}
	args := encodeHistoryValue(t, []any{dw.Unit{}})
	result := encodeHistoryValue(t, "ok")
	history := []historyEvent{
		{Sequence: 1, Kind: "StartAccepted"},
		{Sequence: 2, Kind: "WorkflowStarted"},
		historyActivity(3, "ActivityScheduled", now, `{"activity":{
			"arguments":{"codec":"avro","blob":"`+args+`"},"queue":"activity-queue",
			"retry_policy":{"snapshot_version":1,"max_attempts":2,"backoff_seconds":[0,4],
				"non_retryable_error_types":["closed","duplicate"],"start_to_close_timeout":5,
				"schedule_to_start_timeout":6,"schedule_to_close_timeout":9,"heartbeat_timeout":2}
		}}`),
		historyActivity(4, "ActivityStarted", now, `{"activity_attempt_id":"attempt-1"}`),
		historyActivity(5, "ActivityCompleted", now.Add(time.Second),
			`{"activity_attempt_id":"attempt-1","result":{"codec":"avro","blob":"`+result+`"}}`),
	}
	ref := dw.Activity[dw.Unit, string]("\u200becho ")
	replay := func(events []historyEvent, options *workflow.ActivityOptions) replayResult {
		t.Helper()
		handler := bindHandler(RegistrationSite{}, func(ctx workflow.Context, unit dw.Unit) (string, error) {
			if options == nil {
				return workflow.CallActivity(ctx, ref, unit)
			}
			return workflow.CallActivityWithOptions(ctx, ref, unit, *options)
		})
		got, abandoned := replayWorkflow(t.Context(), events, now, input, handler, nil)
		if abandoned {
			t.Fatal("activity options replay abandoned its callback")
		}
		return got
	}
	options := workflow.ActivityOptions{
		TaskQueue: "activity-queue ", StartToCloseTimeout: 5 * time.Second,
		ScheduleToStartTimeout: 6 * time.Second, ScheduleToCloseTimeout: 9 * time.Second,
		HeartbeatTimeout: 2 * time.Second,
		RetryPolicy: &workflow.ActivityRetryPolicy{
			MaxAttempts: 2, Backoff: []time.Duration{0, 4 * time.Second},
			NonRetryableErrorTypes: []string{"\u00a0closed ", "duplicate", "closed"},
		},
	}
	wire := func(opts *workflow.ActivityOptions) map[string]string {
		t.Helper()
		got := replay(history[:2], opts)
		if got.err != nil || got.command == nil {
			t.Fatalf("expected activity schedule, got %+v", got)
		}
		body, err := json.Marshal(got.command)
		if err != nil {
			t.Fatal(err)
		}
		var raw map[string]json.RawMessage
		if err := json.Unmarshal(body, &raw); err != nil {
			t.Fatal(err)
		}
		fields := make(map[string]string, len(raw))
		for key, value := range raw {
			fields[key] = string(value)
		}
		return fields
	}
	expected := map[string]string{
		"type": `"schedule_activity"`, "activity_type": `"echo"`, "sequence": "1",
		"arguments": `{"codec":"avro","blob":"` + args + `"}`,
	}
	if got := wire(nil); !maps.Equal(got, expected) {
		t.Fatalf("default command changed: %v", got)
	}
	if got := wire(&workflow.ActivityOptions{}); !maps.Equal(got, expected) {
		t.Fatalf("zero options emitted overrides: %v", got)
	}
	maps.Copy(expected, map[string]string{
		"queue": `"activity-queue"`, "start_to_close_timeout": "5", "schedule_to_start_timeout": "6",
		"schedule_to_close_timeout": "9", "heartbeat_timeout": "2",
		"retry_policy": `{"max_attempts":2,"backoff_seconds":[0,4],"non_retryable_error_types":["closed","duplicate"]}`,
	})
	if got := wire(&options); !maps.Equal(got, expected) {
		t.Fatalf("options on schedule = %v", got)
	}
	for _, opts := range []*workflow.ActivityOptions{nil, &options, {TaskQueue: "activity-queue"}} {
		got := replay(history, opts)
		if got.err != nil || got.command == nil || got.command.Type != "complete_workflow" || got.command.Result.Blob != result {
			t.Fatalf("recorded activity did not finish: %+v", got)
		}
	}
	for _, row := range []struct {
		name   string
		change func(*workflow.ActivityOptions)
	}{
		{"queue", func(o *workflow.ActivityOptions) { o.TaskQueue = "different" }},
		{"start-to-close", func(o *workflow.ActivityOptions) { o.StartToCloseTimeout += time.Second }},
		{"schedule-to-start", func(o *workflow.ActivityOptions) { o.ScheduleToStartTimeout += time.Second }},
		{"schedule-to-close", func(o *workflow.ActivityOptions) { o.ScheduleToCloseTimeout += time.Second }},
		{"heartbeat", func(o *workflow.ActivityOptions) { o.HeartbeatTimeout += time.Second }},
		{"max attempts", func(o *workflow.ActivityOptions) { o.RetryPolicy.MaxAttempts++ }},
		{"backoff", func(o *workflow.ActivityOptions) { o.RetryPolicy.Backoff = []time.Duration{time.Second} }},
		{"types", func(o *workflow.ActivityOptions) { o.RetryPolicy.NonRetryableErrorTypes = []string{"other"} }},
	} {
		t.Run(row.name, func(t *testing.T) {
			changed := options
			policy := *options.RetryPolicy
			changed.RetryPolicy = &policy
			row.change(&changed)
			got := replay(history, &changed)
			var mismatch *ShapeMismatch
			if got.command != nil || !errors.As(got.err, &mismatch) ||
				mismatch.Reason != "activity_identity_mismatch" || !strings.HasSuffix(mismatch.File, "workflow_activity_options_test.go") {
				t.Fatalf("option change = %+v", got)
			}
		})
	}
}

func TestActivityTimeoutReplaysBeforeAndDuringAnAttempt(t *testing.T) {
	now := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	input, err := avro.Marshal(dw.Unit{})
	if err != nil {
		t.Fatal(err)
	}
	args := encodeHistoryValue(t, []any{dw.Unit{}})
	ref := dw.Activity[dw.Unit, string]("echo")
	for _, row := range []struct {
		kind    string
		attempt string
		message string
	}{
		{kind: "schedule_to_close", message: "Activity echo schedule-to-close deadline expired at 2026-12-03T12:00:01+00:00."},
		{kind: "start_to_close", attempt: "attempt-1", message: "Activity echo exceeded its attempt deadline."},
		{kind: "heartbeat", attempt: "attempt-1"},
	} {
		t.Run(row.kind, func(t *testing.T) {
			history := []historyEvent{
				{Sequence: 1, Kind: "StartAccepted"},
				{Sequence: 2, Kind: "WorkflowStarted"},
				historyActivity(3, "ActivityScheduled", now, `{"activity":{"arguments":{"codec":"avro","blob":"`+args+`"}}}`),
			}
			attemptField := "null"
			if row.attempt != "" {
				attemptField = `"` + row.attempt + `"`
				history = append(history, historyActivity(4, "ActivityStarted", now, `{"activity_attempt_id":`+attemptField+`}`))
			}
			timedOut := now.Add(time.Second)
			message := ""
			if row.message != "" {
				wire, err := json.Marshal(row.message)
				if err != nil {
					t.Fatal(err)
				}
				message = `,"message":` + string(wire)
			}
			history = append(history, historyActivity(len(history)+1, "ActivityTimedOut", timedOut,
				`{"activity_attempt_id":`+attemptField+`,"timeout_kind":"`+row.kind+`","failure_id":"failure-1","exception_class":"ActivityTimeoutException"`+message+`}`))
			handler := bindHandler(RegistrationSite{}, func(ctx workflow.Context, unit dw.Unit) (string, error) {
				_, err := workflow.CallActivity(ctx, ref, unit)
				var failure *dw.ActivityError
				var application *dw.ApplicationError
				if !errors.As(err, &failure) || errors.As(err, &application) || string(failure.TimeoutKind) != row.kind ||
					failure.TimeoutMessage != row.message ||
					failure.AttemptID != row.attempt || failure.FailureID != "failure-1" ||
					failure.Cause != nil || !ctx.Now().Equal(timedOut) {
					return "", errors.New("recorded timeout was not delivered to workflow")
				}
				return string(failure.TimeoutKind), nil
			})
			got, abandoned := replayWorkflow(t.Context(), history, now, input, handler, nil)
			if abandoned || got.err != nil || got.command == nil || got.command.Type != "complete_workflow" {
				t.Fatalf("workflow did not continue after timeout: %+v", got)
			}
		})
	}
}
