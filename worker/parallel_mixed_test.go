package worker

import (
	"encoding/json"
	"errors"
	"slices"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/workflow"
)

// A group of an activity and a timer is one mixed barrier (sdk-go#292):
// each leaf keeps its own kind, and both carry the parallel-calls group.
func TestParallelMixesAnActivityAndATimer(t *testing.T) {
	start := time.Date(2026, 12, 17, 0, 0, 0, 0, time.UTC)
	ref := dw.Activity[parallelActivityInput, string]("echo")
	input, err := avro.Marshal(dw.Unit{})
	if err != nil {
		t.Fatal(err)
	}
	group := func(index int) map[string]any {
		member := parallelBarrierMember{parallelPosition: parallelPosition{base: 1, size: 2, index: index}, kind: "mixed"}
		shell, err := json.Marshal(member.wire())
		if err != nil {
			t.Fatal(err)
		}
		var payload map[string]any
		if err := json.Unmarshal(shell, &payload); err != nil {
			t.Fatal(err)
		}
		payload["sequence"] = index + 1
		return payload
	}
	event := func(sequence int, kind string, index int, fields map[string]any) historyEvent {
		payload := group(index)
		for key, value := range fields {
			payload[key] = value
		}
		body, err := json.Marshal(payload)
		if err != nil {
			t.Fatal(err)
		}
		return historyEvent{Sequence: sequence, Kind: kind, Recorded: start.Add(time.Duration(sequence-3) * time.Second), Payload: body}
	}
	activity := func(sequence int, kind string, fields map[string]any) historyEvent {
		if fields == nil {
			fields = map[string]any{}
		}
		fields["activity_type"], fields["activity_execution_id"] = ref.Name(), "left-activity"
		return event(sequence, kind, 0, fields)
	}
	timer := func(sequence int, kind string) historyEvent {
		return event(sequence, kind, 1, map[string]any{"timer_id": "right-timer", "delay_seconds": 5})
	}
	history := turnFixtureHistory("StartAccepted", "WorkflowStarted")
	scheduled := append(slices.Clone(history),
		activity(3, "ActivityScheduled", map[string]any{
			"activity": map[string]any{"arguments": avroEnvelope{Codec: "avro", Blob: encodeHistoryValue(t, []any{parallelActivityInput{"left"}})}},
		}),
		timer(4, "TimerScheduled"))
	completed := append(slices.Clone(scheduled),
		activity(5, "ActivityStarted", map[string]any{"activity_attempt_id": "left-1"}),
		activity(6, "ActivityCompleted", map[string]any{
			"activity_attempt_id": "left-1", "result": avroEnvelope{Codec: "avro", Blob: encodeHistoryValue(t, "left")},
		}))
	fired := append(slices.Clone(completed), timer(7, "TimerFired"))
	fired[len(fired)-1].Recorded = start.Add(5 * time.Second)
	failed := append(slices.Clone(scheduled),
		activity(5, "ActivityStarted", map[string]any{"activity_attempt_id": "left-1"}),
		activity(6, "ActivityFailed", map[string]any{
			"activity_attempt_id": "left-1", "failure_id": "left-failed", "exception_type": "fixture.failure",
			"message": "recorded terminal failure",
		}))

	handler := bindHandler(RegistrationSite{}, func(ctx workflow.Context, _ dw.Unit) ([]string, error) {
		return workflow.Parallel(ctx,
			func(ctx workflow.Context) (string, error) {
				return workflow.CallActivity(ctx, ref, parallelActivityInput{"left"})
			},
			func(ctx workflow.Context) (string, error) {
				if err := workflow.Sleep(ctx, 5*time.Second); err != nil {
					return "", err
				}
				return ctx.Now().Format(time.RFC3339), nil
			})
	})
	replay := func(events []historyEvent) replayResult {
		t.Helper()
		result, abandoned := runWorkflowReplay(t.Context(), events, start, input, handler, replayOptions{})
		if abandoned {
			t.Fatal("mixed group abandoned a branch")
		}
		return result
	}

	opened := replay(history)
	if opened.err != nil || len(opened.prefix) != 2 || opened.command != nil {
		t.Fatalf("open = %+v", opened)
	}
	for index, want := range []string{"schedule_activity", "start_timer"} {
		command := opened.prefix[index]
		got, err := command.parallelGroup.barrier(command.Sequence, map[string]string{"schedule_activity": "activity", "start_timer": "timer"}[want])
		if err != nil || command.Type != want || got.kind != "mixed" || got.index != index || got.size != 2 ||
			command.parallelGroup.ID != "parallel-calls:1:2" {
			t.Fatalf("command %d = %+v (%+v, %v)", index, command, got, err)
		}
	}
	for name, events := range map[string][]historyEvent{"scheduled": scheduled, "activity closed": completed} {
		if waiting := replay(events); waiting.err != nil || waiting.command != nil || len(waiting.prefix) != 0 {
			t.Fatalf("%s: replay = %+v", name, waiting)
		}
	}
	done := replay(fired)
	if done.err != nil || done.command == nil || done.command.Type != "complete_workflow" {
		t.Fatalf("complete = %+v", done)
	}
	var values []string
	if err := decodeTestResult(done.command.Result.Blob, &values); err != nil ||
		!slices.Equal(values, []string{"left", start.Add(5 * time.Second).Format(time.RFC3339)}) {
		t.Fatalf("values = %v, %v", values, err)
	}
	// A failed member resumes the group at once, before the timer fires.
	early := replay(failed)
	var cause *dw.ActivityError
	if !errors.As(early.err, &cause) || cause.FailureID != "left-failed" || !early.workflowReturnedError {
		t.Fatalf("failed member = %+v: %v", early, early.err)
	}
}
