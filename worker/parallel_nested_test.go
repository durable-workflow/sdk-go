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

// A Parallel call inside a branch nests its leaves in the enclosing barrier
// (sdk-go#292). Each leaf carries its full group path, outermost frame
// first, and the top-level fields repeat the innermost frame.
func TestNestedParallelGroupsCarryTheirPath(t *testing.T) {
	start := time.Date(2026, 12, 17, 0, 0, 0, 0, time.UTC)
	ref := dw.Activity[parallelActivityInput, string]("echo")
	input, err := avro.Marshal(dw.Unit{})
	if err != nil {
		t.Fatal(err)
	}
	nested := func(ctx workflow.Context, _ dw.Unit) ([]string, error) {
		return workflow.Parallel(ctx,
			func(ctx workflow.Context) (string, error) {
				return workflow.CallActivity(ctx, ref, parallelActivityInput{"left"})
			},
			func(ctx workflow.Context) (string, error) {
				sleep := func(d time.Duration) func(workflow.Context) (string, error) {
					return func(ctx workflow.Context) (string, error) { return d.String(), workflow.Sleep(ctx, d) }
				}
				values, err := workflow.Parallel(ctx, sleep(2*time.Second), sleep(3*time.Second))
				return values[0] + "+" + values[1], err
			})
	}
	handler := bindHandler(RegistrationSite{}, nested)
	opened, abandoned := runWorkflowReplay(t.Context(), turnFixtureHistory("StartAccepted", "WorkflowStarted"), start, input, handler, replayOptions{})
	if abandoned || opened.err != nil || len(opened.prefix) != 3 {
		t.Fatalf("open = %+v", opened)
	}
	want := [][]string{
		{"parallel-calls:1:3/0"},
		{"parallel-calls:1:3/1", "parallel-timers:2:2/0"},
		{"parallel-calls:1:3/2", "parallel-timers:2:2/1"},
	}
	history := turnFixtureHistory("StartAccepted", "WorkflowStarted")
	for index, command := range opened.prefix {
		var got []string
		for _, frame := range command.parallelGroup.Path {
			got = append(got, frame.ID+"/"+string(rune('0'+*frame.Index)))
		}
		inner := command.parallelGroup.Path[len(command.parallelGroup.Path)-1]
		if !slices.Equal(got, want[index]) || command.parallelGroup.ID != inner.ID || *command.parallelGroup.Index != *inner.Index {
			t.Fatalf("command %d path = %v (top %s), want %v", index, got, command.parallelGroup.ID, want[index])
		}
		payload := map[string]any{"sequence": command.Sequence}
		shell, err := json.Marshal(command.parallelGroup)
		if err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(shell, &payload); err != nil {
			t.Fatal(err)
		}
		kind := "TimerScheduled"
		if command.Type == "schedule_activity" {
			kind = "ActivityScheduled"
			payload["activity_type"], payload["activity_execution_id"] = ref.Name(), "left-activity"
			payload["activity"] = map[string]any{"arguments": avroEnvelope{Codec: "avro", Blob: encodeHistoryValue(t, []any{parallelActivityInput{"left"}})}}
		} else {
			payload["timer_id"], payload["delay_seconds"] = []string{"", "two", "three"}[index], command.DelaySeconds
		}
		body, err := json.Marshal(payload)
		if err != nil {
			t.Fatal(err)
		}
		history = append(history, historyEvent{Sequence: len(history) + 1, Kind: kind, Recorded: start, Payload: body})
	}
	resolve := func(events []historyEvent, kind string, index int, fields map[string]any, at time.Time) []historyEvent {
		var payload map[string]any
		if err := json.Unmarshal(events[2+index].Payload, &payload); err != nil {
			t.Fatal(err)
		}
		for key, value := range fields {
			payload[key] = value
		}
		body, err := json.Marshal(payload)
		if err != nil {
			t.Fatal(err)
		}
		return append(slices.Clone(events), historyEvent{Sequence: len(events) + 1, Kind: kind, Recorded: at, Payload: body})
	}
	closed := resolve(history, "ActivityStarted", 0, map[string]any{"activity_attempt_id": "left-1"}, start)
	closed = resolve(closed, "ActivityCompleted", 0, map[string]any{
		"activity_attempt_id": "left-1", "result": avroEnvelope{Codec: "avro", Blob: encodeHistoryValue(t, "left")},
	}, start.Add(time.Second))
	waiting := resolve(closed, "TimerFired", 1, nil, start.Add(2*time.Second))
	closed = resolve(waiting, "TimerFired", 2, nil, start.Add(3*time.Second))

	if result, _ := runWorkflowReplay(t.Context(), waiting, start, input, handler, replayOptions{}); result.err != nil || result.command != nil {
		t.Fatalf("waiting replay = %+v", result)
	}
	done, _ := runWorkflowReplay(t.Context(), closed, start, input, handler, replayOptions{})
	var values []string
	if done.err != nil || done.command == nil || done.command.Type != "complete_workflow" ||
		decodeTestResult(done.command.Result.Blob, &values) != nil || !slices.Equal(values, []string{"left", "2s+3s"}) {
		t.Fatalf("complete = %+v (%v)", done, values)
	}
	// The same leaves authored as one flat group don't match the recorded
	// nesting.
	flat := bindHandler(RegistrationSite{}, func(ctx workflow.Context, _ dw.Unit) ([]string, error) {
		return workflow.Parallel(ctx,
			func(ctx workflow.Context) (string, error) {
				return workflow.CallActivity(ctx, ref, parallelActivityInput{"left"})
			},
			func(ctx workflow.Context) (string, error) { return "", workflow.Sleep(ctx, 2*time.Second) },
			func(ctx workflow.Context) (string, error) { return "", workflow.Sleep(ctx, 3*time.Second) })
	})
	changed, _ := runWorkflowReplay(t.Context(), closed, start, input, flat, replayOptions{})
	var mismatch *ShapeMismatch
	if !errors.As(changed.err, &mismatch) {
		t.Fatalf("flat replay of a nested history = %v", changed.err)
	}
}
