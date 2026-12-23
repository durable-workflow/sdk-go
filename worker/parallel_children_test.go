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

// A group of child workflows is one parallel-children barrier (sdk-go#292).
// Native records each child's start right after its schedule, before the
// next member is scheduled, and its outcomes after the whole group.
func TestParallelChildrenReplayAsOneBarrier(t *testing.T) {
	start := time.Date(2026, 12, 17, 0, 0, 0, 0, time.UTC)
	child := dw.Workflow[item292, string]("fixture.child")
	input, err := avro.Marshal(dw.Unit{})
	if err != nil {
		t.Fatal(err)
	}
	names := []string{"left", "right"}
	event := func(sequence int, kind string, index, runNumber int, fields map[string]any) historyEvent {
		t.Helper()
		member := parallelBarrierMember{parallelPosition: parallelPosition{base: 1, size: 2, index: index}, kind: "child"}
		shell, err := json.Marshal(member.wire())
		if err != nil {
			t.Fatal(err)
		}
		var payload map[string]any
		if err := json.Unmarshal(shell, &payload); err != nil {
			t.Fatal(err)
		}
		name := names[index]
		payload["sequence"], payload["child_call_id"], payload["workflow_link_id"] = index+1, name+"-call", name+"-link"
		payload["child_workflow_instance_id"], payload["child_workflow_run_id"] = name+"-instance", name+"-run"
		payload["child_workflow_type"], payload["child_run_number"] = child.Name(), runNumber
		for key, value := range fields {
			payload[key] = value
		}
		body, err := json.Marshal(payload)
		if err != nil {
			t.Fatal(err)
		}
		return historyEvent{Sequence: sequence, Kind: kind, Recorded: start.Add(time.Duration(sequence-3) * time.Second), Payload: body}
	}
	completed := func(sequence, index int) historyEvent {
		return event(sequence, "ChildRunCompleted", index, 1, map[string]any{
			"child_status": "completed", "closed_reason": "completed",
			"result": avroEnvelope{Codec: "avro", Blob: encodeHistoryValue(t, "child "+names[index])},
		})
	}
	history := bareHistory("StartAccepted", "WorkflowStarted")
	scheduled := append(slices.Clone(history),
		event(3, "ChildWorkflowScheduled", 0, 0, nil), event(4, "ChildRunStarted", 0, 1, nil),
		event(5, "ChildWorkflowScheduled", 1, 0, nil), event(6, "ChildRunStarted", 1, 1, nil))
	oneClosed := append(slices.Clone(scheduled), completed(7, 1))
	closed := append(slices.Clone(oneClosed), completed(8, 0))
	failed := append(slices.Clone(scheduled), event(7, "ChildRunFailed", 1, 1, map[string]any{
		"child_status": "failed", "closed_reason": "failed", "failure_id": "right-failed",
	}))

	handler := bindHandler(RegistrationSite{}, func(ctx workflow.Context, _ dw.Unit) ([]string, error) {
		call := func(name string) func(workflow.Context) (string, error) {
			return func(ctx workflow.Context) (string, error) {
				return workflow.CallChildWorkflow(ctx, child, item292{Name: name})
			}
		}
		return workflow.Parallel(ctx, call("left"), call("right"))
	})
	replay := func(events []historyEvent) replayResult {
		t.Helper()
		result, abandoned := runWorkflowReplay(t.Context(), events, start, input, handler, replayOptions{})
		if abandoned {
			t.Fatal("child group abandoned a branch")
		}
		return result
	}

	opened := replay(history)
	if opened.err != nil || len(opened.prefix) != 2 || opened.command != nil {
		t.Fatalf("open = %+v", opened)
	}
	for index, command := range opened.prefix {
		got, err := command.parallelGroup.barrier(command.Sequence, "child")
		if err != nil || command.Type != "start_child_workflow" || got.kind != "child" || got.index != index ||
			command.parallelGroup.ID != "parallel-children:1:2" {
			t.Fatalf("command %d = %+v (%+v, %v)", index, command, got, err)
		}
	}
	for name, events := range map[string][]historyEvent{"scheduled": scheduled, "one closed": oneClosed} {
		if waiting := replay(events); waiting.err != nil || waiting.command != nil || len(waiting.prefix) != 0 {
			t.Fatalf("%s: replay = %+v", name, waiting)
		}
	}
	done := replay(closed)
	if done.err != nil || done.command == nil || done.command.Type != "complete_workflow" {
		t.Fatalf("complete = %+v", done)
	}
	var values []string
	if err := decodeTestResult(done.command.Result.Blob, &values); err != nil || !slices.Equal(values, []string{"child left", "child right"}) {
		t.Fatalf("values = %v, %v", values, err)
	}
	// All over prepared child futures records the same group.
	all := bindHandler(RegistrationSite{}, func(ctx workflow.Context, _ dw.Unit) ([]string, error) {
		left, err := workflow.PrepareChildWorkflow(child, item292{Name: "left"})
		if err != nil {
			return nil, err
		}
		right, err := workflow.PrepareChildWorkflow(child, item292{Name: "right"})
		if err != nil {
			return nil, err
		}
		return workflow.All(ctx, left, right)
	})
	allDone, _ := runWorkflowReplay(t.Context(), closed, start, input, all, replayOptions{})
	values = nil
	if allDone.err != nil || allDone.command == nil || decodeTestResult(allDone.command.Result.Blob, &values) != nil ||
		!slices.Equal(values, []string{"child left", "child right"}) {
		t.Fatalf("All over child futures = %+v (%v)", allDone, values)
	}
	// A failed child resumes the group at once, before its sibling closes.
	early := replay(failed)
	var cause *dw.ChildWorkflowError
	if !errors.As(early.err, &cause) || cause.FailureID != "right-failed" || !early.workflowReturnedError {
		t.Fatalf("failed member = %+v: %v", early, early.err)
	}
	// The Server decides whether it delivers a cancellation at the group.
	cancelled, _ := runWorkflowReplay(t.Context(), scheduled, start, input, handler,
		replayOptions{cancellation: &cancellationReplay{request: 7, cause: &workflow.CancellationError{RequestID: "cancel-1"}}})
	if want := (cancellationBoundary{Operation: 1, Kind: "parallel", Span: 2}); cancelled.cancellationIntent == nil || *cancelled.cancellationIntent != want {
		t.Fatalf("cancellation at a child group = %v", cancelled.err)
	}
}

type item292 struct {
	Name string `json:"name"`
}
