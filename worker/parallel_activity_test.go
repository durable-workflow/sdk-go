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

type parallelActivityInput struct {
	Name string `json:"name"`
}

func TestParallelActivitiesReplayTheBarrierInAuthoredOrder(t *testing.T) {
	testActivityBarrierReplay(t, false)
}

func TestAllActivityFuturesReplayTheBarrierInAuthoredOrder(t *testing.T) {
	testActivityBarrierReplay(t, true)
}

func testActivityBarrierReplay(t *testing.T, useFutures bool) {
	t.Helper()
	start := time.Date(2026, 12, 8, 0, 0, 0, 0, time.UTC)
	ref := dw.Activity[parallelActivityInput, string]("echo")
	input, err := avro.Marshal(dw.Unit{})
	if err != nil {
		t.Fatal(err)
	}
	left, right := parallelActivityInput{"left"}, parallelActivityInput{"right"}
	calls := 0
	started := make(chan string, 3)
	wantCoroutines := 3
	if useFutures {
		wantCoroutines = 1
	}
	run := func(ctx workflow.Context, _ dw.Unit) ([]string, error) {
		started <- string(currentGoroutineHeader())
		if useFutures {
			first, err := workflow.PrepareActivity(ref, left)
			if err != nil {
				return nil, err
			}
			second, err := workflow.PrepareActivity(ref, right)
			if err != nil {
				return nil, err
			}
			values, err := workflow.All(ctx, first, second, first)
			if err != nil {
				var activity *dw.ActivityError
				if errors.As(err, &activity) {
					for _, future := range []*workflow.Future[string]{first, second} {
						if _, repeated := future.Get(ctx); repeated != err {
							return nil, errors.New("future changed the recorded group failure")
						}
					}
				}
				return nil, err
			}
			if !slices.Equal(values, []string{"left", "right", "left"}) {
				return nil, errors.New("futures returned results out of input order")
			}
			value, err := second.Get(ctx)
			if err != nil || value != values[1] {
				return nil, errors.New("future Get changed its recorded result")
			}
			calls += 2
			return values[:2], nil
		}
		branch := func(in parallelActivityInput) func(workflow.Context) (string, error) {
			return func(ctx workflow.Context) (string, error) {
				started <- string(currentGoroutineHeader())
				value, err := workflow.CallActivity(ctx, ref, in)
				if err == nil {
					calls++
				}
				return value, err
			}
		}
		return workflow.Parallel(ctx, branch(left), branch(right))
	}
	handler := bindHandler(RegistrationSite{}, run)
	history := turnFixtureHistory("StartAccepted", "WorkflowStarted")
	activity := func(sequence int, kind string, index int, fields map[string]any) historyEvent {
		t.Helper()
		member := parallelBarrierMember{parallelPosition: parallelPosition{base: 1, size: 2, index: index}, kind: "activity"}
		shell, err := json.Marshal(member.wire())
		if err != nil {
			t.Fatal(err)
		}
		var payload map[string]any
		if err := json.Unmarshal(shell, &payload); err != nil {
			t.Fatal(err)
		}
		payload["sequence"], payload["activity_type"] = index+1, ref.Name()
		payload["activity_execution_id"] = []string{"left-activity", "right-activity"}[index]
		for key, value := range fields {
			payload[key] = value
		}
		body, err := json.Marshal(payload)
		if err != nil {
			t.Fatal(err)
		}
		return historyEvent{Sequence: sequence, Kind: kind, Recorded: start.Add(time.Duration(sequence-3) * time.Second), Payload: body}
	}
	scheduled := func(sequence, index int, value parallelActivityInput) historyEvent {
		t.Helper()
		blob := encodeHistoryValue(t, []any{value})
		return activity(sequence, "ActivityScheduled", index, map[string]any{
			"activity": map[string]any{"arguments": avroEnvelope{Codec: "avro", Blob: blob}},
		})
	}
	completed := func(sequence, index int, attempt, result string) historyEvent {
		t.Helper()
		return activity(sequence, "ActivityCompleted", index, map[string]any{
			"activity_attempt_id": attempt, "result": avroEnvelope{Codec: "avro", Blob: encodeHistoryValue(t, result)},
		})
	}
	history = append(history, scheduled(3, 0, left), scheduled(4, 1, right),
		activity(5, "ActivityStarted", 0, map[string]any{"activity_attempt_id": "left-1"}),
		activity(6, "ActivityStarted", 1, map[string]any{"activity_attempt_id": "right-1"}),
		activity(7, "ActivityRetryScheduled", 0, map[string]any{"activity_attempt_id": "left-1"}),
		activity(8, "ActivityStarted", 0, map[string]any{"activity_attempt_id": "left-2"}),
		completed(9, 1, "right-1", "right"), completed(10, 0, "left-2", "left"))
	replay := func(events []historyEvent, options replayOptions, want int) replayResult {
		t.Helper()
		calls = 0
		result, abandoned := runWorkflowReplay(t.Context(), events, start, input, handler, options)
		if abandoned {
			t.Fatal("activity group abandoned a branch")
		}
		assertReplayCoroutinesStopped(t, started, want)
		return result
	}
	opened := replay(history[:2], replayOptions{}, wantCoroutines)
	if opened.err != nil || opened.command != nil || len(opened.prefix) != 2 || calls != 0 {
		t.Fatalf("activity group was not opened atomically: %+v", opened)
	}
	for index, command := range opened.prefix {
		member, err := command.parallelGroup.barrier(command.Sequence, "activity")
		if err != nil || command.Type != "schedule_activity" || member.base != 1 || member.index != index || member.size != 2 {
			t.Fatalf("wrong activity group command: %+v, %v", command, err)
		}
	}
	right.Name = "changed"
	var changed *ShapeMismatch
	if result := replay(history, replayOptions{}, wantCoroutines); !errors.As(result.err, &changed) || changed.Sequence != 2 || changed.Reason != "activity_identity_mismatch" {
		t.Fatalf("activity group replayed with another argument: %+v", result)
	}
	right.Name = "right"
	for _, cut := range []int{4, 7, 9} {
		if pending := replay(history[:cut], replayOptions{}, wantCoroutines); pending.err != nil || pending.command != nil || len(pending.prefix) != 0 || calls != 0 {
			t.Fatalf("group woke at history cut %d: %+v", cut, pending)
		}
	}
	closed := 4
	turn := workflowTaskTurn{Sequence: 2, HistoryStart: 10}
	plan := replayTurnPlan{
		projection: workflowTurnProjection{Turns: []workflowTaskTurn{{Sequence: 1, HistoryStart: 2, HistoryEnd: &closed}, turn}},
		current:    &turn, pending: &workflowTaskTurnInput{HistorySequence: 10, TurnSequence: 2},
	}
	for _, options := range []replayOptions{{}, {turnPlan: &plan}} {
		result := replay(history, options, wantCoroutines)
		if result.err != nil || calls != 2 || !result.observation.Now().Equal(history[9].Recorded) {
			t.Fatalf("group did not wake at the final success: %+v", result)
		}
		checkParallelResult(t, result)
	}
	plan.pending.HistorySequence = 9
	if premature := replay(history, replayOptions{turnPlan: &plan}, 0); premature.err == nil || premature.command != nil || calls != 0 {
		t.Fatalf("group accepted an early completion as its applying input: %+v", premature)
	}
	plan.pending = nil
	turn.HistoryStart = 9
	plan.projection.Turns[1] = turn
	if early := replay(history[:9], replayOptions{turnPlan: &plan}, wantCoroutines); early.err != nil || early.command != nil || calls != 0 {
		t.Fatalf("legacy claim applied a result before its barrier opened: %+v", early)
	}
	turn.HistoryStart = 10
	plan.projection.Turns[1] = turn
	checkParallelResult(t, replay(history, replayOptions{turnPlan: &plan}, wantCoroutines))
	marked := slices.Clone(history)
	var payload map[string]any
	if err := json.Unmarshal(marked[2].Payload, &payload); err != nil {
		t.Fatal(err)
	}
	payload["grouped_workflow_turn_inputs_required"] = true
	marked[2].Payload, err = json.Marshal(payload)
	if err != nil {
		t.Fatal(err)
	}
	if unbound := replay(marked, replayOptions{turnPlan: &plan}, wantCoroutines); unbound.err != nil || unbound.command != nil || calls != 0 {
		t.Fatalf("marked group accepted an implicit legacy application: %+v", unbound)
	}
	end := len(history) + 1
	plan.current, plan.pending = nil, nil
	plan.projection.Turns[1].HistoryEnd = &end
	plan.projection.Inputs = []workflowTaskTurnInput{{HistorySequence: 10, TurnSequence: 2}}
	terminal := historyEvent{Sequence: end, Kind: "WorkflowCompleted", Payload: json.RawMessage("{}")}
	checkParallelResult(t, replay(append(slices.Clone(history), terminal), replayOptions{turnPlan: &plan, offline: true}, wantCoroutines))
	plan.projection.Inputs = nil
	checkParallelResult(t, replay(append(slices.Clone(history), terminal), replayOptions{turnPlan: &plan, offline: true}, wantCoroutines))

	failure := activity(7, "ActivityFailed", 1, map[string]any{
		"activity_attempt_id": "right-1", "failure_id": "right-failed", "exception_type": "fixture.failure",
		"message": "recorded terminal failure",
	})
	failed := append(slices.Clone(history[:6]), failure, completed(8, 0, "left-1", "late left"))
	turn.HistoryStart = 7
	plan = replayTurnPlan{
		projection: workflowTurnProjection{Turns: []workflowTaskTurn{{Sequence: 1, HistoryStart: 2, HistoryEnd: &closed}, turn}},
		current:    &turn, pending: &workflowTaskTurnInput{HistorySequence: 7, TurnSequence: 2},
	}
	for _, options := range []replayOptions{{}, {turnPlan: &plan}} {
		got := replay(failed, options, wantCoroutines)
		var cause *dw.ActivityError
		if !errors.As(got.err, &cause) || cause.FailureID != "right-failed" ||
			got.command != nil || calls != 0 || !got.workflowReturnedError || !got.observation.Now().Equal(failure.Recorded) {
			t.Fatalf("first failure did not unwind both callbacks at its original clock: %v, result %+v", got.err, got)
		}
	}
	cleanup := activity(8, "ActivityCancelled", 0, map[string]any{
		"activity_attempt_id": "left-1", "cancellation_reason": "run_closed",
	})
	closedGroup := append(slices.Clone(failed[:7]), cleanup)
	if live := replay(closedGroup, replayOptions{}, 0); live.err == nil || live.workflowReturnedError {
		t.Fatalf("run-close cleanup was accepted as a live activity outcome: %+v", live)
	}
	terminal = historyEvent{Sequence: 9, Kind: "WorkflowFailed", Payload: json.RawMessage("{}")}
	plan.current, plan.pending = nil, nil
	plan.projection.Turns[1].HistoryEnd = &terminal.Sequence
	got := replay(append(closedGroup, terminal), replayOptions{turnPlan: &plan, offline: true, closingTask: "closing-task"}, wantCoroutines)
	var cause *dw.ActivityError
	if !errors.As(got.err, &cause) || cause.FailureID != "right-failed" || calls != 0 || !got.workflowReturnedError {
		t.Fatalf("run-close cleanup changed the recorded activity failure: %v", got.err)
	}

	catcher := bindHandler(RegistrationSite{}, func(ctx workflow.Context, unit dw.Unit) ([]string, error) {
		value, err := run(ctx, unit)
		var failed *dw.ActivityError
		if errors.As(err, &failed) && failed.FailureID == "right-failed" {
			return []string{"caught"}, nil
		}
		return value, err
	})
	terminal = historyEvent{Sequence: 9, Kind: "WorkflowCompleted", Payload: json.RawMessage(`{}`), TaskID: json.RawMessage(`"closing-task"`)}
	plan.projection.Turns[1].HistoryEnd = &terminal.Sequence
	for _, test := range []struct {
		events  []historyEvent
		options replayOptions
	}{
		{closedGroup, replayOptions{offline: true, closingTask: "closing-task"}},
		{append(slices.Clone(closedGroup), terminal), replayOptions{offline: true, turnPlan: &plan}},
	} {
		result, abandoned := runWorkflowReplay(t.Context(), test.events, start, input, catcher, test.options)
		if abandoned || result.err != nil || result.command == nil || result.command.Type != "complete_workflow" ||
			result.command.Result == nil || result.command.Result.Blob != encodeHistoryValue(t, []string{"caught"}) {
			t.Fatalf("completed run lost its caught activity failure: %+v", result)
		}
		assertReplayCoroutinesStopped(t, started, wantCoroutines)
	}
	wrongCleanup := activity(8, "ActivityCancelled", 0, map[string]any{
		"activity_attempt_id": "unrelated-attempt", "cancellation_reason": "run_closed",
	})
	invalid := append(slices.Clone(failed[:7]), wrongCleanup)
	result, _ := runWorkflowReplay(t.Context(), invalid, start, input, catcher, replayOptions{offline: true, closingTask: "closing-task"})
	if result.err == nil || result.command != nil {
		t.Fatalf("close cleanup accepted an unrelated activity attempt: %+v", result)
	}
	assertReplayCoroutinesStopped(t, started, 0)
}
