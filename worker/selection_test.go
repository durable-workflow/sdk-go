package worker

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/workflow"
)

type selectionInput struct {
	Name string `json:"name"`
}

func TestSelectUsesRecordedWinnerAndCancelsExactLoser(t *testing.T) {
	for _, winner := range []string{"timer", "activity", "failure"} {
		t.Run(winner, func(t *testing.T) {
			ref := dw.Activity[selectionInput, string]("echo")
			in := selectionInput{Name: "selected"}
			start := time.Date(2026, 12, 8, 0, 0, 0, 0, time.UTC)
			input, err := avro.Marshal(dw.Unit{})
			if err != nil {
				t.Fatal(err)
			}
			var finished bool
			started := make(chan string, 1)
			requestCancellation := true
			waitAfterCancellation := false
			handler := bindHandler(RegistrationSite{}, func(ctx workflow.Context, _ dw.Unit) (string, error) {
				started <- string(currentGoroutineHeader())
				activity, err := workflow.PrepareActivity(ref, in)
				if err != nil {
					return "", err
				}
				timer := workflow.PrepareTimer(time.Second)
				selection, err := workflow.Select(ctx, activity, timer)
				if err != nil {
					return "", err
				}
				finished = true
				if requestCancellation {
					if err := selection.CancelLosers(); err != nil {
						return "", err
					}
					if err := selection.CancelLosers(); err != nil {
						return "", err
					}
				}
				if waitAfterCancellation {
					return "", workflow.Sleep(ctx, time.Second)
				}
				value, err := activity.Get(ctx)
				if selection.Index() == 1 && errors.Is(err, workflow.ErrSelectionLost) {
					if _, err := timer.Get(ctx); err != nil {
						return "", err
					}
					return "timer", nil
				}
				if _, err := timer.Get(ctx); selection.Index() != 0 || !errors.Is(err, workflow.ErrSelectionLost) {
					return "", errors.New("the losing timer did not report its lost selection")
				}
				var activityError *dw.ActivityError
				if errors.As(err, &activityError) && activityError.FailureID == "activity-failure" {
					return "failure", nil
				}
				return value, err
			})
			replay := func(history []historyEvent, options replayOptions) replayResult {
				t.Helper()
				finished = false
				result, abandoned := runWorkflowReplay(t.Context(), history, start, input, handler, options)
				if abandoned {
					t.Fatal("selection abandoned its workflow coroutine")
				}
				assertReplayCoroutinesStopped(t, started, 1)
				return result
			}
			initial := turnFixtureHistory("StartAccepted", "WorkflowStarted")
			if refused := replay(initial, replayOptions{}); refused.err == nil || len(refused.prefix) != 0 {
				t.Fatalf("selection authored against a server without the capability: %+v", refused)
			}
			options := replayOptions{timerSelection: true}
			opened := replay(initial, options)
			if opened.err != nil || opened.command != nil || len(opened.prefix) != 2 || finished {
				t.Fatalf("selection did not submit both members together: %+v", opened)
			}
			history := slices.Clone(initial)
			add := func(kind string, metadata any, fields map[string]any) historyEvent {
				t.Helper()
				body, err := json.Marshal(metadata)
				if err != nil {
					t.Fatal(err)
				}
				var payload map[string]any
				if err := json.Unmarshal(body, &payload); err != nil {
					t.Fatal(err)
				}
				for key, value := range fields {
					payload[key] = value
				}
				body, err = json.Marshal(payload)
				if err != nil {
					t.Fatal(err)
				}
				sequence := len(history) + 1
				event := historyEvent{
					ID: fmt.Sprintf("event-%d", sequence), Kind: kind, Sequence: sequence,
					Recorded: start.Add(time.Duration(sequence-3) * time.Second), Payload: body,
				}
				history = append(history, event)
				return event
			}
			activity, timer := opened.prefix[0], opened.prefix[1]
			if activity.Type != "schedule_activity" || timer.Type != "start_timer" {
				t.Fatalf("wrong selection commands: %+v", opened.prefix)
			}
			for index, command := range opened.prefix {
				encoded, err := json.Marshal(command)
				if err != nil {
					t.Fatal(err)
				}
				var decoded stepEvent
				if err := json.Unmarshal(encoded, &decoded); err != nil {
					t.Fatal(err)
				}
				kind := []string{"activity", "timer"}[index]
				member, err := decoded.parallelGroup.selection(index+1, kind)
				if err != nil || member.kind != kind || member.base != 1 {
					t.Fatalf("selection command metadata for %s: %s, %v", kind, encoded, err)
				}
			}
			activityFields := func(extra map[string]any) map[string]any {
				extra["activity_execution_id"], extra["activity_type"], extra["sequence"] = "activity-id", "echo", 1
				return extra
			}
			timerFields := map[string]any{"timer_id": "timer-id", "delay_seconds": 1, "sequence": 2}
			add("ActivityScheduled", activity.parallelGroup, activityFields(map[string]any{
				"activity": map[string]any{"arguments": activity.Arguments},
			}))
			add("TimerScheduled", timer.parallelGroup, timerFields)
			if waiting := replay(history, options); waiting.err != nil || waiting.command != nil || finished {
				t.Fatalf("selection woke before a winner was recorded: %+v", waiting)
			}
			in.Name = "changed"
			var changed *ShapeMismatch
			if result := replay(history, options); !errors.As(result.err, &changed) || changed.Sequence != 1 || changed.Reason != "activity_identity_mismatch" {
				t.Fatalf("selection replayed with another activity argument: %+v", result)
			}
			in.Name = "selected"
			winnerIndex := 0
			winnerReceipt := selectionMember{base: 1, size: 2, index: 0, memberBase: 1, memberSize: 1, key: `"activity"`, kind: "activity"}.cancellation("activity-id")
			var terminal historyEvent
			if winner == "timer" {
				winnerIndex = 1
				winnerReceipt = selectionMember{base: 1, size: 2, index: 1, member: 1, memberBase: 2, memberSize: 1, key: `"timer"`, kind: "timer"}.cancellation("timer-id")
				terminal = add("TimerFired", timer.parallelGroup, timerFields)
			} else {
				add("ActivityStarted", activity.parallelGroup, activityFields(map[string]any{"activity_attempt_id": "attempt-1"}))
				if winner == "failure" {
					terminal = add("ActivityFailed", activity.parallelGroup, activityFields(map[string]any{
						"activity_attempt_id": "attempt-1", "failure_id": "activity-failure",
						"exception_type": "fixture.failure", "message": "the activity failed",
					}))
				} else {
					terminal = add("ActivityCompleted", activity.parallelGroup, activityFields(map[string]any{
						"activity_attempt_id": "attempt-1", "result": avroEnvelope{Codec: "avro", Blob: encodeHistoryValue(t, "activity")},
					}))
				}
			}
			marker := selectionWinner{
				selectionReceipt: *winnerReceipt, GroupBase: 1, GroupSize: 2, Outcome: "completed",
				EventID: terminal.ID, EventType: terminal.Kind,
			}
			if winner == "failure" {
				marker.Outcome = "failed"
			}
			wake := add("SelectionResolved", marker, nil)
			for _, plan := range []*replayTurnPlan{nil, selectionTurnPlan(wake.Sequence, 0)} {
				result := replay(history, replayOptions{timerSelection: true, turnPlan: plan})
				if result.err != nil || !finished || len(result.prefix) != 1 || result.command == nil ||
					result.command.Type != "complete_workflow" || result.command.Result.Blob != encodeHistoryValue(t, winner) {
					t.Fatalf("selection did not resume its %s winner: %+v", winner, result)
				}
				cancel := result.prefix[0]
				if cancel.Type != cancelSelectionCommand || cancel.selectionReceipt == nil ||
					*cancel.SelectionIndex != 1-winnerIndex || cancel.SelectionIdentity == winnerReceipt.SelectionIdentity ||
					!result.observation.Now().Equal(terminal.Recorded) {
					t.Fatalf("selection did not target the original loser: %+v", cancel)
				}
				wire, err := json.Marshal(cancel)
				if err != nil {
					t.Fatal(err)
				}
				var receipt selectionReceipt
				if err := json.Unmarshal(wire, &receipt); err != nil || receipt.SelectionIdentity != cancel.SelectionIdentity {
					t.Fatalf("losing identity was not serialized: %s, %v", wire, err)
				}
			}
			waitAfterCancellation = true
			next := replay(history, options)
			if next.err != nil || len(next.prefix) != 1 || next.command == nil ||
				next.command.Type != "start_timer" || next.command.Sequence != 3 {
				t.Fatalf("loser cancellation consumed a new physical sequence: %+v", next)
			}
			waitAfterCancellation = false
			loserReceipt := selectionMember{base: 1, size: 2, index: 1, member: 1, memberBase: 2, memberSize: 1, key: `"timer"`, kind: "timer"}.cancellation("timer-id")
			if winner == "timer" {
				loserReceipt = selectionMember{base: 1, size: 2, index: 0, memberBase: 1, memberSize: 1, key: `"activity"`, kind: "activity"}.cancellation("activity-id")
				add("ActivityCancelled", activity.parallelGroup, activityFields(map[string]any{}))
			} else {
				add("TimerCancelled", timer.parallelGroup, timerFields)
			}
			add("SelectionOperationCancelled", loserReceipt, nil)
			closed := add("WorkflowCompleted", struct{}{}, nil)
			for _, plan := range []*replayTurnPlan{nil, selectionTurnPlan(wake.Sequence, closed.Sequence)} {
				events := history
				if plan == nil {
					events = history[:len(history)-1]
				}
				result := replay(events, replayOptions{offline: true, turnPlan: plan})
				if result.err != nil || !finished || len(result.prefix) != 0 || result.command == nil ||
					result.command.Result.Blob != encodeHistoryValue(t, winner) {
					t.Fatalf("offline replay moved the winner or repeated cancellation: %+v", result)
				}
			}
			requestCancellation = false
			if dropped := replay(history[:len(history)-1], replayOptions{offline: true}); dropped.err == nil {
				t.Fatal("dropping a recorded cancellation passed replay")
			}
			// The Server also settles a loser when the workflow closes without
			// explicitly cancelling it. That stop has no selection receipt.
			cleaned := slices.Clone(history[:len(history)-2])
			stop := &cleaned[len(cleaned)-1]
			stop.TaskID = json.RawMessage(`"closing-task"`)
			if stop.Kind == "ActivityCancelled" {
				var payload map[string]any
				if err := json.Unmarshal(stop.Payload, &payload); err != nil {
					t.Fatal(err)
				}
				payload["cancellation_reason"] = "run_closed"
				body, err := json.Marshal(payload)
				if err != nil {
					t.Fatal(err)
				}
				stop.Payload = body
			}
			closed.TaskID = stop.TaskID
			closed.Sequence--
			for _, plan := range []*replayTurnPlan{nil, selectionTurnPlan(wake.Sequence, closed.Sequence)} {
				events := cleaned
				if plan != nil {
					events = append(cleaned, closed)
				}
				result := replay(events, replayOptions{offline: true, turnPlan: plan, closingTask: "closing-task"})
				if result.err != nil || !finished || len(result.prefix) != 0 || result.command == nil ||
					result.command.Result.Blob != encodeHistoryValue(t, winner) {
					t.Fatalf("run close cleanup changed the selection winner: %+v", result)
				}
			}

			// Both operations can resolve before the worker resumes. Equal
			// timestamps still leave the recorded history sequence decisive.
			history = slices.Clone(history[:wake.Sequence])
			if winner == "timer" {
				add("ActivityStarted", activity.parallelGroup, activityFields(map[string]any{"activity_attempt_id": "attempt-1"}))
				add("ActivityCompleted", activity.parallelGroup, activityFields(map[string]any{
					"activity_attempt_id": "attempt-1", "result": avroEnvelope{Codec: "avro", Blob: encodeHistoryValue(t, "activity")},
				}))
			} else {
				add("TimerFired", timer.parallelGroup, timerFields)
			}
			for index := terminal.Sequence; index < len(history); index++ {
				history[index].Recorded = terminal.Recorded
			}
			for _, plan := range []*replayTurnPlan{nil, selectionTurnPlan(len(history), 0)} {
				result := replay(history, replayOptions{timerSelection: true, turnPlan: plan})
				if result.err != nil || !finished || len(result.prefix) != 0 || result.command == nil ||
					result.command.Type != "complete_workflow" || result.command.Result.Blob != encodeHistoryValue(t, winner) ||
					!result.observation.Now().Equal(terminal.Recorded) {
					t.Fatalf("equal timestamps changed the recorded %s winner: %+v", winner, result)
				}
			}
		})
	}
}

func selectionTurnPlan(cut, end int) *replayTurnPlan {
	firstEnd := 4
	last := workflowTaskTurn{Sequence: 2, HistoryStart: cut}
	plan := &replayTurnPlan{current: &last}
	if end != 0 {
		last.HistoryEnd, plan.current = &end, nil
	}
	plan.projection.Turns = []workflowTaskTurn{{Sequence: 1, HistoryStart: 2, HistoryEnd: &firstEnd}, last}
	return plan
}
