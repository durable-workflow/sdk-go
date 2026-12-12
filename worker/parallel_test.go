package worker

import (
	"encoding/json"
	"errors"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/workflow"
)

func parallelTimerEvent(t *testing.T, sequence int, kind, id string, member parallelPosition, delay int64, recorded time.Time) historyEvent {
	t.Helper()
	payload, err := json.Marshal(struct {
		parallelGroup
		Sequence int    `json:"sequence"`
		TimerID  string `json:"timer_id"`
		Delay    int64  `json:"delay_seconds"`
	}{(parallelBarrierMember{parallelPosition: member, kind: "timer"}).wire(), member.base + member.index, id, delay})
	if err != nil {
		t.Fatal(err)
	}
	return historyEvent{Kind: kind, Sequence: sequence, Payload: payload, Recorded: recorded}
}

func TestParallelTimersScheduleAndReplayInAuthoredOrder(t *testing.T) {
	start := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)
	left := parallelPosition{base: 1, size: 2, index: 0}
	right := parallelPosition{base: 1, size: 2, index: 1}
	initial := []historyEvent{{Kind: "StartAccepted", Sequence: 1}, {Kind: "WorkflowStarted", Sequence: 2}}
	scheduled := append(slices.Clone(initial),
		parallelTimerEvent(t, 3, "TimerScheduled", "left", left, 4, start),
		parallelTimerEvent(t, 4, "TimerScheduled", "right", right, 2, start),
	)
	firstFire := append(slices.Clone(scheduled), parallelTimerEvent(t, 5, "TimerFired", "right", right, 2, start.Add(2*time.Second)))
	complete := append(slices.Clone(firstFire), parallelTimerEvent(t, 6, "TimerFired", "left", left, 4, start.Add(4*time.Second)))
	input, err := avro.Marshal(dw.Unit{})
	if err != nil {
		t.Fatal(err)
	}

	for _, test := range []struct {
		name     string
		history  []historyEvent
		commands int
		finished bool
	}{
		{name: "schedule both members", history: initial, commands: 2},
		{name: "wait before any receipt", history: scheduled},
		{name: "wait after the second member fires first", history: firstFire},
		{name: "replay both receipts", history: complete, finished: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			type scopeKey struct{}
			started := make(chan string, 3)
			var active atomic.Int32
			var order []string
			makeBranch := func(name string, delay time.Duration) func(workflow.Context) (string, error) {
				return func(ctx workflow.Context) (string, error) {
					started <- string(currentGoroutineHeader())
					active.Add(1)
					defer active.Add(-1)
					if ctx.Value(scopeKey{}) != "inherited" {
						return "", errors.New("lost parent context")
					}
					order = append(order, "start "+name)
					if err := workflow.Sleep(ctx, delay); err != nil {
						return "", err
					}
					if !ctx.Now().Equal(start.Add(4 * time.Second)) {
						return "", errors.New("branch did not resume at the barrier clock")
					}
					order = append(order, "finish "+name)
					return name, nil
				}
			}
			handler := bindHandler(RegistrationSite{}, func(ctx workflow.Context, _ dw.Unit) ([]string, error) {
				started <- string(currentGoroutineHeader())
				ctx = workflow.WithValue(ctx, scopeKey{}, "inherited")
				return workflow.Parallel(ctx, makeBranch("left", 4*time.Second), makeBranch("right", 2*time.Second))
			})
			result, abandoned := runWorkflowReplay(t.Context(), test.history, start, input, handler, replayOptions{offline: test.finished})
			if abandoned || result.err != nil || active.Load() != 0 || len(result.prefix) != test.commands {
				t.Fatalf("replay = %+v, abandoned = %t, active branches = %d", result, abandoned, active.Load())
			}
			for position, command := range result.prefix {
				want := []parallelPosition{left, right}[position]
				got, err := command.parallelGroup.barrier(command.Sequence, "timer")
				if err != nil || command.Type != "start_timer" || got.parallelPosition != want {
					t.Fatalf("command %d = %+v, %v", position, command, err)
				}
			}
			wantOrder := []string{"start left", "start right"}
			if test.finished {
				wantOrder = append(wantOrder, "finish left", "finish right")
				var resultValues []string
				if result.command == nil || result.command.Type != "complete_workflow" || result.command.Result == nil {
					t.Fatalf("missing workflow completion: %+v", result)
				}
				if err := decodeTestResult(result.command.Result.Blob, &resultValues); err != nil || !slices.Equal(resultValues, []string{"left", "right"}) {
					t.Fatalf("workflow values = %v, %v", resultValues, err)
				}
			} else if result.command != nil {
				t.Fatalf("parallel workflow completed before the barrier: %+v", result.command)
			}
			if !slices.Equal(order, wantOrder) {
				t.Fatalf("branch order = %v, want %v", order, wantOrder)
			}
			assertReplayCoroutinesStopped(t, started, 3)
		})
	}
}

func TestParallelTimerHistoryKeepsItsGroupIdentity(t *testing.T) {
	start := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)
	first := parallelPosition{base: 1, size: 2, index: 0}
	second := parallelPosition{base: 1, size: 2, index: 1}
	history := []historyEvent{
		{Kind: "StartAccepted", Sequence: 1}, {Kind: "WorkflowStarted", Sequence: 2},
		parallelTimerEvent(t, 3, "TimerScheduled", "timer-a", first, 2, start),
		parallelTimerEvent(t, 4, "TimerScheduled", "timer-b", second, 2, start),
		parallelTimerEvent(t, 5, "TimerFired", "timer-a", first, 2, start.Add(2*time.Second)),
	}
	for _, test := range []struct {
		name    string
		history []historyEvent
	}{
		{name: "truncated atomic schedule", history: history[:3]},
		{name: "duplicate resolution", history: append(slices.Clone(history),
			parallelTimerEvent(t, 6, "TimerFired", "timer-a", first, 2, start.Add(3*time.Second)))},
		{name: "receipt for another member", history: append(slices.Clone(history),
			parallelTimerEvent(t, 6, "TimerFired", "timer-a", second, 2, start.Add(3*time.Second)))},
		{name: "unrelated schedule before barrier", history: append(slices.Clone(history),
			timerEvent(6, "TimerScheduled", 3, "early", 2, start.Add(3*time.Second)))},
	} {
		t.Run(test.name, func(t *testing.T) {
			if _, err := collectWorkflowSteps(t.Context(), test.history, replayOptions{}); err == nil {
				t.Fatal("accepted invalid parallel timer history")
			}
		})
	}

	input, err := avro.Marshal(dw.Unit{})
	if err != nil {
		t.Fatal(err)
	}
	sequential := bindHandler(RegistrationSite{}, func(ctx workflow.Context, _ dw.Unit) (dw.Unit, error) {
		return dw.Unit{}, workflow.Sleep(ctx, 2*time.Second)
	})
	result, abandoned := runWorkflowReplay(t.Context(), history, start, input, sequential, replayOptions{})
	var mismatch *ShapeMismatch
	if abandoned || !errors.As(result.err, &mismatch) || mismatch.Recorded != "parallel timers" {
		t.Fatalf("sequential timer consumed a group member: %+v", result)
	}
}

func TestTrackedParallelTimerBarrierUsesItsFinalFiring(t *testing.T) {
	start := time.Date(2026, 12, 8, 0, 0, 0, 0, time.UTC)
	left := parallelPosition{base: 1, size: 2, index: 0}
	right := parallelPosition{base: 1, size: 2, index: 1}
	history := []historyEvent{
		{Kind: "StartAccepted", Sequence: 1}, {Kind: "WorkflowStarted", Sequence: 2},
		parallelTimerEvent(t, 3, "TimerScheduled", "left", left, 3, start),
		parallelTimerEvent(t, 4, "TimerScheduled", "right", right, 1, start),
		parallelTimerEvent(t, 5, "TimerFired", "right", right, 1, start.Add(time.Second)),
		parallelTimerEvent(t, 6, "TimerFired", "left", left, 3, start.Add(3*time.Second)),
	}
	input, err := avro.Marshal(dw.Unit{})
	if err != nil {
		t.Fatal(err)
	}
	groupScheduled := 4
	first := workflowTaskTurn{Sequence: 1, HistoryStart: 2, HistoryEnd: &groupScheduled}
	tail := workflowTaskTurn{Sequence: 2, HistoryStart: 6}
	handler := bindHandler(RegistrationSite{}, func(ctx workflow.Context, _ dw.Unit) ([]string, error) {
		return workflow.Parallel(ctx, func(branch workflow.Context) (string, error) {
			return "left", workflow.Sleep(branch, 3*time.Second)
		}, func(branch workflow.Context) (string, error) {
			return "right", workflow.Sleep(branch, time.Second)
		})
	})
	plan := replayTurnPlan{projection: workflowTurnProjection{Turns: []workflowTaskTurn{first}}, readOnly: true}
	result, abandoned := runWorkflowReplay(t.Context(), history, start, input, handler, replayOptions{offline: true, turnPlan: &plan})
	if abandoned || result.err != nil || result.command != nil || !result.observation.Now().Equal(start) {
		t.Fatalf("read-only replay observed unapplied timers: %+v", result)
	}
	plan = replayTurnPlan{
		projection: workflowTurnProjection{Turns: []workflowTaskTurn{first, tail}},
		current:    &tail,
		pending:    &workflowTaskTurnInput{TurnSequence: tail.Sequence, HistorySequence: 6},
	}
	result, abandoned = runWorkflowReplay(t.Context(), history, start, input, handler, replayOptions{turnPlan: &plan})
	if abandoned || result.err != nil || !result.observation.Now().Equal(start.Add(3*time.Second)) {
		t.Fatalf("recorded barrier did not resume at its final firing: %+v", result)
	}
	checkParallelResult(t, result)

	plan.pending.HistorySequence = 5
	result, _ = runWorkflowReplay(t.Context(), history, start, input, handler, replayOptions{turnPlan: &plan})
	if result.err == nil {
		t.Fatal("accepted an early timer firing as the barrier's pending input")
	}
}

func TestParallelBranchPanicJoinsParkedBranches(t *testing.T) {
	input, err := avro.Marshal(dw.Unit{})
	if err != nil {
		t.Fatal(err)
	}
	const repeats = 32
	started := make(chan string, 3*repeats)
	var active atomic.Int32
	handler := bindHandler(RegistrationSite{}, func(ctx workflow.Context, _ dw.Unit) ([]dw.Unit, error) {
		started <- string(currentGoroutineHeader())
		return workflow.Parallel(ctx, func(branch workflow.Context) (dw.Unit, error) {
			started <- string(currentGoroutineHeader())
			active.Add(1)
			defer active.Add(-1)
			return dw.Unit{}, workflow.Sleep(branch, time.Second)
		}, func(workflow.Context) (dw.Unit, error) {
			started <- string(currentGoroutineHeader())
			panic("branch panic")
		})
	})
	for range repeats {
		result, abandoned := runWorkflowReplay(t.Context(), []historyEvent{
			{Kind: "StartAccepted", Sequence: 1}, {Kind: "WorkflowStarted", Sequence: 2},
		}, time.Unix(100, 0), input, handler, replayOptions{})
		var panicError *workflowPanicError
		if abandoned || !errors.As(result.err, &panicError) || panicError.value != "branch panic" ||
			active.Load() != 0 || len(result.prefix) != 0 {
			t.Fatalf("panic failed to unwind the entire group: %+v, active = %d", result, active.Load())
		}
	}
	assertReplayCoroutinesStopped(t, started, 3*repeats)
}

func TestParallelBranchCannotUseTheParentCommandContext(t *testing.T) {
	input, err := avro.Marshal(dw.Unit{})
	if err != nil {
		t.Fatal(err)
	}
	handler := bindHandler(RegistrationSite{}, func(ctx workflow.Context, _ dw.Unit) ([]dw.Unit, error) {
		return workflow.Parallel(ctx, func(branch workflow.Context) (dw.Unit, error) {
			_ = workflow.Sleep(ctx, time.Second)
			return dw.Unit{}, workflow.Sleep(branch, time.Second)
		})
	})
	result, abandoned := runWorkflowReplay(t.Context(), []historyEvent{
		{Kind: "StartAccepted", Sequence: 1}, {Kind: "WorkflowStarted", Sequence: 2},
	}, time.Unix(100, 0), input, handler, replayOptions{})
	if abandoned || result.command != nil || len(result.prefix) != 0 || result.err == nil {
		t.Fatalf("a branch sent a command through the parent context: %+v", result)
	}
}

func TestTimerFuturesReplayAsATimerGroup(t *testing.T) {
	start := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)
	left := parallelPosition{base: 1, size: 2, index: 0}
	right := parallelPosition{base: 1, size: 2, index: 1}
	initial := []historyEvent{{Kind: "StartAccepted", Sequence: 1}, {Kind: "WorkflowStarted", Sequence: 2}}
	complete := append(slices.Clone(initial),
		parallelTimerEvent(t, 3, "TimerScheduled", "left", left, 4, start),
		parallelTimerEvent(t, 4, "TimerScheduled", "right", right, 2, start),
		parallelTimerEvent(t, 5, "TimerFired", "right", right, 2, start.Add(2*time.Second)),
		parallelTimerEvent(t, 6, "TimerFired", "left", left, 4, start.Add(4*time.Second)),
	)
	input, err := avro.Marshal(dw.Unit{})
	if err != nil {
		t.Fatal(err)
	}
	handler := bindHandler(RegistrationSite{}, func(ctx workflow.Context, _ dw.Unit) (string, error) {
		first, second := workflow.PrepareTimer(4*time.Second), workflow.PrepareTimer(2*time.Second)
		if _, err := workflow.All(ctx, first, second, first); err != nil {
			return "", err
		}
		if _, err := first.Get(ctx); err != nil {
			return "", err
		}
		if _, err := workflow.Select(ctx, second, first); err == nil {
			return "", errors.New("selection accepted two settled timers")
		}
		return ctx.Now().Format(time.RFC3339), nil
	})
	scheduled, abandoned := runWorkflowReplay(t.Context(), initial, start, input, handler, replayOptions{})
	if abandoned || scheduled.err != nil || len(scheduled.prefix) != 2 {
		t.Fatalf("timer futures did not schedule one group: %+v", scheduled)
	}
	for position, command := range scheduled.prefix {
		got, err := command.parallelGroup.barrier(command.Sequence, "timer")
		if err != nil || command.Type != "start_timer" || got.parallelPosition != []parallelPosition{left, right}[position] {
			t.Fatalf("command %d = %+v, %v", position, command, err)
		}
	}
	finished, abandoned := runWorkflowReplay(t.Context(), complete, start, input, handler, replayOptions{offline: true})
	var value string
	if abandoned || finished.err != nil || finished.command == nil || finished.command.Type != "complete_workflow" ||
		decodeTestResult(finished.command.Result.Blob, &value) != nil || value != start.Add(4*time.Second).Format(time.RFC3339) {
		t.Fatalf("timer futures did not replay: %+v", finished)
	}
}
