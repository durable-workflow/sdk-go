package main

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"go.durable-workflow.com/sdk/worker"
	"go.durable-workflow.com/sdk/workflow"
)

const (
	parallelTimerResult = "slow,fast"
	slowTimerDelay      = 5 * time.Second
	fastTimerDelay      = time.Second
)

func parallelTimerHandler(ctx workflow.Context, _ input) (string, error) {
	results, err := workflow.Parallel(ctx, func(branch workflow.Context) (string, error) {
		return "slow", workflow.Sleep(branch, slowTimerDelay)
	}, func(branch workflow.Context) (string, error) {
		return "fast", workflow.Sleep(branch, fastTimerDelay)
	})
	if err != nil {
		return "", err
	}
	return strings.Join(results, ","), nil
}

func writeParallelTimer(ctx context.Context, registration *worker.Registration, endpoint, token, path string, selected checkpoint, tracked bool) error {
	wire, export, err := waitForHistoryEvent(ctx, endpoint, token, selected, tracked, "TimerFired")
	if err != nil {
		return err
	}
	selected.Sequence, err = checkParallelTimerHistory(export, tracked, false)
	if err != nil {
		return err
	}
	worked, err := registration.RunOneWorkflow(ctx)
	if err != nil {
		return err
	}
	if worked {
		return errors.New("one fired timer woke the workflow before the barrier was ready")
	}
	if err := writeHistoryPrefix(path, wire); err != nil {
		return err
	}
	return saveCheckpoint(path, selected)
}

func verifyParallelTimer(path string, selected checkpoint, wire []byte, export history, tracked bool) error {
	firstFire, err := checkParallelTimerHistory(export, tracked, true)
	if err != nil {
		return err
	}
	if firstFire != selected.Sequence {
		return errors.New("the first timer firing moved during the worker handoff")
	}
	return verifyHistoryPrefix(path, wire)
}

func checkParallelTimerHistory(export history, tracked, finished bool) (int64, error) {
	version := 2
	if tracked {
		version = 3
	}
	if export.Version != version || (finished && !export.Complete) {
		return 0, errors.New("parallel timer export has the wrong schema or incomplete terminal history")
	}
	expected := []string{"TimerScheduled", "TimerScheduled", "TimerFired"}
	if finished {
		expected = append(expected, "TimerFired", "WorkflowCompleted")
	}
	var events []event
	for _, event := range export.Events {
		if strings.HasPrefix(event.Kind, "Timer") || (strings.HasPrefix(event.Kind, "Workflow") && event.Kind != "WorkflowStarted") {
			events = append(events, event)
		}
	}
	if len(events) != len(expected) {
		return 0, fmt.Errorf("parallel timers recorded %d lifecycle events, want %d", len(events), len(expected))
	}
	var previous int64
	for index, kind := range expected {
		if events[index].Kind != kind || events[index].Sequence <= previous {
			return 0, fmt.Errorf("parallel timer event %d is %s at sequence %d, want %s after %d",
				index, events[index].Kind, events[index].Sequence, kind, previous)
		}
		previous = events[index].Sequence
	}
	slow, fast := events[0], events[1]
	group := slow.Payload.GroupID
	if !matchesParallelTimer(slow, slow, group, 0, slowTimerDelay) ||
		!matchesParallelTimer(fast, fast, group, 1, fastTimerDelay) || slow.Payload.TimerID == fast.Payload.TimerID {
		return 0, errors.New("parallel timers did not schedule two distinct timers in authored order")
	}
	slowDeadline, slowErr := time.Parse(time.RFC3339Nano, slow.Payload.FireAt)
	fastDeadline, fastErr := time.Parse(time.RFC3339Nano, fast.Payload.FireAt)
	if slowErr != nil || fastErr != nil || !fastDeadline.Before(slowDeadline) {
		return 0, errors.New("the second authored timer did not have the first deadline")
	}
	firstFire := events[2]
	if err := checkParallelTimerFiring(firstFire, fast, group, 1, fastTimerDelay, fastDeadline); err != nil {
		return 0, err
	}
	if finished {
		if err := checkParallelTimerFiring(events[3], slow, group, 0, slowTimerDelay, slowDeadline); err != nil {
			return 0, err
		}
	}
	if tracked {
		if err := checkTimerBarrierTurn(export, events, finished); err != nil {
			return 0, err
		}
	}
	return firstFire.Sequence, nil
}

func matchesParallelTimer(event, scheduled event, group string, index int, delay time.Duration) bool {
	payload, original := event.Payload, scheduled.Payload
	return payload.TimerID != "" && payload.TimerID == original.TimerID &&
		payload.GroupID == group && group != "" && payload.GroupKind == "timer" && payload.GroupSize == 2 &&
		payload.GroupIndex != nil && *payload.GroupIndex == index &&
		payload.DelaySeconds == int(delay/time.Second) && payload.FireAt == original.FireAt
}

func checkParallelTimerFiring(event, scheduled event, group string, index int, delay time.Duration, deadline time.Time) error {
	firedAt, err := time.Parse(time.RFC3339Nano, event.Payload.FiredAt)
	if err != nil || firedAt.Before(deadline) || !matchesParallelTimer(event, scheduled, group, index, delay) {
		return fmt.Errorf("timer firing did not match original group member %d and its deadline", index)
	}
	return nil
}

func checkTimerBarrierTurn(export history, events []event, finished bool) error {
	wantTurns := 1
	if finished {
		wantTurns = 2
	}
	if len(export.Turns) != wantTurns || len(export.Inputs) != wantTurns-1 ||
		export.Turns[0].Sequence != 1 || export.Turns[0].End != events[1].Sequence {
		return errors.New("parallel timer history opened a turn before both timers fired")
	}
	if finished {
		turn, input := export.Turns[1], export.Inputs[0]
		if turn.Sequence != 2 || turn.Start != events[3].Sequence || turn.End != events[4].Sequence ||
			input.Turn != turn.Sequence || input.History != turn.Start {
			return errors.New("the closing turn did not apply the last timer firing and record the completion")
		}
	}
	return nil
}
