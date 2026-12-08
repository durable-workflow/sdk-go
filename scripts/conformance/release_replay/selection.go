package main

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/worker"
	"go.durable-workflow.com/sdk/workflow"
)

type selectionWinner string

const (
	activityWins selectionWinner = "activity"
	timerWins    selectionWinner = "timer"
)

var selectionActivity = dw.Activity[input, string]("qualification.release-replay.selection-activity")

func selectionHandler(winner selectionWinner) func(workflow.Context, input) (string, error) {
	delay := 30 * time.Second
	if winner == timerWins {
		delay = time.Second
	}
	return func(ctx workflow.Context, arg input) (string, error) {
		selected, err := workflow.Select(ctx, selectionActivity, arg, delay)
		if err != nil {
			return "", err
		}
		if selected.ActivityWon() != (winner == activityWins) {
			return "", errors.New("the workflow picked a different selection winner")
		}
		if err := selected.CancelLoser(); err != nil {
			return "", err
		}
		if err := selected.CancelLoser(); err != nil {
			return "", err
		}
		result, err := selected.Get()
		if winner == timerWins {
			if !errors.Is(err, workflow.ErrSelectionTimerWon) {
				return "", fmt.Errorf("timer won but Get returned %q, %v", result, err)
			}
			return string(timerWins), nil
		}
		return result, err
	}
}

func writeSelection(ctx context.Context, registration *worker.Registration, endpoint, token, path string, selected checkpoint, fixture scenario) error {
	if fixture.selection == activityWins {
		if err := advance(ctx, registration.RunOneActivity); err != nil {
			return err
		}
	}
	// Observe the winner without consuming the workflow claim that will apply it.
	var wire []byte
	var export history
	if err := advance(ctx, func(ctx context.Context) (bool, error) {
		var err error
		wire, export, err = fetchHistory(ctx, endpoint, token, selected, fixture.tracked)
		if err != nil {
			return false, err
		}
		for _, event := range export.Events {
			if event.Kind == "SelectionResolved" {
				return true, nil
			}
		}
		return false, nil
	}); err != nil {
		return err
	}
	var err error
	selected.Sequence, err = checkSelectionHistory(export, fixture, false)
	if err != nil {
		return err
	}
	if err := writeHistoryPrefix(path, wire); err != nil {
		return err
	}
	return saveCheckpoint(path, selected)
}

func verifySelection(ctx context.Context, registration *worker.Registration, path string, selected checkpoint, wire []byte, export history, fixture scenario) error {
	resolved, err := checkSelectionHistory(export, fixture, true)
	if err != nil {
		return err
	}
	if resolved != selected.Sequence {
		return errors.New("the recorded selection decision moved during the handoff")
	}
	if err := verifyHistoryPrefix(path, wire); err != nil {
		return err
	}
	if fixture.selection == timerWins {
		worked, err := registration.RunOneActivity(ctx)
		if err != nil {
			return err
		}
		if worked {
			return errors.New("the cancelled activity remained claimable")
		}
	}
	return nil
}

func checkSelectionHistory(export history, fixture scenario, finished bool) (int64, error) {
	version := 2
	if fixture.tracked {
		version = 3
	}
	if export.Version != version || (finished && !export.Complete) {
		return 0, errors.New("selection export has the wrong schema or incomplete terminal history")
	}
	winner, loser := timerWins, activityWins
	physicalWin, physicalCancel := "TimerFired", "ActivityCancelled"
	expected := []string{"ActivityScheduled", "TimerScheduled"}
	if fixture.selection == activityWins {
		winner, loser = activityWins, timerWins
		physicalWin, physicalCancel = "ActivityCompleted", "TimerCancelled"
		expected = append(expected, "ActivityStarted")
	}
	expected = append(expected, physicalWin, "SelectionResolved")
	resolvedIndex := len(expected) - 1
	if finished {
		expected = append(expected, physicalCancel, "SelectionOperationCancelled", "WorkflowCompleted")
	}
	var events []event
	for _, event := range export.Events {
		if strings.HasPrefix(event.Kind, "Activity") || strings.HasPrefix(event.Kind, "Timer") ||
			strings.HasPrefix(event.Kind, "Selection") || (strings.HasPrefix(event.Kind, "Workflow") && event.Kind != "WorkflowStarted") {
			events = append(events, event)
		}
	}
	if len(events) != len(expected) {
		return 0, fmt.Errorf("selection recorded %d lifecycle events, want %d", len(events), len(expected))
	}
	var previous int64
	for index, kind := range expected {
		if events[index].Kind != kind || events[index].Sequence <= previous {
			return 0, fmt.Errorf("selection event %d is %s at sequence %d, want %s after %d",
				index, events[index].Kind, events[index].Sequence, kind, previous)
		}
		previous = events[index].Sequence
	}
	activity, timer := events[0], events[1]
	group := activity.Payload.GroupID
	ids := map[selectionWinner]string{activityWins: activity.Payload.ActivityID, timerWins: timer.Payload.TimerID}
	if ids[activityWins] == ids[timerWins] ||
		!matchesSelectionMember(activity, group, activityWins, ids[activityWins]) ||
		!matchesSelectionMember(timer, group, timerWins, ids[timerWins]) {
		return 0, errors.New("selection did not schedule two distinct members of the same group")
	}
	physical, resolved := events[resolvedIndex-1], events[resolvedIndex]
	if !matchesSelectionMember(physical, group, winner, ids[winner]) || physical.ID == "" ||
		!matchesSelectionReceipt(resolved, group, winner, ids[winner]) || resolved.Payload.Outcome != "completed" ||
		resolved.Payload.ResolutionID != physical.ID || resolved.Payload.ResolutionType != physical.Kind {
		return 0, errors.New("selection winner did not reference the original operation and its terminal event")
	}
	if winner == activityWins {
		start := events[resolvedIndex-2]
		if !matchesSelectionMember(start, group, activityWins, ids[activityWins]) || start.Payload.AttemptID == "" ||
			start.Payload.AttemptID != physical.Payload.AttemptID {
			return 0, errors.New("winning activity completion did not retain its original attempt")
		}
	}
	if finished && (!matchesSelectionMember(events[resolvedIndex+1], group, loser, ids[loser]) ||
		!matchesSelectionReceipt(events[resolvedIndex+2], group, loser, ids[loser])) {
		return 0, errors.New("selection did not cancel the original losing operation")
	}
	return resolved.Sequence, nil
}

func matchesSelectionMember(event event, group string, member selectionWinner, id string) bool {
	index, physicalID := 0, event.Payload.ActivityID
	if member == timerWins {
		index, physicalID = 1, event.Payload.TimerID
	}
	payload := event.Payload
	return id != "" && physicalID == id && group != "" && payload.GroupID == group &&
		payload.GroupMode == "select" && payload.GroupSize == 2 &&
		payload.GroupIndex != nil && *payload.GroupIndex == index
}

func matchesSelectionReceipt(event event, group string, member selectionWinner, id string) bool {
	payload := event.Payload
	return payload.SelectionGroup == group && payload.MemberKey == string(member) &&
		payload.OperationKind == string(member) && payload.OperationID == id
}
