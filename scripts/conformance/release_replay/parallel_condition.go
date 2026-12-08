package main

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/client"
	"go.durable-workflow.com/sdk/worker"
	"go.durable-workflow.com/sdk/workflow"
)

const (
	parallelConditionResult = "left,right"
	conditionLabel          = "shared-approval"
	approvalSignalName      = "parallel-approval"
)

var conditionApproval = dw.Signal[input](approvalSignalName)
var conditionSides = [2]string{"left", "right"}

type approvalKey struct{}

type parallelApproval struct {
	holdSeen bool
	approved [2]bool
}

func applyConditionApproval(ctx workflow.Context, arg input) error {
	state := ctx.Value(approvalKey{}).(*parallelApproval)
	switch arg.Value {
	case "hold":
		if state.holdSeen {
			return errors.New("the hold signal was applied twice")
		}
		state.holdSeen = true
	case "approve":
		if !state.holdSeen || state.approved[0] || state.approved[1] {
			return errors.New("the approval was applied before the hold or applied twice")
		}
		state.approved = [2]bool{true, true}
	default:
		return fmt.Errorf("unknown parallel approval %q", arg.Value)
	}
	return nil
}

func conditionRevision(index int) string {
	return "approval-" + conditionSides[index] + "-v1"
}

func parallelConditionHandler(ctx workflow.Context, _ input) (string, error) {
	state := new(parallelApproval)
	ctx = workflow.WithValue(ctx, approvalKey{}, state)
	branch := func(index int) func(workflow.Context) (string, error) {
		return func(ctx workflow.Context) (string, error) {
			ready, err := workflow.AwaitCondition(ctx, workflow.ConditionOptions{
				Key: conditionLabel, Revision: conditionRevision(index), Timeout: 120 * time.Second,
			}, func() bool { return state.approved[index] })
			if err != nil {
				return "", err
			}
			if !ready {
				return "", fmt.Errorf("%s condition timed out before approval", conditionSides[index])
			}
			return conditionSides[index], nil
		}
	}
	results, err := workflow.Parallel(ctx, branch(0), branch(1))
	if err != nil {
		return "", err
	}
	return strings.Join(results, ","), nil
}

func writeParallelCondition(ctx context.Context, handle *client.Handle[string], registration *worker.Registration, endpoint, token, path string, selected checkpoint, tracked bool) error {
	if err := client.Signal(ctx, handle, conditionApproval, input{Value: "hold"}); err != nil {
		return err
	}
	if err := advance(ctx, registration.RunOneWorkflow); err != nil {
		return err
	}
	if err := client.Signal(ctx, handle, conditionApproval, input{Value: "approve"}); err != nil {
		return err
	}
	wire, export, err := fetchHistory(ctx, endpoint, token, selected, tracked)
	if err != nil {
		return err
	}
	selected.Sequence, err = checkParallelConditionHistory(export, tracked, false)
	if err != nil {
		return err
	}
	if err := writeHistoryPrefix(path, wire); err != nil {
		return err
	}
	return saveCheckpoint(path, selected)
}

func verifyParallelCondition(path string, selected checkpoint, wire []byte, export history, tracked bool) error {
	approval, err := checkParallelConditionHistory(export, tracked, true)
	if err != nil {
		return err
	}
	if approval != selected.Sequence {
		return errors.New("the replacement did not apply the approval received by the writer")
	}
	return verifyHistoryPrefix(path, wire)
}

type conditionMember struct {
	opened event
	timer  event
}

func checkParallelConditionHistory(export history, tracked, finished bool) (int64, error) {
	version := 2
	if tracked {
		version = 3
	}
	if export.Version != version || (finished && !export.Complete) {
		return 0, errors.New("condition group exported the wrong schema or incomplete terminal history")
	}
	open := []string{"ConditionWaitOpened", "TimerScheduled", "ConditionWaitOpened", "TimerScheduled"}
	wake := []string{"SignalReceived", "MessageCursorAdvanced", "SignalApplied",
		"ConditionWaitSatisfied", "TimerCancelled", "ConditionWaitSatisfied", "TimerCancelled"}
	expected := slices.Concat(open, wake, open, wake[:1])
	approvalIndex := len(expected) - 1
	if finished {
		expected = append(expected, wake[1:]...)
		expected = append(expected, "WorkflowCompleted")
	}
	var events []event
	for _, event := range export.Events {
		if strings.HasPrefix(event.Kind, "Condition") || strings.HasPrefix(event.Kind, "Timer") ||
			strings.HasPrefix(event.Kind, "Signal") || event.Kind == "MessageCursorAdvanced" ||
			(strings.HasPrefix(event.Kind, "Workflow") && event.Kind != "WorkflowStarted") {
			events = append(events, event)
		}
	}
	if len(events) != len(expected) {
		return 0, fmt.Errorf("condition group recorded %d events, want %d", len(events), len(expected))
	}
	var previous int64
	for index, kind := range expected {
		if events[index].Kind != kind || events[index].Sequence <= previous {
			return 0, fmt.Errorf("condition group event %d is %s at sequence %d, want %s after %d",
				index, events[index].Kind, events[index].Sequence, kind, previous)
		}
		previous = events[index].Sequence
	}
	group := events[0].Payload.GroupID
	initial, err := checkConditionOpenings(events[:len(open)], group)
	if err != nil {
		return 0, err
	}
	secondOpen := len(open) + len(wake)
	hold := events[len(open):secondOpen]
	if err := checkConditionWake(hold, initial); err != nil {
		return 0, err
	}
	reopened, err := checkConditionOpenings(events[secondOpen:approvalIndex], group)
	if err != nil {
		return 0, err
	}
	for index, original := range initial {
		current := reopened[index]
		if original.opened.Payload.Deadline != current.opened.Payload.Deadline {
			return 0, errors.New("a false wake changed the occurrence deadline")
		}
		for _, previous := range initial {
			if previous.opened.Payload.ConditionWaitID == current.opened.Payload.ConditionWaitID ||
				previous.timer.Payload.TimerID == current.timer.Payload.TimerID {
				return 0, errors.New("a false wake reused an earlier physical wait or timer")
			}
		}
	}
	approval := events[approvalIndex]
	if approval.Payload.SignalID == "" || approval.Payload.SignalID == hold[0].Payload.SignalID ||
		approval.Payload.SignalName != approvalSignalName {
		return 0, errors.New("the approval is missing its own signal receipt")
	}
	applications := []int64{hold[2].Sequence}
	if finished {
		final := events[approvalIndex : approvalIndex+len(wake)]
		if err := checkConditionWake(final, reopened); err != nil {
			return 0, err
		}
		applications = append(applications, final[2].Sequence)
	}
	if tracked {
		if len(export.Inputs) != len(applications) {
			return 0, errors.New("each shared condition signal must have one tracked application")
		}
		for index, application := range applications {
			if export.Inputs[index].History != application || export.Inputs[index].Turn != int64(index+2) {
				return 0, errors.New("the shared condition signal was applied in the wrong turn")
			}
		}
	}
	return approval.Sequence, nil
}

func checkConditionOpenings(events []event, group string) ([2]conditionMember, error) {
	var members [2]conditionMember
	for index := range members {
		opened, timer := events[index*2], events[index*2+1]
		payload := opened.Payload
		if payload.ConditionWaitID == "" || payload.Deadline == "" || payload.GroupID != group || group == "" ||
			payload.GroupKind != "condition" || payload.GroupSize != 2 ||
			payload.GroupIndex == nil || *payload.GroupIndex != index ||
			payload.Occurrence != fmt.Sprintf("go:condition:v1:0.%d/0", index) ||
			payload.ConditionKey != conditionLabel || payload.Fingerprint != "revision:v1:"+conditionRevision(index) ||
			!matchesConditionWait(timer, opened) || timer.Payload.TimerID == "" ||
			timer.Payload.TimerKind != "condition_timeout" || timer.Payload.Deadline != payload.Deadline {
			return members, errors.New("condition opening or timer did not match its authored occurrence")
		}
		members[index] = conditionMember{opened, timer}
	}
	if members[0].opened.Payload.ConditionWaitID == members[1].opened.Payload.ConditionWaitID ||
		members[0].timer.Payload.TimerID == members[1].timer.Payload.TimerID {
		return members, errors.New("condition siblings reused a physical wait or timer")
	}
	return members, nil
}

func checkConditionWake(events []event, members [2]conditionMember) error {
	receipt, applied := events[0].Payload, events[2].Payload
	if receipt.SignalID == "" || receipt.SignalID != applied.SignalID ||
		receipt.SignalName != approvalSignalName || applied.SignalName != approvalSignalName {
		return errors.New("condition group did not apply the received signal once")
	}
	for index, member := range members {
		satisfied, cancelled := events[3+index*2], events[4+index*2]
		if !matchesConditionWait(satisfied, member.opened) || !matchesConditionWait(cancelled, member.opened) ||
			satisfied.Payload.ConditionSignal != receipt.SignalID || satisfied.Payload.TimerID != member.timer.Payload.TimerID ||
			cancelled.Payload.TimerID != member.timer.Payload.TimerID || cancelled.Payload.TimerKind != "condition_timeout" {
			return errors.New("the shared signal did not settle both original waits and cancel their timers in order")
		}
	}
	return nil
}

func matchesConditionWait(event, opened event) bool {
	payload, want := event.Payload, opened.Payload
	return payload.ConditionWaitID == want.ConditionWaitID && payload.Occurrence == want.Occurrence &&
		payload.ConditionKey == want.ConditionKey && payload.Fingerprint == want.Fingerprint &&
		payload.GroupID == want.GroupID && payload.GroupKind == want.GroupKind && payload.GroupSize == want.GroupSize &&
		payload.GroupIndex != nil && want.GroupIndex != nil && *payload.GroupIndex == *want.GroupIndex
}
