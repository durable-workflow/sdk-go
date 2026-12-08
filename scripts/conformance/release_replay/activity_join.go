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

const (
	activityJoinTracked   = "activity-future-join"
	activityJoinUntracked = "activity-future-join-untracked"
	activityJoinResult    = "left,right,left"
)

var joinActivity = dw.Activity[input, string]("qualification.release-replay.future-echo")

func activityJoinHandler(ctx workflow.Context, arg input) (string, error) {
	left, err := workflow.PrepareActivity(joinActivity, input{Value: "left"},
		workflow.ActivityOptions{TaskQueue: arg.Value + "-left"})
	if err != nil {
		return "", err
	}
	right, err := workflow.PrepareActivity(joinActivity, input{Value: "right"},
		workflow.ActivityOptions{TaskQueue: arg.Value + "-right"})
	if err != nil {
		return "", err
	}
	values, err := workflow.All(ctx, left, right, left)
	if err != nil {
		return "", err
	}
	result := strings.Join(values, ",")
	if result != activityJoinResult {
		return "", fmt.Errorf("All returned %q, want %q", result, activityJoinResult)
	}
	return result, nil
}

func finishJoinActivity(ctx context.Context, endpoint, token, key, side string) (err error) {
	var registry worker.Registry
	if err := worker.RegisterActivity(&registry, joinActivity, func(_ context.Context, arg input) (string, error) {
		if arg.Value != side {
			return "", fmt.Errorf("%s queue received %q", side, arg.Value)
		}
		return arg.Value, nil
	}); err != nil {
		return err
	}
	queue := key + "-" + side
	registration, err := worker.Register(ctx, &registry, worker.RegistrationConfig{
		Endpoint: endpoint, Token: token, TaskQueue: queue, WorkerID: queue,
	})
	if err != nil {
		return err
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		err = errors.Join(err, registration.Deregister(cleanup))
	}()
	return advance(ctx, registration.RunOneActivity)
}

func writeActivityJoin(ctx context.Context, endpoint, token, path string, selected checkpoint, tracked bool) error {
	if err := finishJoinActivity(ctx, endpoint, token, selected.WorkflowID, "right"); err != nil {
		return err
	}
	wire, export, err := fetchHistory(ctx, endpoint, token, selected, tracked)
	if err != nil {
		return err
	}
	selected.Sequence, err = checkActivityJoinHistory(export, tracked, false)
	if err != nil {
		return err
	}
	if err := writeHistoryPrefix(path, wire); err != nil {
		return err
	}
	return saveCheckpoint(path, selected)
}

func resumeActivityJoin(ctx context.Context, registration *worker.Registration, endpoint, token, key string) error {
	worked, err := registration.RunOneWorkflow(ctx)
	if err != nil {
		return err
	}
	if worked {
		return errors.New("one completed activity woke the workflow before the join was ready")
	}
	return finishJoinActivity(ctx, endpoint, token, key, "left")
}

func verifyActivityJoin(path string, selected checkpoint, wire []byte, export history, tracked bool) error {
	rightSequence, err := checkActivityJoinHistory(export, tracked, true)
	if err != nil {
		return err
	}
	if rightSequence != selected.Sequence {
		return errors.New("the original right activity completion moved during the handoff")
	}
	return verifyHistoryPrefix(path, wire)
}

func checkActivityJoinHistory(export history, tracked, finished bool) (int64, error) {
	version := 2
	if tracked {
		version = 3
	}
	if export.Version != version {
		return 0, fmt.Errorf("activity join exported schema %d, want %d", export.Version, version)
	}
	var scheduled, started, completed []event
	var closeSequence int64
	for _, event := range export.Events {
		switch event.Kind {
		case "ActivityScheduled":
			scheduled = append(scheduled, event)
		case "ActivityStarted":
			started = append(started, event)
		case "ActivityCompleted":
			completed = append(completed, event)
		case "WorkflowCompleted":
			closeSequence = event.Sequence
		}
	}
	reverseOrder := []int{1}
	if finished {
		reverseOrder = append(reverseOrder, 0)
	}
	if len(scheduled) != 2 || len(started) != len(reverseOrder) || len(completed) != len(reverseOrder) {
		return 0, errors.New("expected exactly two schedules and one start and completion per executed activity")
	}
	if scheduled[0].Payload.ActivityID == scheduled[1].Payload.ActivityID {
		return 0, errors.New("the two futures did not schedule distinct activities")
	}
	group := scheduled[0].Payload.GroupID
	for index, activity := range scheduled {
		if !matchesJoinActivity(activity, group, index, activity.Payload.ActivityID) {
			return 0, errors.New("the two activities were not scheduled in the authored group order")
		}
	}
	previous := scheduled[1].Sequence
	for order, index := range reverseOrder {
		id := scheduled[index].Payload.ActivityID
		start, completion := started[order], completed[order]
		if !matchesJoinActivity(start, group, index, id) || !matchesJoinActivity(completion, group, index, id) ||
			previous >= start.Sequence || start.Sequence >= completion.Sequence {
			return 0, errors.New("the activity join did not finish the original right activity before the original left activity")
		}
		previous = completion.Sequence
	}
	if (!finished && closeSequence != 0) || (finished && closeSequence <= previous) {
		return 0, errors.New("the workflow closed before the activity join finished")
	}
	return completed[0].Sequence, nil
}

func matchesJoinActivity(event event, group string, index int, id string) bool {
	payload := event.Payload
	return id != "" && payload.ActivityID == id && group != "" && payload.GroupID == group &&
		payload.GroupKind == "activity" && payload.GroupSize == 2 &&
		payload.GroupIndex != nil && *payload.GroupIndex == index
}
