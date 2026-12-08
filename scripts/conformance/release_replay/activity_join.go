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

type joinOutcome string

const (
	joinSuccess joinOutcome = "success"
	joinRetry   joinOutcome = "retry"
	joinFailure joinOutcome = "failure"

	activityJoinResult        = "left,right,left"
	activityJoinFailureResult = "right-failed"
	joinRetryType             = "ReleaseReplayActivityRetry"
	joinFailureType           = "ReleaseReplayActivityFailure"
)

var joinActivity = dw.Activity[input, string]("qualification.release-replay.future-echo")

func activityJoinHandler(outcome joinOutcome) func(workflow.Context, input) (string, error) {
	return func(ctx workflow.Context, arg input) (string, error) {
		left, err := workflow.PrepareActivity(joinActivity, input{Value: "left"},
			workflow.ActivityOptions{TaskQueue: arg.Value + "-left"})
		if err != nil {
			return "", err
		}
		options := workflow.ActivityOptions{TaskQueue: arg.Value + "-right"}
		if outcome == joinRetry {
			options.RetryPolicy = &workflow.ActivityRetryPolicy{MaxAttempts: 2}
		}
		right, err := workflow.PrepareActivity(joinActivity, input{Value: "right"}, options)
		if err != nil {
			return "", err
		}
		values, err := workflow.All(ctx, left, right, left)
		if outcome == joinFailure {
			var failure *dw.ActivityError
			if !errors.As(err, &failure) || failure.Cause == nil ||
				failure.Cause.Type != joinFailureType || !failure.Cause.NonRetryable {
				return "", fmt.Errorf("expected the recorded terminal activity error, got %v", err)
			}
			_, leftErr := left.Get(ctx)
			_, rightErr := right.Get(ctx)
			if leftErr != err || rightErr != err {
				return "", errors.New("the futures returned different group errors")
			}
			return activityJoinFailureResult, nil
		}
		if err != nil {
			return "", err
		}
		result := strings.Join(values, ",")
		if result != activityJoinResult {
			return "", fmt.Errorf("All returned %q, want %q", result, activityJoinResult)
		}
		return result, nil
	}
}

func finishJoinActivity(ctx context.Context, endpoint, token, key, side string, outcome joinOutcome) (err error) {
	var registry worker.Registry
	if err := worker.RegisterActivity(&registry, joinActivity, func(_ context.Context, arg input) (string, error) {
		if arg.Value != side {
			return "", fmt.Errorf("%s queue received %q", side, arg.Value)
		}
		switch outcome {
		case joinRetry:
			return "", &dw.ApplicationError{Type: joinRetryType, Message: "retry the first activity attempt"}
		case joinFailure:
			return "", &dw.ApplicationError{Type: joinFailureType, Message: "terminal activity failure", NonRetryable: true}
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

func writeActivityJoin(ctx context.Context, endpoint, token, path string, selected checkpoint, fixture scenario) error {
	if err := finishJoinActivity(ctx, endpoint, token, selected.WorkflowID, "right", fixture.activityJoin); err != nil {
		return err
	}
	wire, export, err := fetchHistory(ctx, endpoint, token, selected, fixture.tracked)
	if err != nil {
		return err
	}
	selected.Sequence, err = checkActivityJoinHistory(export, fixture, false)
	if err != nil {
		return err
	}
	if err := writeHistoryPrefix(path, wire); err != nil {
		return err
	}
	return saveCheckpoint(path, selected)
}

func resumeActivityJoin(ctx context.Context, registration *worker.Registration, endpoint, token, key string, outcome joinOutcome) error {
	if outcome == joinFailure {
		// The terminal right failure must wake the workflow with the left still pending.
		return nil
	}
	if err := requireWaitingJoin(ctx, registration); err != nil {
		return err
	}
	if outcome == joinRetry {
		if err := finishJoinActivity(ctx, endpoint, token, key, "right", joinSuccess); err != nil {
			return err
		}
		if err := requireWaitingJoin(ctx, registration); err != nil {
			return err
		}
	}
	return finishJoinActivity(ctx, endpoint, token, key, "left", joinSuccess)
}

func requireWaitingJoin(ctx context.Context, registration *worker.Registration) error {
	worked, err := registration.RunOneWorkflow(ctx)
	if err != nil {
		return err
	}
	if worked {
		return errors.New("an incomplete activity group woke the workflow")
	}
	return nil
}

func verifyActivityJoin(path string, selected checkpoint, wire []byte, export history, fixture scenario) error {
	rightSequence, err := checkActivityJoinHistory(export, fixture, true)
	if err != nil {
		return err
	}
	if rightSequence != selected.Sequence {
		return errors.New("the first right activity outcome moved during the handoff")
	}
	return verifyHistoryPrefix(path, wire)
}

type joinEvent struct {
	kind    string
	index   int
	attempt int
}

func activityJoinEvents(outcome joinOutcome, finished bool) []joinEvent {
	events := []joinEvent{
		{"ActivityScheduled", 0, 0}, {"ActivityScheduled", 1, 0}, {"ActivityStarted", 1, 1},
	}
	switch outcome {
	case joinRetry:
		events = append(events, joinEvent{"ActivityRetryScheduled", 1, 0})
		if finished {
			events = append(events, joinEvent{"ActivityStarted", 1, 2}, joinEvent{"ActivityCompleted", 1, 2})
		}
	case joinFailure:
		events = append(events, joinEvent{"ActivityFailed", 1, 1})
	default:
		events = append(events, joinEvent{"ActivityCompleted", 1, 1})
	}
	if finished {
		if outcome == joinFailure {
			events = append(events, joinEvent{"ActivityCancelled", 0, 0})
		} else {
			events = append(events, joinEvent{"ActivityStarted", 0, 1}, joinEvent{"ActivityCompleted", 0, 1})
		}
		events = append(events, joinEvent{"WorkflowCompleted", -1, 0})
	}
	return events
}

func checkActivityJoinHistory(export history, fixture scenario, finished bool) (int64, error) {
	version := 2
	if fixture.tracked {
		version = 3
	}
	if export.Version != version {
		return 0, fmt.Errorf("activity join exported schema %d, want %d", export.Version, version)
	}
	if finished && !export.Complete {
		return 0, errors.New("completed activity join exported incomplete history")
	}
	var actual []event
	for _, event := range export.Events {
		if strings.HasPrefix(event.Kind, "Activity") || strings.HasPrefix(event.Kind, "Workflow") && event.Kind != "WorkflowStarted" {
			actual = append(actual, event)
		}
	}
	expected := activityJoinEvents(fixture.activityJoin, finished)
	if len(actual) != len(expected) {
		return 0, fmt.Errorf("activity join recorded %d lifecycle events, want %d", len(actual), len(expected))
	}
	group := actual[0].Payload.GroupID
	ids := [2]string{actual[0].Payload.ActivityID, actual[1].Payload.ActivityID}
	if ids[0] == ids[1] {
		return 0, errors.New("the two futures did not schedule distinct activities")
	}
	var previous int64
	var attempts [2]string
	var retryTask string
	for i, want := range expected {
		event := actual[i]
		if event.Kind != want.kind || event.Sequence <= previous {
			return 0, fmt.Errorf("activity join event %d is %s at sequence %d, want %s after %d",
				i, event.Kind, event.Sequence, want.kind, previous)
		}
		previous = event.Sequence
		if want.index < 0 {
			continue
		}
		payload := event.Payload
		if !matchesJoinActivity(event, group, want.index, ids[want.index]) || payload.AttemptNumber != want.attempt {
			return 0, fmt.Errorf("%s does not match the original group activity %d attempt %d", want.kind, want.index, want.attempt)
		}
		switch want.kind {
		case "ActivityStarted":
			if payload.AttemptID == "" || payload.AttemptID == attempts[want.index] ||
				(want.attempt == 2 && payload.Task.ID != retryTask) {
				return 0, errors.New("activity start did not bind a new attempt to the expected task")
			}
			attempts[want.index] = payload.AttemptID
		case "ActivityCompleted", "ActivityFailed", "ActivityRetryScheduled":
			if payload.AttemptID != attempts[want.index] {
				return 0, errors.New("activity outcome did not retain the started attempt identity")
			}
			if want.kind == "ActivityRetryScheduled" {
				if payload.ExceptionType != joinRetryType || payload.RetryAfter != 1 || payload.RetryTaskID == "" {
					return 0, errors.New("activity retry did not retain the first attempt and its failure type")
				}
				retryTask = payload.RetryTaskID
			}
			if want.kind == "ActivityFailed" && (payload.ExceptionType != joinFailureType || !payload.NonRetryable) {
				return 0, errors.New("activity failure did not retain the terminal error type and retry policy")
			}
		case "ActivityCancelled":
			if payload.CancelReason != "run_closed" || payload.AttemptID != "" {
				return 0, errors.New("terminal group failure did not cancel the still-pending sibling")
			}
		}
	}
	return actual[3].Sequence, nil
}

func matchesJoinActivity(event event, group string, index int, id string) bool {
	payload := event.Payload
	return id != "" && payload.ActivityID == id && group != "" && payload.GroupID == group &&
		payload.GroupKind == "activity" && payload.GroupSize == 2 &&
		payload.GroupIndex != nil && *payload.GroupIndex == index
}
