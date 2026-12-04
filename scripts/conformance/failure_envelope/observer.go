package main

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/client"
	"go.durable-workflow.com/sdk/workflow"
)

type observerInput struct {
	ActivityQueue string `json:"activity_queue"`
}

type observedFailure struct {
	Type         string `json:"exception_type"`
	Message      string `json:"message"`
	NonRetryable bool   `json:"non_retryable"`
	Details      int64  `json:"details_value"`
}

var observer = dw.Workflow[observerInput, observedFailure]("conformance.failure.workflow")

func observeFailure(ctx workflow.Context, input observerInput) (observedFailure, error) {
	_, err := workflow.CallActivityWithOptions(ctx, activity, dw.Unit{}, workflow.ActivityOptions{
		TaskQueue:   input.ActivityQueue,
		RetryPolicy: &workflow.ActivityRetryPolicy{MaxAttempts: 2},
	})
	if err == nil {
		return observedFailure{}, errors.New("the producer activity completed without its expected failure")
	}
	var application *dw.ApplicationError
	if !errors.As(err, &application) {
		return observedFailure{}, err
	}
	details, ok := application.Details.(int64)
	if !ok {
		return observedFailure{}, errors.New("the producer failure did not carry Avro long details")
	}
	return observedFailure{
		Type:         application.Type,
		Message:      application.Message,
		NonRetryable: application.NonRetryable,
		Details:      details,
	}, nil
}

func startObserver(ctx context.Context, workflowQueue, activityQueue, workflowID string) error {
	if workflowQueue == "" || activityQueue == "" || workflowID == "" {
		return errors.New("run requires both queues and a workflow ID")
	}
	token, err := readToken(os.Getenv("DW_REPLAY_TOKEN_FILE"))
	if err != nil {
		return err
	}
	sdk, err := client.New(client.Config{Endpoint: os.Getenv("DW_REPLAY_ENDPOINT"), Token: token})
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()
	run, err := client.Start(ctx, sdk, observer, client.StartOptions{
		WorkflowID: workflowID, TaskQueue: workflowQueue,
	}, observerInput{ActivityQueue: activityQueue})
	if err != nil {
		return err
	}
	result, err := run.Result(ctx)
	if err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(struct {
		WorkflowID string          `json:"workflow_id"`
		RunID      string          `json:"run_id"`
		Observed   observedFailure `json:"observed"`
	}{run.WorkflowID, run.RunID, result})
}
