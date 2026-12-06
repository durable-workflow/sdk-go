package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"slices"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/workflow"
)

const (
	terminalResult    = "observed terminal activity failure"
	failureFixtureSHA = "20d4d01945448d890cac9a6761251fd304ef3fc2e095200396300bf83cb3780b"
)

type retryPolicy struct {
	MaxAttempts   int      `json:"max_attempts"`
	ExcludedTypes []string `json:"non_retryable_error_types"`
}

type failureClass struct {
	Type         string   `json:"exception_type"`
	Message      string   `json:"message"`
	NonRetryable bool     `json:"non_retryable"`
	Wrappers     []string `json:"wrappers"`
}

type terminalCase struct {
	policy   retryPolicy
	input    failureClass
	expected failureClass
}

func loadTerminalCase(lifecyclePath string) (*terminalCase, error) {
	fixture, err := loadFixture(lifecyclePath)
	if err != nil {
		return nil, err
	}
	return fixture.terminalCase(lifecyclePath)
}

func (f lifecycleFixture) terminalCase(lifecyclePath string) (*terminalCase, error) {
	path := filepath.Join(filepath.Dir(lifecyclePath), "..", "failures", "failure-envelope-v1.json")
	var failures struct {
		Shutdown []struct {
			ID          string `json:"id"`
			Application string `json:"application_case"`
		} `json:"shutdown_cases"`
		Applications []struct {
			ID       string       `json:"id"`
			Input    failureClass `json:"input"`
			Expected failureClass `json:"expected"`
		} `json:"application_cases"`
	}
	if err := readPinnedFixture(path, failureFixtureSHA, &failures); err != nil {
		return nil, err
	}
	var applicationID string
	for _, shutdown := range failures.Shutdown {
		if shutdown.ID == f.Terminal.ShutdownCase {
			applicationID = shutdown.Application
			break
		}
	}
	for _, application := range failures.Applications {
		if application.ID == applicationID {
			return &terminalCase{
				policy: f.Terminal.RetryPolicy, input: application.Input, expected: application.Expected,
			}, nil
		}
	}
	return nil, errors.New("terminal report is missing its referenced application failure")
}

func (c *terminalCase) applicationError() error {
	var err error = &dw.ApplicationError{
		Type: c.input.Type, Message: c.input.Message, NonRetryable: c.input.NonRetryable,
	}
	for _, message := range c.input.Wrappers {
		err = fmt.Errorf("%s: %w", message, err)
	}
	return err
}

func (c *terminalCase) workflow(ctx workflow.Context) (string, error) {
	_, err := workflow.CallActivityWithOptions(ctx, activityRef, dw.Unit{}, workflow.ActivityOptions{
		RetryPolicy: &workflow.ActivityRetryPolicy{
			MaxAttempts: c.policy.MaxAttempts, NonRetryableErrorTypes: c.policy.ExcludedTypes,
		},
	})
	var failure *dw.ApplicationError
	if errors.As(err, &failure) && failure.Type == c.expected.Type &&
		failure.Message == c.expected.Message && failure.NonRetryable == c.expected.NonRetryable {
		return terminalResult, nil
	}
	if err != nil {
		return "", err
	}
	return "", errors.New("activity completed without its expected terminal failure")
}

func (c *terminalCase) writeReceipt(ctx context.Context, output io.Writer, endpoint, token, workflowID, runID, owner string, receipt drainReceipt) error {
	if err := receipt.readOutcome(ctx, endpoint, token, workflowID, runID, owner, "ActivityFailed"); err != nil {
		return err
	}
	outcome := receipt.Outcomes[0]
	if outcome.Type != c.expected.Type || outcome.NonRetryable == nil || *outcome.NonRetryable != c.expected.NonRetryable {
		return errors.New("recorded terminal failure changed its type or retry decision")
	}
	if receipt.policy == nil || receipt.policy.MaxAttempts != c.policy.MaxAttempts ||
		!slices.Equal(receipt.policy.ExcludedTypes, c.policy.ExcludedTypes) {
		return errors.New("recorded terminal failure has an unexpected activity retry policy")
	}
	timeline := make(map[string]int64)
	for _, name := range []string{"outcome_selected", "sigterm", "report_released", "outcome_recorded"} {
		timeline[name] = receipt.Timeline[name]
	}
	return json.NewEncoder(output).Encode(struct {
		RunID            string           `json:"run_id"`
		ActivityID       string           `json:"activity_id"`
		Original         originalAttempt  `json:"original_attempt"`
		Outcomes         []durableOutcome `json:"terminal_outcomes"`
		Policy           retryPolicy      `json:"retry_policy"`
		ScheduledRetries int              `json:"scheduled_retries"`
		Timeline         map[string]int64 `json:"timeline_ms"`
	}{
		RunID: receipt.RunID, ActivityID: receipt.ActivityID, Original: receipt.Original,
		Outcomes: receipt.Outcomes, Policy: c.policy, Timeline: timeline,
	})
}
