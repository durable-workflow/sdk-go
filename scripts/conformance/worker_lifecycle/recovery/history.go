package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"time"
)

type attempt struct {
	ID        string `json:"id"`
	Number    int    `json:"number"`
	Owner     string `json:"owner"`
	Callbacks int    `json:"callbacks"`
}

type retry struct {
	ID         string `json:"attempt_id"`
	ActivityID string `json:"activity_id"`
	Reason     string `json:"reason"`
	Recorded   *bool  `json:"recorded,omitempty"`
}

type staleReport struct {
	AttemptID string `json:"attempt_id"`
	Recorded  bool   `json:"recorded"`
}

type outcome struct {
	ID         string `json:"attempt_id"`
	RunID      string `json:"run_id"`
	ActivityID string `json:"activity_id"`
	Kind       string `json:"kind"`
}

type recoveryReceipt struct {
	RunID       string           `json:"run_id"`
	ActivityID  string           `json:"activity_id"`
	Original    attempt          `json:"original_attempt"`
	Replacement attempt          `json:"replacement_attempt"`
	Retry       retry            `json:"retry"`
	StaleReport *staleReport     `json:"stale_report,omitempty"`
	Outcomes    []outcome        `json:"terminal_outcomes"`
	Timeline    map[string]int64 `json:"timeline_ms,omitempty"`
}

type activityEventPayload struct {
	ActivityID string `json:"activity_execution_id"`
	AttemptID  string `json:"activity_attempt_id"`
	Number     int    `json:"attempt_number"`
	Reason     string `json:"failure_reason"`
	Type       string `json:"exception_type"`
	Task       struct {
		ID    string `json:"id"`
		Owner string `json:"lease_owner"`
	} `json:"task"`
}

func (event activityEventPayload) retryReason() string {
	if event.Reason != "" {
		return event.Reason
	}
	return event.Type
}

func historyPath(endpoint, workflowID, runID string) string {
	return endpoint + "/api/workflows/" + url.PathEscape(workflowID) + "/runs/" + url.PathEscape(runID) + "/history"
}

func getHistory(ctx context.Context, connection *http.Client, path, token string, target any) error {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, path, nil)
	if err != nil {
		return err
	}
	request.Header.Set("Authorization", "Bearer "+token)
	request.Header.Set("X-Durable-Workflow-Control-Plane-Version", "2")
	response, err := connection.Do(request)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return fmt.Errorf("recovery history returned HTTP %d", response.StatusCode)
	}
	return json.NewDecoder(io.LimitReader(response.Body, 1<<20)).Decode(target)
}

func waitForRetry(ctx context.Context, connection *http.Client, endpoint, token, workflowID, runID string, claim heldClaim, reason string) error {
	path := historyPath(endpoint, workflowID, runID) + "?page_size=100"
	for {
		var page struct {
			Events []struct {
				Kind    string               `json:"event_type"`
				Payload activityEventPayload `json:"payload"`
			} `json:"events"`
			Next string `json:"next_page_token"`
		}
		if err := getHistory(ctx, connection, path, token, &page); err != nil {
			return err
		}
		if page.Next != "" {
			return errors.New("recovery run exceeded its fixture history page")
		}
		for _, event := range page.Events {
			if event.Kind != "ActivityRetryScheduled" {
				continue
			}
			got := event.Payload
			if got.ActivityID != claim.ActivityID || got.AttemptID != claim.AttemptID || got.retryReason() != reason {
				return errors.New("the first recovery record differs from the selected attempt or retry reason")
			}
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("wait for %s recovery: %w", reason, ctx.Err())
		case <-time.After(80 * time.Millisecond):
		}
	}
}

func readHistory(ctx context.Context, connection *http.Client, endpoint, token, workflowID, runID string, claim heldClaim, replacementOwner, expectedReason string) (recoveryReceipt, error) {
	receipt := recoveryReceipt{RunID: runID, ActivityID: claim.ActivityID}
	path := historyPath(endpoint, workflowID, runID) + "/export"
	var bundle struct {
		Complete bool `json:"history_complete"`
		Workflow struct {
			RunID string `json:"run_id"`
		} `json:"workflow"`
		Events []struct {
			Kind    string               `json:"type"`
			Payload activityEventPayload `json:"payload"`
		} `json:"history_events"`
	}
	if err := getHistory(ctx, connection, path, token, &bundle); err != nil {
		return receipt, err
	}
	if !bundle.Complete || bundle.Workflow.RunID != runID {
		return receipt, errors.New("expected complete history for the original run")
	}
	var starts, retries int
	for _, event := range bundle.Events {
		payload := event.Payload
		if payload.ActivityID != claim.ActivityID && payload.ActivityID != "" {
			return receipt, fmt.Errorf("recovery changed activity identity at %s", event.Kind)
		}
		switch event.Kind {
		case "ActivityStarted":
			starts++
			if starts == 1 {
				if payload.Task.ID != claim.TaskID {
					return receipt, errors.New("original claim task differs from the recorded task")
				}
				receipt.Original = attempt{ID: payload.AttemptID, Number: payload.Number, Owner: payload.Task.Owner}
			} else {
				receipt.Replacement = attempt{ID: payload.AttemptID, Number: payload.Number, Owner: payload.Task.Owner, Callbacks: 1}
			}
		case "ActivityRetryScheduled":
			retries++
			if starts != 1 {
				return receipt, errors.New("retry did not precede replacement")
			}
			receipt.Retry = retry{ID: payload.AttemptID, ActivityID: payload.ActivityID, Reason: payload.retryReason()}
		case "ActivityCompleted":
			receipt.Outcomes = append(receipt.Outcomes, outcome{ID: payload.AttemptID, RunID: runID, ActivityID: payload.ActivityID, Kind: "completed"})
		case "ActivityFailed", "ActivityCancelled", "ActivityTimedOut":
			return receipt, fmt.Errorf("unexpected terminal activity event %s", event.Kind)
		}
	}
	if starts != 2 || retries != 1 || receipt.Original.ID != claim.AttemptID ||
		receipt.Original.Number != 1 || receipt.Original.Owner != claim.Owner ||
		receipt.Replacement.ID == "" || receipt.Replacement.ID == claim.AttemptID ||
		receipt.Replacement.Number != 2 || receipt.Replacement.Owner != replacementOwner ||
		receipt.Retry.ID != claim.AttemptID || receipt.Retry.ActivityID != claim.ActivityID ||
		receipt.Retry.Reason != expectedReason || len(receipt.Outcomes) != 1 ||
		receipt.Outcomes[0].ID != receipt.Replacement.ID || receipt.Outcomes[0].ActivityID != claim.ActivityID {
		return receipt, fmt.Errorf("wrong recovery record for %s (starts=%d, retries=%d, reason=%q)", expectedReason, starts, retries, receipt.Retry.Reason)
	}
	return receipt, nil
}
