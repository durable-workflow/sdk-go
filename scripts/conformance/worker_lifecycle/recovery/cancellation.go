package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/client"
	"go.durable-workflow.com/sdk/worker"
	"go.durable-workflow.com/sdk/workflow"
)

const cancellationCase = "cancellation_latency"

var (
	cancelWorkflowRef = dw.Workflow[dw.Unit, string]("lifecycle.cancellation-latency")
	cancelActivityRef = dw.Activity[dw.Unit, string]("lifecycle.cancellation-latency.activity")
)

// The Go SDK's stop budget for a running callback after the Server delivers
// cancellation, from go.durable-workflow.com/sdk/worker: the activity
// observation interval (activityObservationInterval, 250 ms), the status
// request timeout (1 s) and the callback stop grace (activityStopGrace,
// 500 ms).
var cancellationBudget = map[string]int64{
	"observation_interval_ms":        250,
	"observation_request_timeout_ms": 1000,
	"callback_cleanup_timeout_ms":    500,
}

type cancellationClock struct {
	origin time.Time
	mu     sync.Mutex
	points map[string]int64
}

func (clock *cancellationClock) mark(point string) {
	clock.mu.Lock()
	defer clock.mu.Unlock()
	if _, seen := clock.points[point]; !seen {
		clock.points[point] = time.Since(clock.origin).Milliseconds()
	}
}

// cancellationObserver records the first canonical delivery on the workflow
// worker and the first stopping observation on the activity worker.
type cancellationObserver struct {
	clock    *cancellationClock
	observed atomic.Bool
}

func (observer *cancellationObserver) RoundTrip(request *http.Request) (*http.Response, error) {
	response, err := http.DefaultTransport.RoundTrip(request)
	if err != nil || response.StatusCode < 200 || response.StatusCode >= 300 {
		return response, err
	}
	path := request.URL.Path
	delivery := strings.HasSuffix(path, "/deliver-cancellation")
	status := strings.HasPrefix(path, "/api/worker/activity-tasks/") && strings.HasSuffix(path, "/status")
	if !delivery && !status {
		return response, nil
	}
	body, readErr := io.ReadAll(io.LimitReader(response.Body, (1<<20)+1))
	closeErr := response.Body.Close()
	if readErr != nil || closeErr != nil || len(body) > 1<<20 {
		return nil, errors.Join(readErr, closeErr, errors.New("invalid cancellation response"))
	}
	response.Body = io.NopCloser(bytes.NewReader(body))
	var reply struct {
		Delivered       bool   `json:"delivered"`
		Reason          string `json:"reason"`
		CancelRequested bool   `json:"cancel_requested"`
		CanContinue     *bool  `json:"can_continue"`
	}
	if json.Unmarshal(body, &reply) != nil {
		return response, nil
	}
	if delivery && (reply.Delivered || reply.Reason == "cancellation_waiting_for_activity") {
		observer.clock.mark("canonical_delivery")
	}
	if status && reply.CancelRequested && reply.CanContinue != nil && !*reply.CanContinue {
		observer.observed.Store(true)
	}
	return response, nil
}

type cancellationReceipt struct {
	RunID       string           `json:"run_id"`
	ActivityID  string           `json:"activity_id"`
	Original    attempt          `json:"original_attempt"`
	Outcomes    []outcome        `json:"terminal_outcomes"`
	Timeline    map[string]int64 `json:"timeline_ms"`
	Observation map[string]bool  `json:"observation"`
	Budget      map[string]int64 `json:"budget_ms"`
}

func qualifyCancellation(endpoint, token string) (err error) {
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()
	clock := &cancellationClock{origin: time.Now(), points: make(map[string]int64)}
	queue := "lifecycle-cancellation-" + rand.Text()
	httpClient := &http.Client{Timeout: 3 * time.Second}
	sdk, err := client.New(client.Config{Endpoint: endpoint, Token: token, HTTPClient: httpClient})
	if err != nil {
		return err
	}

	var workflows worker.Registry
	if err := worker.RegisterWorkflow(&workflows, cancelWorkflowRef, func(wctx workflow.Context, _ dw.Unit) (string, error) {
		return workflow.CallActivityWithOptions(wctx, cancelActivityRef, dw.Unit{}, workflow.ActivityOptions{
			StartToCloseTimeout: 60 * time.Second,
			RetryPolicy:         &workflow.ActivityRetryPolicy{MaxAttempts: 1},
			CancellationPolicy:  workflow.ActivityCancellationWaitForStop,
		})
	}); err != nil {
		return err
	}
	var callbacks atomic.Int64
	started := make(chan struct{})
	var activities worker.Registry
	if err := worker.RegisterActivity(&activities, cancelActivityRef, func(activityCtx context.Context, _ dw.Unit) (string, error) {
		if callbacks.Add(1) == 1 {
			clock.mark("callback_started")
			close(started)
		}
		<-activityCtx.Done()
		clock.mark("callback_stopped")
		return "", context.Cause(activityCtx)
	}); err != nil {
		return err
	}

	workflowObserver := &cancellationObserver{clock: clock}
	activityObserver := &cancellationObserver{clock: clock}
	owner := queue + "-activity"
	workflowWorker := worker.New(&workflows, worker.RegistrationConfig{
		Endpoint: endpoint, Token: token, TaskQueue: queue, WorkerID: queue + "-workflow",
		HTTPClient: &http.Client{Transport: workflowObserver},
	})
	activityWorker := worker.New(&activities, worker.RegistrationConfig{
		Endpoint: endpoint, Token: token, TaskQueue: queue, WorkerID: owner,
		HTTPClient: &http.Client{Transport: activityObserver},
	})
	workers, stopWorkers := context.WithCancel(ctx)
	var running sync.WaitGroup
	for _, runner := range []*worker.Worker{workflowWorker, activityWorker} {
		running.Add(1)
		go func(runner *worker.Worker) {
			defer running.Done()
			_ = runner.Run(workers)
		}(runner)
	}
	defer func() {
		stopWorkers()
		running.Wait()
		for _, runner := range []*worker.Worker{workflowWorker, activityWorker} {
			stop, cancelStop := context.WithTimeout(context.Background(), 5*time.Second)
			err = errors.Join(err, runner.Stop(stop))
			cancelStop()
		}
	}()

	handle, err := client.Start(ctx, sdk, cancelWorkflowRef, client.StartOptions{WorkflowID: queue, TaskQueue: queue}, dw.Unit{})
	if err != nil {
		return err
	}
	select {
	case <-started:
	case <-ctx.Done():
		return fmt.Errorf("wait for the activity callback: %w", ctx.Err())
	}
	if _, err := handle.RequestCancellation(ctx, client.CancellationOptions{
		Reason: "worker lifecycle cancellation latency", CleanupTimeout: 30 * time.Second,
	}); err != nil {
		return err
	}
	clock.mark("request_accepted")
	if _, err := handle.Result(ctx); err == nil {
		return errors.New("the cancelled workflow returned a result")
	}

	receipt, err := readCancellation(ctx, httpClient, endpoint, token, handle.WorkflowID, handle.RunID, owner)
	if err != nil {
		return err
	}
	clock.mu.Lock()
	receipt.Timeline = clock.points
	clock.mu.Unlock()
	for _, point := range []string{"callback_started", "request_accepted", "canonical_delivery", "callback_stopped"} {
		if _, ok := receipt.Timeline[point]; !ok {
			return fmt.Errorf("cancellation timeline is missing %s", point)
		}
	}
	if !activityObserver.observed.Load() {
		return errors.New("the activity worker never observed a stopping cancellation status")
	}
	receipt.Original.Callbacks = int(callbacks.Load())
	receipt.Observation = map[string]bool{"cancel_requested": true, "can_continue": false}
	receipt.Budget = cancellationBudget
	return json.NewEncoder(os.Stdout).Encode(receipt)
}

func readCancellation(ctx context.Context, connection *http.Client, endpoint, token, workflowID, runID, owner string) (cancellationReceipt, error) {
	receipt := cancellationReceipt{RunID: runID}
	var bundle struct {
		Complete bool `json:"history_complete"`
		Events   []struct {
			Kind    string               `json:"type"`
			Payload activityEventPayload `json:"payload"`
		} `json:"history_events"`
	}
	if err := getHistory(ctx, connection, historyPath(endpoint, workflowID, runID)+"/export", token, &bundle); err != nil {
		return receipt, err
	}
	if !bundle.Complete {
		return receipt, errors.New("expected complete cancellation history")
	}
	var starts int
	for _, event := range bundle.Events {
		payload := event.Payload
		switch event.Kind {
		case "ActivityStarted":
			starts++
			receipt.ActivityID = payload.ActivityID
			receipt.Original = attempt{ID: payload.AttemptID, Number: payload.Number, Owner: payload.Task.Owner}
		case "ActivityCancelled":
			receipt.Outcomes = append(receipt.Outcomes, outcome{ID: payload.AttemptID, RunID: runID, ActivityID: payload.ActivityID, Kind: "cancelled"})
		case "ActivityCompleted", "ActivityFailed", "ActivityTimedOut", "ActivityRetryScheduled":
			return receipt, fmt.Errorf("unexpected %s during cancellation", event.Kind)
		}
	}
	if starts != 1 || receipt.Original.Number != 1 || receipt.Original.Owner != owner || len(receipt.Outcomes) != 1 ||
		receipt.Outcomes[0].ID != receipt.Original.ID || receipt.Outcomes[0].ActivityID != receipt.ActivityID {
		return receipt, errors.New("history did not record one cancellation of the original attempt")
	}
	return receipt, nil
}
