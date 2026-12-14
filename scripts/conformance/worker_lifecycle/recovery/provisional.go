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
	"os/exec"
	"slices"
	"sync/atomic"
	"syscall"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/client"
	"go.durable-workflow.com/sdk/worker"
	"go.durable-workflow.com/sdk/workflow"
)

const (
	negotiationCase       = "negotiation"
	provisionalCase       = "shutdown_provisional_delivery"
	provisionalExpiryCase = "shutdown_provisional_expiry"
	deliveryCapability    = "activity_delivery_release_v1"
)

// negotiationObserver records whether a registration offered provisional
// activity delivery and whether the Server confirmed it.
type negotiationObserver struct {
	offered, confirmed atomic.Bool
}

func (observer *negotiationObserver) RoundTrip(req *http.Request) (*http.Response, error) {
	register := req.Method == http.MethodPost && req.URL.Path == "/api/worker/register"
	if register && req.Body != nil {
		body, err := io.ReadAll(io.LimitReader(req.Body, 1<<20))
		if err != nil {
			return nil, err
		}
		req.Body = io.NopCloser(bytes.NewReader(body))
		var offer struct {
			Capabilities []string `json:"capabilities"`
		}
		if json.Unmarshal(body, &offer) == nil && slices.Contains(offer.Capabilities, deliveryCapability) {
			observer.offered.Store(true)
		}
	}
	response, err := http.DefaultTransport.RoundTrip(req)
	if err != nil || !register || response.StatusCode >= http.StatusMultipleChoices {
		return response, err
	}
	body, err := io.ReadAll(io.LimitReader(response.Body, 1<<20))
	closeErr := response.Body.Close()
	if err != nil || closeErr != nil {
		return nil, errors.Join(err, closeErr)
	}
	response.Body = io.NopCloser(bytes.NewReader(body))
	var reply struct {
		Capabilities struct {
			Delivery struct {
				Supported bool `json:"supported"`
				Version   int  `json:"version"`
			} `json:"activity_delivery_release_v1"`
		} `json:"server_capabilities"`
	}
	if json.Unmarshal(body, &reply) == nil {
		observer.confirmed.Store(reply.Capabilities.Delivery.Supported && reply.Capabilities.Delivery.Version == 1)
	}
	return response, nil
}

// qualifyNegotiation registers an activity worker and reports whether it
// negotiated provisional delivery, which selects the lifecycle matrix.
func qualifyNegotiation(endpoint, token string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	queue := "lifecycle-negotiation-" + rand.Text()
	var activities worker.Registry
	if err := worker.RegisterActivity(&activities, activityRef, func(context.Context, dw.Unit) (string, error) {
		return "", nil
	}); err != nil {
		return err
	}
	observer := &negotiationObserver{}
	registration, err := worker.Register(ctx, &activities, pollImmediately(workerConfig{
		Endpoint: endpoint, Token: token, TaskQueue: queue, WorkerID: queue,
		HTTPClient: &http.Client{Transport: observer},
	}))
	if err != nil {
		return err
	}
	if err := deregister(ctx, registration); err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(map[string]bool{
		deliveryCapability: observer.offered.Load() && observer.confirmed.Load(),
	})
}

type provisionalAttempt struct {
	ID        string `json:"id"`
	Number    int    `json:"number"`
	Owner     string `json:"owner"`
	Callbacks int    `json:"callbacks"`
}

type provisionalRelease struct {
	AttemptID string `json:"attempt_id"`
	Owner     string `json:"owner"`
	Outcome   string `json:"outcome"`
}

type provisionalReceipt struct {
	RunID            string              `json:"run_id"`
	ActivityID       string              `json:"activity_id"`
	Original         provisionalAttempt  `json:"original_attempt"`
	Replacement      provisionalAttempt  `json:"replacement_attempt"`
	Release          *provisionalRelease `json:"release,omitempty"`
	MaxAttempts      int                 `json:"max_attempts"`
	ActivityStarts   int                 `json:"activity_starts"`
	ScheduledRetries int                 `json:"scheduled_retries"`
	ExitStatus       *int                `json:"exit_status,omitempty"`
	Outcomes         []outcome           `json:"terminal_outcomes"`
	Timeline         map[string]int64    `json:"timeline_ms"`
}

// qualifyProvisional runs one provisional delivery case: a held reply that
// SIGTERM turns into a release, or a held reply whose worker is killed so the
// reservation expires.
func qualifyProvisional(endpoint, token, mode string) (err error) {
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()
	origin := time.Now()
	elapsed := func() int64 { return time.Since(origin).Milliseconds() }
	queue := "lifecycle-provisional-" + rand.Text()
	httpClient := &http.Client{Timeout: 3 * time.Second}
	sdk, err := client.New(client.Config{Endpoint: endpoint, Token: token, HTTPClient: httpClient})
	if err != nil {
		return err
	}
	const maxAttempts = 1
	var workflows worker.Registry
	if err := worker.RegisterWorkflow(&workflows, workflowRef, func(wctx workflow.Context, _ dw.Unit) (string, error) {
		return workflow.CallActivityWithOptions(wctx, activityRef, dw.Unit{}, workflow.ActivityOptions{
			RetryPolicy: &workflow.ActivityRetryPolicy{MaxAttempts: maxAttempts},
		})
	}); err != nil {
		return err
	}
	driver, err := register(ctx, endpoint, token, queue, queue+"-driver", &workflows)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, deregister(ctx, driver)) }()
	handle, err := client.Start(ctx, sdk, workflowRef, client.StartOptions{WorkflowID: queue, TaskQueue: queue}, dw.Unit{})
	if err != nil {
		return err
	}
	if err := runOne(ctx, driver.RunOneWorkflow); err != nil {
		return fmt.Errorf("schedule provisional activity: %w", err)
	}

	claim, release, exitStatus, timeline, err := observeProvisional(ctx, queue, mode, elapsed)
	if err != nil {
		return err
	}
	if claim.Owner != queue+"-original" || claim.RunID != handle.RunID || claim.AttemptID == "" || claim.ActivityID == "" ||
		claim.Number != 1 || !claim.AdmissionRequired {
		return errors.New("the original poll was not a provisional delivery of the workflow's activity")
	}

	var activities worker.Registry
	var replacementCalls atomic.Int64
	if err := worker.RegisterActivity(&activities, activityRef, func(context.Context, dw.Unit) (string, error) {
		replacementCalls.Add(1)
		return result, nil
	}); err != nil {
		return err
	}
	replacementOwner := queue + "-replacement"
	timeline["replacement_started"] = elapsed()
	replacement, err := register(ctx, endpoint, token, queue, replacementOwner, &activities)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, deregister(ctx, replacement)) }()
	// The expired reservation returns to the queue on its own; until then
	// the replacement's polls are empty.
	if err := runOne(ctx, replacement.RunOneActivity); err != nil {
		return fmt.Errorf("replacement could not run the returned activity: %w", err)
	}
	timeline["outcome_recorded"] = elapsed()
	if err := runOne(ctx, driver.RunOneWorkflow); err != nil {
		return fmt.Errorf("finish the provisional workflow: %w", err)
	}
	output, err := handle.Result(ctx)
	if err != nil {
		return err
	}
	if output != result || replacementCalls.Load() != 1 {
		return errors.New("replacement did not produce the one expected result")
	}
	receipt, err := readProvisionalHistory(ctx, httpClient, endpoint, token, handle.WorkflowID, handle.RunID, claim, replacementOwner)
	if err != nil {
		return err
	}
	receipt.MaxAttempts = maxAttempts
	receipt.Replacement.Callbacks = int(replacementCalls.Load())
	receipt.Timeline = timeline
	if mode == provisionalCase {
		receipt.Release = release
		receipt.ExitStatus = &exitStatus
	}
	return json.NewEncoder(os.Stdout).Encode(receipt)
}

// observeProvisional starts the original worker, holds its provisional
// delivery and either drains it with SIGTERM or kills it.
func observeProvisional(ctx context.Context, queue, mode string, elapsed func() int64) (heldClaim, *provisionalRelease, int, map[string]int64, error) {
	timeline := make(map[string]int64)
	var claim heldClaim
	path, err := os.Executable()
	if err != nil {
		return claim, nil, 0, timeline, err
	}
	command := exec.CommandContext(ctx, path, "worker", queue)
	command.Stderr = os.Stderr
	input, err := command.StdinPipe()
	if err != nil {
		return claim, nil, 0, timeline, err
	}
	defer input.Close()
	output, err := command.StdoutPipe()
	if err != nil {
		return claim, nil, 0, timeline, err
	}
	defer output.Close()
	if err := command.Start(); err != nil {
		return claim, nil, 0, timeline, err
	}
	defer func() {
		if command.ProcessState == nil {
			_ = command.Process.Kill()
			_ = command.Wait()
		}
	}()
	decoder := json.NewDecoder(output)
	read := func(expected string) (workerEvent, error) {
		var observed workerEvent
		if err := decoder.Decode(&observed); err != nil {
			return observed, fmt.Errorf("observe %s: %w", expected, err)
		}
		if observed.Kind != expected {
			return observed, fmt.Errorf("expected %s, observed %s", expected, observed.Kind)
		}
		timeline[expected] = elapsed()
		return observed, nil
	}
	selected, err := read("claim")
	if err != nil {
		return claim, nil, 0, timeline, err
	}
	claim = selected.Claim
	if mode == provisionalExpiryCase {
		// Kill the worker with the reply still held: it neither admits nor
		// releases the delivery.
		if err := command.Process.Kill(); err != nil {
			return claim, nil, 0, timeline, err
		}
		var next workerEvent
		if err := decoder.Decode(&next); !errors.Is(err, io.EOF) {
			return claim, nil, 0, timeline, fmt.Errorf("unexpected worker observation after exit: %s (%v)", next.Kind, err)
		}
		_ = command.Wait()
		status, ok := command.ProcessState.Sys().(syscall.WaitStatus)
		if !ok || !status.Signaled() || status.Signal() != syscall.SIGKILL {
			return claim, nil, 0, timeline, errors.New("original worker stopped without the selected fixture signal")
		}
		timeline["process_stopped"] = elapsed()
		return claim, nil, 0, timeline, nil
	}
	timeline["sigterm"] = elapsed()
	if err := command.Process.Signal(syscall.SIGTERM); err != nil {
		return claim, nil, 0, timeline, err
	}
	if _, err := read("drain_started"); err != nil {
		return claim, nil, 0, timeline, err
	}
	if _, err := input.Write([]byte{1}); err != nil {
		return claim, nil, 0, timeline, err
	}
	if _, err := read("reply_released"); err != nil {
		return claim, nil, 0, timeline, err
	}
	acknowledged, err := read("release_acknowledged")
	if err != nil {
		return claim, nil, 0, timeline, err
	}
	if _, err := read("deregistered"); err != nil {
		return claim, nil, 0, timeline, err
	}
	stopped, err := read("worker_stopped")
	if err != nil {
		return claim, nil, 0, timeline, err
	}
	if stopped.Callbacks != 0 {
		return claim, nil, 0, timeline, errors.New("the original worker ran the provisional delivery")
	}
	if err := command.Wait(); err != nil {
		return claim, nil, 0, timeline, fmt.Errorf("original worker: %w", err)
	}
	timeline["exit"] = elapsed()
	delete(timeline, "deregistered")
	delete(timeline, "worker_stopped")
	return claim, acknowledged.Release, command.ProcessState.ExitCode(), timeline, nil
}

func readProvisionalHistory(ctx context.Context, connection *http.Client, endpoint, token, workflowID, runID string, claim heldClaim, replacementOwner string) (provisionalReceipt, error) {
	receipt := provisionalReceipt{
		RunID: runID, ActivityID: claim.ActivityID,
		Original: provisionalAttempt{ID: claim.AttemptID, Number: claim.Number, Owner: claim.Owner},
	}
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
	for _, event := range bundle.Events {
		payload := event.Payload
		if payload.ActivityID != claim.ActivityID && payload.ActivityID != "" {
			return receipt, fmt.Errorf("the activity identity changed at %s", event.Kind)
		}
		switch event.Kind {
		case "ActivityStarted":
			receipt.ActivityStarts++
			receipt.Replacement = provisionalAttempt{ID: payload.AttemptID, Number: payload.Number, Owner: payload.Task.Owner}
		case "ActivityRetryScheduled":
			receipt.ScheduledRetries++
		case "ActivityCompleted":
			receipt.Outcomes = append(receipt.Outcomes, outcome{ID: payload.AttemptID, RunID: runID, ActivityID: payload.ActivityID, Kind: "completed"})
		case "ActivityFailed", "ActivityCancelled", "ActivityTimedOut":
			return receipt, fmt.Errorf("unexpected terminal activity event %s", event.Kind)
		}
	}
	if receipt.ActivityStarts != 1 || receipt.ScheduledRetries != 0 || receipt.Replacement.Owner != replacementOwner ||
		receipt.Replacement.ID == "" || receipt.Replacement.ID == claim.AttemptID || receipt.Replacement.Number != 1 ||
		len(receipt.Outcomes) != 1 || receipt.Outcomes[0].ID != receipt.Replacement.ID {
		return receipt, fmt.Errorf("wrong provisional record (starts=%d, retries=%d)", receipt.ActivityStarts, receipt.ScheduledRetries)
	}
	return receipt, nil
}
