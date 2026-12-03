// Command sigterm exercises an activity worker draining on SIGTERM against a
// disposable Native server. It writes one shared lifecycle case to stdout.
package main

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"os/signal"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	dw "github.com/durable-workflow/sdk-go"
	"github.com/durable-workflow/sdk-go/client"
	"github.com/durable-workflow/sdk-go/worker"
	"github.com/durable-workflow/sdk-go/workflow"
)

const completedValue = "drained activity"

var (
	workflowRef = dw.Workflow[dw.Unit, string]("lifecycle.sigterm")
	activityRef = dw.Activity[dw.Unit, string]("lifecycle.sigterm.activity")
)

func main() {
	endpoint, token := os.Getenv("DW_ENDPOINT"), os.Getenv("DW_AUTH_TOKEN")
	var err error
	switch {
	case len(os.Args) == 2 && os.Args[1] == "--sdk-build-info":
		err = writeSDKBuildInfo(os.Stdout)
	case endpoint == "":
		err = errors.New("DW_ENDPOINT must name a disposable Native server")
	case len(os.Args) == 3 && os.Args[1] == "worker":
		err = runActivityWorker(endpoint, token, os.Args[2])
	case len(os.Args) == 1:
		err = preflight(endpoint, token)
	default:
		err = errors.New("unexpected SIGTERM scenario arguments")
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func preflight(endpoint, token string) error {
	fixture, err := loadFixture(os.Getenv("DW_LIFECYCLE_FIXTURE"))
	if err != nil {
		return err
	}
	exitLimit := time.Duration(fixture.SIGTERM.ExitLimitMS) * time.Millisecond
	ctx, cancel := context.WithTimeout(context.Background(), exitLimit+15*time.Second)
	defer cancel()
	return runCase(ctx, endpoint, token, exitLimit)
}

type observation struct {
	Event     string `json:"event"`
	Polls     int64  `json:"polls,omitempty"`
	Callbacks int64  `json:"callbacks,omitempty"`
}

func runActivityWorker(endpoint, token, queue string) error {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM)
	defer stop()
	var output sync.Mutex
	writer := json.NewEncoder(os.Stdout)
	emit := func(event observation) error {
		output.Lock()
		defer output.Unlock()
		return writer.Encode(event)
	}
	go func() {
		<-ctx.Done()
		_ = emit(observation{Event: "drain_started"})
	}()

	release := make(chan error, 1)
	go func() {
		var command [1]byte
		_, err := io.ReadFull(os.Stdin, command[:])
		release <- err
	}()
	var callbacks atomic.Int64
	var registry worker.Registry
	if err := worker.RegisterActivity(&registry, activityRef, func(activityCtx context.Context, _ dw.Unit) (string, error) {
		callbacks.Add(1)
		if err := emit(observation{Event: "callback_started"}); err != nil {
			return "", err
		}
		select {
		case <-activityCtx.Done():
			return "", activityCtx.Err()
		case err := <-release:
			return completedValue, err
		}
	}); err != nil {
		return err
	}
	transport := &observingTransport{ctx: ctx, emit: emit}
	runner := worker.New(&registry, worker.RegistrationConfig{
		Endpoint: endpoint, Token: token, TaskQueue: queue, WorkerID: queue + "-activity",
		HTTPClient: &http.Client{Transport: transport},
	})
	if err := runner.Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
		return err
	}
	if err := runner.Stop(context.Background()); err != nil {
		return err
	}
	return emit(observation{Event: "worker_stopped", Polls: transport.polls.Load(), Callbacks: callbacks.Load()})
}

// Measure polls at the HTTP boundary. Confirm the accepted completion against
// canonical history separately from the worker-side response observation.
type observingTransport struct {
	ctx   context.Context
	emit  func(observation) error
	polls atomic.Int64
}

func (o *observingTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	path := req.URL.Path
	if o.ctx.Err() != nil && path == "/api/worker/activity-tasks/poll" {
		o.polls.Add(1)
	}
	response, err := http.DefaultTransport.RoundTrip(req)
	if err == nil && response.StatusCode == http.StatusOK &&
		strings.HasPrefix(path, "/api/worker/activity-tasks/") && strings.HasSuffix(path, "/complete") {
		_ = o.emit(observation{Event: "outcome_recorded"})
	}
	return response, err
}

func runCase(ctx context.Context, endpoint, token string, exitLimit time.Duration) (err error) {
	queue := "go-lifecycle-" + rand.Text()
	sdk, err := client.New(client.Config{Endpoint: endpoint, Token: token})
	if err != nil {
		return err
	}
	var registry worker.Registry
	if err := worker.RegisterWorkflow(&registry, workflowRef, func(wctx workflow.Context, _ dw.Unit) (string, error) {
		return workflow.CallActivity(wctx, activityRef, dw.Unit{})
	}); err != nil {
		return err
	}
	driver, err := worker.Register(ctx, &registry, worker.RegistrationConfig{
		Endpoint: endpoint, Token: token, TaskQueue: queue, WorkerID: queue + "-workflow",
	})
	if err != nil {
		return err
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 4*time.Second)
		defer cancel()
		err = errors.Join(err, driver.Deregister(cleanup))
	}()
	handle, err := client.Start(ctx, sdk, workflowRef, client.StartOptions{WorkflowID: queue, TaskQueue: queue}, dw.Unit{})
	if err != nil {
		return err
	}
	if err := runWorkflowTask(ctx, driver); err != nil {
		return err
	}

	receipt, err := observeDrain(ctx, queue, exitLimit)
	if err != nil {
		return err
	}
	if err := runWorkflowTask(ctx, driver); err != nil {
		return err
	}
	result, err := handle.Result(ctx)
	if err != nil {
		return err
	}
	if result != completedValue {
		return errors.New("workflow returned an unexpected activity result")
	}
	if err := receipt.readHistory(ctx, endpoint, token, handle.WorkflowID, handle.RunID, queue+"-activity"); err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(receipt)
}

func runWorkflowTask(ctx context.Context, driver *worker.Registration) error {
	for {
		worked, err := driver.RunOneWorkflow(ctx)
		if err != nil || worked {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(50 * time.Millisecond):
		}
	}
}

func observeDrain(ctx context.Context, queue string, exitLimit time.Duration) (drainReceipt, error) {
	receipt := drainReceipt{Timeline: make(map[string]int64)}
	path, err := os.Executable()
	if err != nil {
		return receipt, err
	}
	command := exec.CommandContext(ctx, path, "worker", queue)
	command.Stderr = os.Stderr
	input, err := command.StdinPipe()
	if err != nil {
		return receipt, err
	}
	defer input.Close()
	output, err := command.StdoutPipe()
	if err != nil {
		return receipt, err
	}
	defer output.Close()
	start := time.Now()
	if err := command.Start(); err != nil {
		return receipt, err
	}
	defer func() {
		if command.ProcessState == nil {
			_ = command.Process.Kill()
			_ = command.Wait()
		}
	}()
	decoder := json.NewDecoder(output)
	read := func(event string) (observation, error) {
		var observed observation
		if err := decoder.Decode(&observed); err != nil {
			return observed, fmt.Errorf("observe %s: %w", event, err)
		}
		if event != observed.Event {
			return observed, fmt.Errorf("expected worker observation %s", event)
		}
		receipt.Timeline[event] = time.Since(start).Milliseconds()
		return observed, nil
	}
	if _, err := read("callback_started"); err != nil {
		return receipt, err
	}
	receipt.Timeline["sigterm"] = time.Since(start).Milliseconds()
	if err := command.Process.Signal(syscall.SIGTERM); err != nil {
		return receipt, err
	}
	if _, err := read("drain_started"); err != nil {
		return receipt, err
	}
	if _, err := input.Write([]byte{1}); err != nil {
		return receipt, err
	}
	if _, err := read("outcome_recorded"); err != nil {
		return receipt, err
	}
	stopped, err := read("worker_stopped")
	if err != nil {
		return receipt, err
	}
	delete(receipt.Timeline, "worker_stopped")
	if err := command.Wait(); err != nil {
		return receipt, err
	}
	receipt.Timeline["exit"] = time.Since(start).Milliseconds()
	receipt.ExitStatus = command.ProcessState.ExitCode()
	receipt.Polls = stopped.Polls
	receipt.Original.Callbacks = stopped.Callbacks
	elapsed := receipt.Timeline["exit"] - receipt.Timeline["sigterm"]
	if receipt.Polls != 0 || receipt.Original.Callbacks != 1 || elapsed > exitLimit.Milliseconds() {
		return receipt, errors.New("worker did not drain within the shared lifecycle limits")
	}
	return receipt, nil
}

type drainReceipt struct {
	RunID      string           `json:"run_id"`
	ActivityID string           `json:"activity_id"`
	Original   originalAttempt  `json:"original_attempt"`
	Outcomes   []durableOutcome `json:"terminal_outcomes"`
	ExitStatus int              `json:"exit_status"`
	Polls      int64            `json:"new_polls_after_drain_starts"`
	Timeline   map[string]int64 `json:"timeline_ms"`
}

type originalAttempt struct {
	ID        string `json:"id"`
	Owner     string `json:"owner"`
	Number    int    `json:"number"`
	Callbacks int64  `json:"callbacks"`
}

type durableOutcome struct {
	RunID      string `json:"run_id"`
	ActivityID string `json:"activity_id"`
	AttemptID  string `json:"attempt_id"`
	Kind       string `json:"kind"`
}

func (receipt *drainReceipt) readHistory(ctx context.Context, endpoint, token, workflowID, runID, owner string) error {
	path := "/api/workflows/" + url.PathEscape(workflowID) + "/runs/" + url.PathEscape(runID) + "/history/export"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimRight(endpoint, "/")+path, nil)
	if err != nil {
		return err
	}
	req.Header.Set("X-Namespace", "default")
	req.Header.Set("X-Durable-Workflow-Control-Plane-Version", "2")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	response, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return fmt.Errorf("export lifecycle history: HTTP %d", response.StatusCode)
	}
	var export struct {
		Complete bool `json:"history_complete"`
		Events   []struct {
			Kind    string `json:"type"`
			Payload struct {
				ActivityID string `json:"activity_execution_id"`
				AttemptID  string `json:"activity_attempt_id"`
				Attempt    int    `json:"attempt_number"`
				Task       struct {
					Owner string `json:"lease_owner"`
				} `json:"task"`
			} `json:"payload"`
		} `json:"history_events"`
	}
	if err := json.NewDecoder(io.LimitReader(response.Body, 1<<20)).Decode(&export); err != nil {
		return err
	}
	if !export.Complete {
		return errors.New("incomplete lifecycle history")
	}
	var starts int
	for _, event := range export.Events {
		payload := event.Payload
		switch event.Kind {
		case "ActivityStarted":
			starts++
			receipt.ActivityID = payload.ActivityID
			receipt.Original.ID = payload.AttemptID
			receipt.Original.Owner = payload.Task.Owner
			receipt.Original.Number = payload.Attempt
		case "ActivityCompleted":
			receipt.Outcomes = append(receipt.Outcomes, durableOutcome{runID, payload.ActivityID, payload.AttemptID, "completed"})
		case "ActivityFailed", "ActivityCancelled", "ActivityTimedOut", "ActivityRetryScheduled":
			return fmt.Errorf("unexpected %s while draining", event.Kind)
		}
	}
	receipt.RunID = runID
	if starts != 1 || receipt.ActivityID == "" || receipt.Original.ID == "" || receipt.Original.Owner != owner || receipt.Original.Number != 1 ||
		len(receipt.Outcomes) != 1 || receipt.Outcomes[0].ActivityID != receipt.ActivityID || receipt.Outcomes[0].AttemptID != receipt.Original.ID {
		return errors.New("history did not record one original-attempt completion")
	}
	return nil
}
