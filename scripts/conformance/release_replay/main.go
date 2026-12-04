package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/client"
	"go.durable-workflow.com/sdk/worker"
	"go.durable-workflow.com/sdk/workflow"
)

type input struct{ Value string }

var greeting = dw.Activity[input, string]("qualification.release-replay.greet")
var answer = dw.Signal[input]("qualification.release-replay.answer")

type scenario struct {
	ref             dw.WorkflowRef[input, string]
	registry        *worker.Registry
	checkpointEvent string
	result          string
	requiredEvents  []string
}

func loadScenario(name string) (scenario, error) {
	fixture := scenario{
		ref:      dw.Workflow[input, string]("qualification.release-replay." + name),
		registry: &worker.Registry{},
	}
	var handler func(workflow.Context, input) (string, error)
	switch name {
	case "single-activity":
		fixture.checkpointEvent = "ActivityCompleted"
		fixture.result = "Hello, replay!"
		fixture.requiredEvents = []string{"ActivityScheduled"}
		handler = func(ctx workflow.Context, arg input) (string, error) {
			return workflow.CallActivity(ctx, greeting, arg)
		}
		if err := worker.RegisterActivity(fixture.registry, greeting, func(_ context.Context, arg input) (string, error) {
			return "Hello, " + arg.Value + "!", nil
		}); err != nil {
			return scenario{}, err
		}
	case "signal-wait":
		fixture.checkpointEvent = "SignalWaitOpened"
		fixture.result = "replay signal"
		fixture.requiredEvents = []string{"SignalReceived", "SignalApplied"}
		handler = func(ctx workflow.Context, _ input) (string, error) {
			value, err := workflow.AwaitSignal(ctx, answer)
			return value.Value, err
		}
	case "condition-timeout":
		fixture.checkpointEvent = "ConditionWaitOpened"
		fixture.result = "timed out"
		fixture.requiredEvents = []string{"TimerScheduled", "TimerFired"}
		handler = func(ctx workflow.Context, _ input) (string, error) {
			options := workflow.ConditionOptions{Key: "fixture.ready", Revision: "v1", Timeout: time.Second}
			ready, err := workflow.AwaitCondition(ctx, options, func() bool { return false })
			if ready {
				return "", errors.New("the fixture condition unexpectedly became true")
			}
			return "timed out", err
		}
	default:
		return scenario{}, fmt.Errorf("unknown replay family %q", name)
	}
	if err := worker.RegisterWorkflow(fixture.registry, fixture.ref, handler); err != nil {
		return scenario{}, err
	}
	if fixture.checkpointEvent == "SignalWaitOpened" {
		if err := worker.RegisterSignal(fixture.registry, fixture.ref, answer, func(workflow.Context, input) error {
			return nil
		}); err != nil {
			return scenario{}, err
		}
	}
	return fixture, nil
}

type checkpoint struct {
	WorkflowID string `json:"workflow_id"`
	RunID      string `json:"run_id"`
	Sequence   int64  `json:"checkpoint_history_sequence"`
}

type event struct {
	Kind     string `json:"type"`
	Sequence int64  `json:"sequence"`
	Payload  struct {
		ConditionWaitID string `json:"condition_wait_id"`
		TimerID         string `json:"timer_id"`
		TimerKind       string `json:"timer_kind"`
	} `json:"payload"`
}

type history struct {
	Complete bool    `json:"history_complete"`
	Events   []event `json:"history_events"`
}

func validateConditionTimeout(events map[string]event) error {
	opened := events["ConditionWaitOpened"]
	scheduled := events["TimerScheduled"]
	fired := events["TimerFired"]
	completed := events["WorkflowCompleted"]
	if opened.Payload.ConditionWaitID == "" || scheduled.Payload.TimerID == "" ||
		scheduled.Payload.ConditionWaitID != opened.Payload.ConditionWaitID ||
		fired.Payload.ConditionWaitID != opened.Payload.ConditionWaitID ||
		fired.Payload.TimerID != scheduled.Payload.TimerID ||
		scheduled.Payload.TimerKind != "condition_timeout" || fired.Payload.TimerKind != "condition_timeout" ||
		opened.Sequence >= scheduled.Sequence || scheduled.Sequence >= fired.Sequence || fired.Sequence >= completed.Sequence {
		return errors.New("the recorded condition timeout did not fire for the checkpoint wait before completion")
	}
	return nil
}

func advance(ctx context.Context, step func(context.Context) (bool, error)) error {
	tick := time.NewTicker(30 * time.Millisecond)
	defer tick.Stop()
	for {
		worked, err := step(ctx)
		if worked || err != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-tick.C:
		}
	}
}

func fetchHistory(ctx context.Context, endpoint, token string, selected checkpoint) ([]byte, history, error) {
	path := "/api/workflows/" + url.PathEscape(selected.WorkflowID) + "/runs/" + url.PathEscape(selected.RunID) + "/history/export"
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimRight(endpoint, "/")+path, nil)
	if err != nil {
		return nil, history{}, err
	}
	request.Header.Set("Authorization", "Bearer "+token)
	request.Header.Set("X-Namespace", "default")
	request.Header.Set("X-Durable-Workflow-Control-Plane-Version", "2")
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		return nil, history{}, err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return nil, history{}, fmt.Errorf("history export returned HTTP %d", response.StatusCode)
	}
	data, err := io.ReadAll(io.LimitReader(response.Body, 4<<20))
	if err != nil {
		return nil, history{}, err
	}
	var export history
	if err := json.Unmarshal(data, &export); err != nil {
		return nil, history{}, err
	}
	return data, export, nil
}

func live(ctx context.Context, mode, key, path string, fixture scenario) (err error) {
	endpoint, token := os.Getenv("DW_ENDPOINT"), os.Getenv("DW_AUTH_TOKEN")
	if endpoint == "" || token == "" {
		return errors.New("the fixture endpoint and runtime token are required")
	}
	sdk, err := client.New(client.Config{Endpoint: endpoint, Token: token})
	if err != nil {
		return err
	}
	registration, err := worker.Register(ctx, fixture.registry, worker.RegistrationConfig{
		Endpoint: endpoint, Token: token, TaskQueue: key, WorkerID: key + "-" + mode,
	})
	if err != nil {
		return err
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		err = errors.Join(err, registration.Deregister(cleanup))
	}()

	if mode == "write" {
		return writeCheckpoint(ctx, sdk, registration, endpoint, token, key, path, fixture)
	}
	return resumeCheckpoint(ctx, sdk, registration, endpoint, token, key, path, fixture)
}

func writeCheckpoint(ctx context.Context, sdk *client.Client, registration *worker.Registration, endpoint, token, key, path string, fixture scenario) error {
	handle, err := client.Start(ctx, sdk, fixture.ref, client.StartOptions{WorkflowID: key, TaskQueue: key}, input{Value: "replay"})
	if err != nil {
		return err
	}
	if err := advance(ctx, registration.RunOneWorkflow); err != nil {
		return err
	}
	if fixture.checkpointEvent == "ActivityCompleted" {
		if err := advance(ctx, registration.RunOneActivity); err != nil {
			return err
		}
	}
	selected := checkpoint{WorkflowID: handle.WorkflowID, RunID: handle.RunID}
	_, export, err := fetchHistory(ctx, endpoint, token, selected)
	if err != nil {
		return err
	}
	for _, event := range export.Events {
		if event.Kind == fixture.checkpointEvent {
			selected.Sequence = event.Sequence
			break
		}
	}
	if selected.Sequence <= 0 {
		return fmt.Errorf("history does not contain the persisted %s checkpoint", fixture.checkpointEvent)
	}
	encoded, err := json.Marshal(selected)
	if err != nil {
		return err
	}
	return os.WriteFile(path+".checkpoint.json", encoded, 0600)
}

func resumeCheckpoint(ctx context.Context, sdk *client.Client, registration *worker.Registration, endpoint, token, key, path string, fixture scenario) error {
	encoded, err := os.ReadFile(path + ".checkpoint.json")
	if err != nil {
		return err
	}
	var selected checkpoint
	if err := json.Unmarshal(encoded, &selected); err != nil {
		return err
	}
	if selected.WorkflowID != key || selected.RunID == "" || selected.Sequence <= 0 {
		return errors.New("checkpoint does not match the selected fixture run")
	}
	handle, err := client.SelectRun[string](sdk, selected.WorkflowID, selected.RunID)
	if err != nil {
		return err
	}
	if fixture.checkpointEvent == "SignalWaitOpened" {
		if err := client.Signal(ctx, handle, answer, input{Value: "replay signal"}); err != nil {
			return err
		}
	}
	if err := advance(ctx, registration.RunOneWorkflow); err != nil {
		return err
	}
	result, err := handle.Result(ctx)
	if err != nil {
		return err
	}
	if result != fixture.result {
		return fmt.Errorf("fixture result %q differs from %q", result, fixture.result)
	}
	data, export, err := fetchHistory(ctx, endpoint, token, selected)
	if err != nil {
		return err
	}
	if err := validateResumedHistory(export, selected, fixture); err != nil {
		return err
	}
	if err := os.WriteFile(path+".history.json", data, 0600); err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(struct {
		Result string `json:"result"`
		Events int    `json:"events"`
	}{result, len(export.Events)})
}

func validateResumedHistory(export history, selected checkpoint, fixture scenario) error {
	if !export.Complete {
		return errors.New("terminal fixture history export is incomplete")
	}
	counts := make(map[string]int)
	events := make(map[string]event)
	var sameCheckpoint bool
	for _, event := range export.Events {
		counts[event.Kind]++
		events[event.Kind] = event
		if event.Kind == fixture.checkpointEvent && event.Sequence == selected.Sequence {
			sameCheckpoint = true
		}
	}
	if !sameCheckpoint || counts["WorkflowCompleted"] != 1 || counts[fixture.checkpointEvent] != 1 {
		return errors.New("resumed history changed its checkpoint or terminal outcome")
	}
	for _, kind := range fixture.requiredEvents {
		if counts[kind] != 1 {
			return fmt.Errorf("expected one %s event, got %d", kind, counts[kind])
		}
	}
	if fixture.checkpointEvent == "ConditionWaitOpened" {
		return validateConditionTimeout(events)
	}
	return nil
}

func run(ctx context.Context, args []string) error {
	if len(args) < 3 {
		return errors.New("usage: fixture replay FAMILY EXPORT, or fixture (write|resume) FAMILY WORKFLOW_ID OUTPUT_PREFIX")
	}
	fixture, err := loadScenario(args[1])
	if err != nil {
		return err
	}
	if args[0] == "replay" && len(args) == 3 {
		content, err := os.ReadFile(args[2])
		if err != nil {
			return err
		}
		return worker.ReplayExport(ctx, fixture.registry, content)
	}
	if len(args) == 4 && (args[0] == "write" || args[0] == "resume") {
		return live(ctx, args[0], args[2], args[3], fixture)
	}
	return errors.New("usage: fixture replay FAMILY EXPORT, or fixture (write|resume) FAMILY WORKFLOW_ID OUTPUT_PREFIX")
}

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 35*time.Second)
	defer cancel()
	if err := run(ctx, os.Args[1:]); err != nil {
		log.Fatal(err)
	}
}
