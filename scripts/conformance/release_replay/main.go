package main

import (
	"bytes"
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
	"sync/atomic"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/client"
	"go.durable-workflow.com/sdk/worker"
	"go.durable-workflow.com/sdk/workflow"
)

type input struct{ Value string }

var greeting = dw.Activity[input, string]("qualification.release-replay.greet")
var answer = dw.Signal[input]("qualification.release-replay.answer")
var decide = dw.Update[input, string]("qualification.release-replay.decide")
var first = dw.Activity[input, bool]("fixture.first")
var second = dw.Activity[input, bool]("fixture.second")

type updateState struct{}

const updateRequestID = "recorded-replay-update"
const releasePatchID = "qualification.replay.version-marker"
const sagaFailureType = "ReleaseReplayChildFailure"

type scenario struct {
	ref             dw.WorkflowRef[input, string]
	registry        *worker.Registry
	checkpointEvent string
	result          string
	requiredEvents  []string
	activityTurns   int
	resumeTurns     int
	patchID         string
	legacyPatch     bool
	compensates     bool
	continuation    *atomic.Int32
	activityJoin    joinOutcome
	selection       selectionWinner
	parallelWait    bool
	parallelTimer   bool
	tracked         bool
}

func loadScenario(name, mode string) (scenario, error) {
	fixture := scenario{
		ref:         dw.Workflow[input, string]("qualification.release-replay." + name),
		registry:    &worker.Registry{},
		resumeTurns: 1,
	}
	var handler func(workflow.Context, input) (string, error)
	switch name {
	case "single-activity":
		fixture.tracked = true
		fixture.checkpointEvent = "ActivityCompleted"
		fixture.result = "Hello, replay!"
		fixture.requiredEvents = []string{"ActivityScheduled"}
		fixture.activityTurns = 1
		handler = func(ctx workflow.Context, arg input) (string, error) {
			return workflow.CallActivity(ctx, greeting, arg)
		}
		if err := worker.RegisterActivity(fixture.registry, greeting, func(_ context.Context, arg input) (string, error) {
			return "Hello, " + arg.Value + "!", nil
		}); err != nil {
			return scenario{}, err
		}
	case "reordered-activity-results":
		fixture.tracked = true
		// This is the workflow behind the shared reorder-after-checkpoint case.
		// The untouched control records both activities before its timer.
		fixture.ref = dw.Workflow[input, string]("fixture.ordered")
		fixture.checkpointEvent = "ActivityCompleted"
		fixture.result = "recorded result order"
		fixture.requiredEvents = []string{"TimerScheduled", "TimerFired"}
		fixture.activityTurns, fixture.resumeTurns = 2, 2
		handler = func(ctx workflow.Context, arg input) (string, error) {
			firstResult, err := workflow.CallActivity(ctx, first, arg)
			if err != nil {
				return "", err
			}
			if !firstResult {
				return "reordered results", workflow.Sleep(ctx, time.Second)
			}
			secondResult, err := workflow.CallActivity(ctx, second, arg)
			if err != nil {
				return "", err
			}
			if secondResult {
				return "", errors.New("unexpected second activity result")
			}
			return "recorded result order", workflow.Sleep(ctx, time.Second)
		}
		if err := worker.RegisterActivity(fixture.registry, first, func(context.Context, input) (bool, error) {
			return true, nil
		}); err != nil {
			return scenario{}, err
		}
		if err := worker.RegisterActivity(fixture.registry, second, func(context.Context, input) (bool, error) {
			return false, nil
		}); err != nil {
			return scenario{}, err
		}
	case "signal-wait":
		fixture.tracked = true
		fixture.checkpointEvent = "SignalWaitOpened"
		fixture.result = "replay signal"
		fixture.requiredEvents = []string{"SignalReceived", "SignalApplied"}
		handler = func(ctx workflow.Context, _ input) (string, error) {
			value, err := workflow.AwaitSignal(ctx, answer)
			return value.Value, err
		}
	case "condition-timeout":
		fixture.tracked = true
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
	case "update-wait":
		fixture.tracked = true
		fixture.checkpointEvent = "UpdateAccepted"
		fixture.result = "replay update"
		fixture.requiredEvents = []string{"SignalWaitOpened", "SignalApplied", "UpdateApplied", "UpdateCompleted"}
		handler = func(ctx workflow.Context, _ input) (string, error) {
			value := new(input)
			ctx = workflow.WithValue(ctx, updateState{}, value)
			_, err := workflow.AwaitSignal(ctx, answer)
			return value.Value, err
		}
	case "version-marker", "staged-patch-legacy", "deprecated-patch":
		fixture.tracked = true
		fixture.checkpointEvent = "VersionMarkerRecorded"
		fixture.requiredEvents = []string{"SignalWaitOpened", "SignalApplied"}
		fixture.result = "patched"
		fixture.patchID = releasePatchID
		if name == "staged-patch-legacy" {
			fixture.legacyPatch = true
			fixture.checkpointEvent = "SignalWaitOpened"
			fixture.requiredEvents = []string{"SignalApplied"}
			fixture.result = "legacy"
		}
		handler = versionMarkerHandler
		if name == "deprecated-patch" && mode != "write" {
			handler = deprecatedPatchHandler
		}
	case "saga-compensation":
		fixture.tracked = true
		fixture.checkpointEvent = "ChildRunFailed"
		fixture.requiredEvents = []string{"ChildWorkflowScheduled", "ChildRunStarted", "ActivityScheduled", "ActivityCompleted"}
		fixture.result = "compensated: replay"
		fixture.resumeTurns = 2
		fixture.compensates = true
		child := dw.Workflow[input, string]("qualification.release-replay.saga-child")
		compensate := dw.Activity[input, string]("qualification.release-replay.compensate")
		if err := worker.RegisterWorkflow(fixture.registry, child, func(workflow.Context, input) (string, error) {
			return "", &dw.ApplicationError{Type: sagaFailureType, Message: "fixture child failed", NonRetryable: true}
		}); err != nil {
			return scenario{}, err
		}
		if err := worker.RegisterActivity(fixture.registry, compensate, func(_ context.Context, arg input) (string, error) {
			return "compensated: " + arg.Value, nil
		}); err != nil {
			return scenario{}, err
		}
		handler = func(ctx workflow.Context, arg input) (string, error) {
			_, err := workflow.CallChildWorkflow(ctx, child, arg)
			var childFailure *dw.ChildWorkflowError
			var cause *dw.ApplicationError
			if !errors.As(err, &childFailure) || !errors.As(err, &cause) || cause.Type != sagaFailureType {
				return "", fmt.Errorf("expected the recorded child application failure, got %v", err)
			}
			return workflow.CallActivity(ctx, compensate, arg)
		}
	case continuationFamily:
		fixture.tracked = true
		fixture.checkpointEvent = "SignalWaitOpened"
		fixture.requiredEvents = []string{"SideEffectRecorded", "SignalReceived", "SignalApplied"}
		fixture.result = continuationResult
		fixture.continuation = new(atomic.Int32)
		handler = continuationHandler(fixture.continuation)
	case "activity-future-join", "activity-future-join-untracked",
		"activity-future-retry", "activity-future-retry-untracked",
		"activity-future-failure", "activity-future-failure-untracked":
		route, untracked := strings.CutSuffix(name, "-untracked")
		fixture.tracked = !untracked
		fixture.activityJoin = joinSuccess
		fixture.result = activityJoinResult
		switch route {
		case "activity-future-retry":
			fixture.activityJoin = joinRetry
		case "activity-future-failure":
			fixture.activityJoin = joinFailure
			fixture.result = activityJoinFailureResult
		}
		handler = activityJoinHandler(fixture.activityJoin)
	case "select-activity", "select-activity-untracked", "select-timer", "select-timer-untracked":
		route, untracked := strings.CutSuffix(name, "-untracked")
		fixture.tracked = !untracked
		fixture.selection = selectionWinner(strings.TrimPrefix(route, "select-"))
		fixture.result = string(fixture.selection)
		handler = selectionHandler(fixture.selection)
		if err := worker.RegisterActivity(fixture.registry, selectionActivity, func(context.Context, input) (string, error) {
			return string(activityWins), nil
		}); err != nil {
			return scenario{}, err
		}
	case "parallel-condition", "parallel-condition-untracked":
		fixture.tracked = name == "parallel-condition"
		fixture.parallelWait = true
		fixture.result = parallelConditionResult
		handler = parallelConditionHandler
	case "parallel-timer", "parallel-timer-untracked":
		fixture.tracked = name == "parallel-timer"
		fixture.parallelTimer = true
		fixture.result = parallelTimerResult
		handler = parallelTimerHandler
	default:
		return scenario{}, fmt.Errorf("unknown replay family %q", name)
	}
	if err := worker.RegisterWorkflow(fixture.registry, fixture.ref, handler); err != nil {
		return scenario{}, err
	}
	if fixture.parallelWait {
		if err := worker.RegisterSignal(fixture.registry, fixture.ref, conditionApproval, applyConditionApproval); err != nil {
			return scenario{}, err
		}
	}
	if fixture.checkpointEvent == "SignalWaitOpened" || fixture.checkpointEvent == "UpdateAccepted" || fixture.patchID != "" {
		if err := worker.RegisterSignal(fixture.registry, fixture.ref, answer, func(workflow.Context, input) error {
			return nil
		}); err != nil {
			return scenario{}, err
		}
	}
	if fixture.checkpointEvent == "UpdateAccepted" {
		if err := worker.RegisterUpdate(fixture.registry, fixture.ref, decide, func(ctx workflow.Context, arg input) (string, error) {
			value := ctx.Value(updateState{}).(*input)
			value.Value += arg.Value
			return value.Value, nil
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
	UpdateID   string `json:"update_id,omitempty"`
	Original   string `json:"original_run_id,omitempty"`
	LinkID     string `json:"workflow_link_id,omitempty"`
}

type event struct {
	ID       string `json:"id"`
	Kind     string `json:"type"`
	Sequence int64  `json:"sequence"`
	Payload  struct {
		ConditionWaitID string `json:"condition_wait_id"`
		TimerID         string `json:"timer_id"`
		TimerKind       string `json:"timer_kind"`
		DelaySeconds    int    `json:"delay_seconds"`
		FireAt          string `json:"fire_at"`
		FiredAt         string `json:"fired_at"`
		UpdateID        string `json:"update_id"`
		ChangeID        string `json:"change_id"`
		Version         int    `json:"version"`
		StagedPatch     bool   `json:"staged_workflow_patch"`
		ChildCallID     string `json:"child_call_id"`
		ChildWorkflowID string `json:"child_workflow_instance_id"`
		ChildRunID      string `json:"child_workflow_run_id"`
		ExceptionType   string `json:"exception_type"`
		ActivityID      string `json:"activity_execution_id"`
		ContinuedFrom   string `json:"continued_from_run_id"`
		ContinuedTo     string `json:"continued_to_run_id"`
		WorkflowLinkID  string `json:"workflow_link_id"`
		GroupID         string `json:"parallel_group_id"`
		GroupKind       string `json:"parallel_group_kind"`
		GroupIndex      *int   `json:"parallel_group_index"`
		GroupSize       int    `json:"parallel_group_size"`
		AttemptID       string `json:"activity_attempt_id"`
		AttemptNumber   int    `json:"attempt_number"`
		RetryTaskID     string `json:"retry_task_id"`
		RetryAfter      int    `json:"retry_after_attempt"`
		NonRetryable    bool   `json:"non_retryable"`
		CancelReason    string `json:"cancellation_reason"`
		GroupMode       string `json:"parallel_group_mode"`
		SelectionGroup  string `json:"selection_group_id"`
		MemberKey       string `json:"member_key"`
		OperationKind   string `json:"operation_kind"`
		OperationID     string `json:"operation_identity"`
		ResolutionID    string `json:"resolution_event_id"`
		ResolutionType  string `json:"resolution_event_type"`
		Outcome         string `json:"outcome"`
		ConditionKey    string `json:"condition_key"`
		Occurrence      string `json:"condition_wait_occurrence_id"`
		Fingerprint     string `json:"condition_definition_fingerprint"`
		Deadline        string `json:"occurrence_deadline_at"`
		SignalID        string `json:"signal_id"`
		ConditionSignal string `json:"workflow_signal_id"`
		SignalName      string `json:"signal_name"`
		Task            struct {
			ID string `json:"id"`
		} `json:"task"`
	} `json:"payload"`
}

type history struct {
	Version  int     `json:"schema_version"`
	Complete bool    `json:"history_complete"`
	Events   []event `json:"history_events"`
	Inputs   []struct {
		History int64 `json:"history_sequence"`
		Turn    int64 `json:"turn_sequence"`
	} `json:"workflow_task_turn_inputs"`
	Turns []struct {
		Sequence int64 `json:"turn_sequence"`
		Start    int64 `json:"history_start_sequence"`
		End      int64 `json:"history_end_sequence"`
	} `json:"workflow_task_turns"`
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

func fetchHistory(ctx context.Context, endpoint, token string, selected checkpoint, tracked bool) ([]byte, history, error) {
	path := "/api/workflows/" + url.PathEscape(selected.WorkflowID) + "/runs/" + url.PathEscape(selected.RunID) + "/history/export"
	if tracked {
		path += "?schema_version=3"
	}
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
	if tracked && export.Version != 3 {
		return nil, history{}, errors.New("the tracked fixture did not export schema version 3")
	}
	return data, export, nil
}

func waitForHistoryEvent(ctx context.Context, endpoint, token string, selected checkpoint, tracked bool, kind string) ([]byte, history, error) {
	var wire []byte
	var export history
	err := advance(ctx, func(ctx context.Context) (bool, error) {
		var err error
		wire, export, err = fetchHistory(ctx, endpoint, token, selected, tracked)
		if err != nil {
			return false, err
		}
		for _, event := range export.Events {
			if event.Kind == kind {
				return true, nil
			}
		}
		return false, nil
	})
	return wire, export, err
}

func rawHistoryEvents(wire []byte) ([]json.RawMessage, error) {
	var export struct {
		Events []json.RawMessage `json:"history_events"`
	}
	err := json.Unmarshal(wire, &export)
	return export.Events, err
}

func writeHistoryPrefix(path string, wire []byte) error {
	events, err := rawHistoryEvents(wire)
	if err != nil {
		return err
	}
	prefix, err := json.Marshal(events)
	if err != nil {
		return err
	}
	return os.WriteFile(path+".prefix.json", prefix, 0600)
}

func verifyHistoryPrefix(path string, wire []byte) error {
	recorded, err := os.ReadFile(path + ".prefix.json")
	if err != nil {
		return err
	}
	var prefix []json.RawMessage
	if err := json.Unmarshal(recorded, &prefix); err != nil {
		return err
	}
	events, err := rawHistoryEvents(wire)
	if err != nil {
		return err
	}
	if len(prefix) == 0 || len(prefix) >= len(events) {
		return errors.New("completed history did not extend the writer's prefix")
	}
	continued, err := json.Marshal(events[:len(prefix)])
	if err != nil {
		return err
	}
	if !bytes.Equal(recorded, continued) {
		return errors.New("the replacement worker changed the recorded history prefix")
	}
	return nil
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
	config := workerConfig{
		Endpoint: endpoint, Token: token, TaskQueue: key, WorkerID: key + "-" + mode,
	}
	if fixture.patchID != "" {
		config.SupportedPatchIDs = []string{fixture.patchID}
	}
	if fixture.activityJoin != "" || fixture.selection != "" || fixture.parallelTimer {
		pollImmediately(&config)
	}
	registration, err := worker.Register(ctx, fixture.registry, config)
	if err != nil {
		return err
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		err = errors.Join(err, registration.Deregister(cleanup))
	}()

	if mode == "write" {
		if fixture.patchID != "" {
			if err := configureFixturePatch(ctx, endpoint, token, key, fixture.patchID, ""); err != nil {
				return err
			}
			if !fixture.legacyPatch {
				if err := configureFixturePatch(ctx, endpoint, token, key, fixture.patchID, "/activate"); err != nil {
					return err
				}
			}
		}
		return writeCheckpoint(ctx, sdk, registration, endpoint, token, key, path, fixture)
	}
	if mode == "mismatch-live" {
		return mismatchCheckpoint(ctx, registration, endpoint, token, key, path, fixture.tracked)
	}
	return resumeCheckpoint(ctx, sdk, registration, endpoint, token, key, path, fixture)
}

func configureFixturePatch(ctx context.Context, endpoint, token, queue, patchID, action string) error {
	path := "/api/task-queues/" + url.PathEscape(queue) + "/staged-workflow-patches" + action
	body, err := json.Marshal(map[string]string{"change_id": patchID})
	if err != nil {
		return err
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(endpoint, "/")+path, bytes.NewReader(body))
	if err != nil {
		return err
	}
	request.Header.Set("Authorization", "Bearer "+token)
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("X-Namespace", "default")
	request.Header.Set("X-Durable-Workflow-Control-Plane-Version", "2")
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		return err
	}
	response.Body.Close()
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		return fmt.Errorf("staged patch setup %s returned HTTP %d", path, response.StatusCode)
	}
	return nil
}

func writeCheckpoint(ctx context.Context, sdk *client.Client, registration *worker.Registration, endpoint, token, key, path string, fixture scenario) error {
	arg := input{Value: "replay"}
	if fixture.activityJoin != "" {
		arg.Value = key
	}
	handle, err := client.Start(ctx, sdk, fixture.ref, client.StartOptions{WorkflowID: key, TaskQueue: key}, arg)
	if err != nil {
		return err
	}
	if err := advance(ctx, registration.RunOneWorkflow); err != nil {
		return err
	}
	selected := checkpoint{WorkflowID: handle.WorkflowID, RunID: handle.RunID}
	if fixture.continuation != nil {
		return writeContinuation(ctx, registration, endpoint, token, path, fixture, selected)
	}
	if fixture.activityJoin != "" {
		return writeActivityJoin(ctx, endpoint, token, path, selected, fixture)
	}
	if fixture.selection != "" {
		return writeSelection(ctx, registration, endpoint, token, path, selected, fixture)
	}
	if fixture.parallelWait {
		return writeParallelCondition(ctx, handle, registration, endpoint, token, path, selected, fixture.tracked)
	}
	if fixture.parallelTimer {
		return writeParallelTimer(ctx, registration, endpoint, token, path, selected, fixture.tracked)
	}
	if fixture.compensates {
		childErr := advance(ctx, registration.RunOneWorkflow)
		var joined interface{ Unwrap() []error }
		var application *dw.ApplicationError
		if errors.As(childErr, &joined) && len(joined.Unwrap()) != 1 {
			return childErr
		}
		if !errors.As(childErr, &application) || application.Type != sagaFailureType || !application.NonRetryable {
			return fmt.Errorf("expected the child worker to record its application failure, got %v", childErr)
		}
	}
	for turn := 0; turn < fixture.activityTurns; turn++ {
		if turn != 0 {
			if err := advance(ctx, registration.RunOneWorkflow); err != nil {
				return err
			}
		}
		if err := advance(ctx, registration.RunOneActivity); err != nil {
			return err
		}
	}
	if fixture.checkpointEvent == "UpdateAccepted" {
		update, err := client.StartUpdate(ctx, handle, decide, input{Value: fixture.result}, client.UpdateOptions{RequestID: updateRequestID})
		if err != nil {
			return err
		}
		if update.Retained {
			return errors.New("the writer must admit a new update")
		}
		selected.UpdateID = update.UpdateID
	}
	wire, export, err := fetchHistory(ctx, endpoint, token, selected, fixture.tracked)
	if err != nil {
		return err
	}
	for _, event := range export.Events {
		if selected.UpdateID != "" && (event.Kind == "UpdateApplied" || event.Kind == "UpdateCompleted") {
			return errors.New("the writer applied the update before the worker restart")
		}
		if fixture.compensates && event.Kind == "ActivityScheduled" {
			return errors.New("the writer scheduled compensation before the worker restart")
		}
		if event.Kind == fixture.checkpointEvent {
			if selected.UpdateID != "" && selected.UpdateID != event.Payload.UpdateID {
				return errors.New("the accepted update differs from the writer receipt")
			}
			selected.Sequence = event.Sequence
		}
	}
	if selected.Sequence <= 0 {
		return fmt.Errorf("history does not contain the persisted %s checkpoint", fixture.checkpointEvent)
	}
	if fixture.patchID != "" {
		if err := verifyStagedPatchHistory(export, fixture.patchID, fixture.patchVersion(), false); err != nil {
			return err
		}
		if err := writeHistoryPrefix(path, wire); err != nil {
			return err
		}
	}
	return saveCheckpoint(path, selected)
}

func saveCheckpoint(path string, selected checkpoint) error {
	encoded, err := json.Marshal(selected)
	if err != nil {
		return err
	}
	return os.WriteFile(path+".checkpoint.json", encoded, 0600)
}

func readCheckpoint(key, path string) (checkpoint, error) {
	encoded, err := os.ReadFile(path + ".checkpoint.json")
	if err != nil {
		return checkpoint{}, err
	}
	var selected checkpoint
	if err := json.Unmarshal(encoded, &selected); err != nil {
		return checkpoint{}, err
	}
	if selected.WorkflowID != key || selected.RunID == "" || selected.Sequence <= 0 {
		return checkpoint{}, errors.New("checkpoint does not match the selected fixture run")
	}
	return selected, nil
}

func resumeCheckpoint(ctx context.Context, sdk *client.Client, registration *worker.Registration, endpoint, token, key, path string, fixture scenario) error {
	selected, err := readCheckpoint(key, path)
	if err != nil {
		return err
	}
	handle, err := client.SelectRun[string](sdk, selected.WorkflowID, selected.RunID)
	if err != nil {
		return err
	}
	if fixture.legacyPatch {
		if err := configureFixturePatch(ctx, endpoint, token, key, fixture.patchID, "/activate"); err != nil {
			return err
		}
	}
	if fixture.activityJoin != "" {
		if err := resumeActivityJoin(ctx, registration, endpoint, token, key, fixture.activityJoin); err != nil {
			return err
		}
	}
	if fixture.checkpointEvent == "UpdateAccepted" {
		if err := advance(ctx, registration.RunOneWorkflow); err != nil {
			return err
		}
		update, err := client.StartUpdate(ctx, handle, decide, input{Value: fixture.result}, client.UpdateOptions{RequestID: updateRequestID})
		if err != nil {
			return err
		}
		if !update.Retained || update.UpdateID != selected.UpdateID {
			return errors.New("the reader did not receive the writer's admitted update")
		}
		value, err := update.Result(ctx)
		if err != nil {
			return err
		}
		if value != fixture.result {
			return fmt.Errorf("the admitted update returned %q, want %q", value, fixture.result)
		}
	}
	if fixture.checkpointEvent == "SignalWaitOpened" || fixture.checkpointEvent == "UpdateAccepted" || fixture.patchID != "" {
		if err := client.Signal(ctx, handle, answer, input{Value: "replay signal"}); err != nil {
			return err
		}
	}
	for turn := range fixture.resumeTurns {
		if err := advance(ctx, registration.RunOneWorkflow); err != nil {
			return err
		}
		if fixture.compensates && turn == 0 {
			if err := advance(ctx, registration.RunOneActivity); err != nil {
				return err
			}
		}
	}
	result, err := handle.Result(ctx)
	if err != nil {
		return err
	}
	if result != fixture.result {
		return fmt.Errorf("fixture result %q differs from %q", result, fixture.result)
	}
	data, export, err := fetchHistory(ctx, endpoint, token, selected, fixture.tracked)
	if err != nil {
		return err
	}
	if fixture.activityJoin != "" {
		if err := verifyActivityJoin(path, selected, data, export, fixture); err != nil {
			return err
		}
	} else if fixture.selection != "" {
		if err := verifySelection(ctx, registration, path, selected, data, export, fixture); err != nil {
			return err
		}
	} else if fixture.parallelWait {
		if err := verifyParallelCondition(path, selected, data, export, fixture.tracked); err != nil {
			return err
		}
	} else if fixture.parallelTimer {
		if err := verifyParallelTimer(path, selected, data, export, fixture.tracked); err != nil {
			return err
		}
	} else if err := validateResumedHistory(export, selected, fixture); err != nil {
		return err
	}
	if fixture.continuation != nil {
		if err := verifyContinuation(path, selected, data, export, fixture); err != nil {
			return err
		}
	}
	if fixture.patchID != "" {
		if err := verifyHistoryPrefix(path, data); err != nil {
			return err
		}
	}
	if fixture.legacyPatch {
		if err := runActivePatchControl(ctx, sdk, registration, endpoint, token, key, path, fixture); err != nil {
			return err
		}
	}
	if fixture.compensates {
		if err := writeChildHistory(ctx, endpoint, token, path, export, fixture.tracked); err != nil {
			return err
		}
	}
	if err := os.WriteFile(path+".history.json", data, 0600); err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(struct {
		Result string `json:"result"`
		Events int    `json:"events"`
	}{result, len(export.Events)})
}

// writeChildHistory keeps the child's export so the corpus set can record the
// arguments the parent authored for it.
func writeChildHistory(ctx context.Context, endpoint, token, path string, export history, tracked bool) error {
	for _, recorded := range export.Events {
		if recorded.Kind != "ChildWorkflowScheduled" {
			continue
		}
		child := checkpoint{WorkflowID: recorded.Payload.ChildWorkflowID, RunID: recorded.Payload.ChildRunID}
		if child.WorkflowID == "" || child.RunID == "" {
			return errors.New("the scheduled child has no workflow or run ID")
		}
		data, _, err := fetchHistory(ctx, endpoint, token, child, tracked)
		if err != nil {
			return err
		}
		return os.WriteFile(path+".child.history.json", data, 0600)
	}
	return errors.New("the compensating fixture scheduled no child workflow")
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
	checkpointCount := 1
	if fixture.activityTurns > 0 {
		checkpointCount = fixture.activityTurns
	}
	if !sameCheckpoint || counts["WorkflowCompleted"] != 1 || counts[fixture.checkpointEvent] != checkpointCount {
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
	if fixture.checkpointEvent == "UpdateAccepted" {
		accepted, applied, completed := events["UpdateAccepted"], events["UpdateApplied"], events["UpdateCompleted"]
		if selected.UpdateID == "" || accepted.Payload.UpdateID != selected.UpdateID || applied.Payload.UpdateID != selected.UpdateID ||
			completed.Payload.UpdateID != selected.UpdateID || accepted.Sequence >= applied.Sequence || applied.Sequence >= completed.Sequence {
			return errors.New("the resumed history did not apply and complete the original admitted update")
		}
	}
	if fixture.patchID != "" {
		return verifyStagedPatchHistory(export, fixture.patchID, fixture.patchVersion(), true)
	}
	if fixture.compensates {
		child, started, failed := events["ChildWorkflowScheduled"], events["ChildRunStarted"], events["ChildRunFailed"]
		activity, completed := events["ActivityScheduled"], events["ActivityCompleted"]
		if child.Payload.ChildCallID == "" || child.Payload.ChildCallID != started.Payload.ChildCallID ||
			child.Payload.ChildCallID != failed.Payload.ChildCallID || failed.Payload.ExceptionType != sagaFailureType ||
			activity.Payload.ActivityID == "" || activity.Payload.ActivityID != completed.Payload.ActivityID ||
			child.Sequence >= started.Sequence || started.Sequence >= failed.Sequence || failed.Sequence >= activity.Sequence ||
			activity.Sequence >= completed.Sequence || completed.Sequence >= events["WorkflowCompleted"].Sequence {
			return errors.New("compensation did not follow the original recorded child failure")
		}
	}
	return nil
}

func mismatchCheckpoint(ctx context.Context, registration *worker.Registration, endpoint, token, key, path string, tracked bool) error {
	selected, err := readCheckpoint(key, path)
	if err != nil {
		return err
	}
	var report worker.ShapeMismatchReport
	err = advance(ctx, registration.RunOneWorkflow)
	// The worker joins the replay error with any failure-reporting error.
	// Require the real worker task to have accepted the report.
	var joined interface{ Unwrap() []error }
	if errors.As(err, &joined) && len(joined.Unwrap()) != 1 {
		return err
	}
	report, err = conformanceMismatch(err)
	if err != nil {
		return err
	}
	data, export, err := fetchHistory(ctx, endpoint, token, selected, tracked)
	if err != nil {
		return err
	}
	if int64(len(export.Events)) != selected.Sequence {
		return errors.New("replacement worker changed the checkpoint history")
	}
	if err := os.WriteFile(path+".live-history.json", data, 0600); err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(report)
}

func conformanceMismatch(err error) (worker.ShapeMismatchReport, error) {
	var mismatch *worker.ShapeMismatch
	if errors.As(err, &mismatch) {
		if report, ok := mismatch.ConformanceReport(); ok {
			return report, nil
		}
	}
	return worker.ShapeMismatchReport{}, fmt.Errorf("expected a replay shape mismatch, got %v", err)
}

func run(ctx context.Context, args []string) error {
	if len(args) != 0 && (args[0] == "flag-live" || args[0] == "flag-replay") {
		return flagReader(ctx, args)
	}
	if len(args) < 3 {
		return errors.New("usage: fixture replay FAMILY EXPORT, or fixture (write|resume) FAMILY WORKFLOW_ID OUTPUT_PREFIX")
	}
	fixture, err := loadScenario(args[1], args[0])
	if err != nil {
		return err
	}
	if len(args) == 3 && (args[0] == "replay" || args[0] == "mismatch-offline") {
		content, err := os.ReadFile(args[2])
		if err != nil {
			return err
		}
		if fixture.continuation != nil {
			return replayContinuation(ctx, args[2], content, fixture)
		}
		err = worker.ReplayExport(ctx, fixture.registry, content)
		if args[0] == "mismatch-offline" {
			report, reportErr := conformanceMismatch(err)
			if reportErr != nil {
				return reportErr
			}
			return json.NewEncoder(os.Stdout).Encode(report)
		}
		return err
	}
	if len(args) == 4 && (args[0] == "write" || args[0] == "resume" || args[0] == "mismatch-live") {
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
