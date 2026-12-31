package worker

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/workflow"
)

type leftBehindInput struct {
	Form  string `json:"form"`
	Pol   string `json:"pol"`
	Queue string `json:"queue"`
	Scope bool   `json:"scope"`
	Work  int    `json:"work"`
	Fail  bool   `json:"fail"`
}

type leftBehindWork struct {
	X    int  `json:"x"`
	Fail bool `json:"fail"`
}

var (
	leftBehindFlow = dw.Workflow[leftBehindInput, string]("late")
	leftBehindKid  = dw.Workflow[leftBehindWork, string]("kid")
	leftBehindStep = dw.Activity[leftBehindWork, string]("step")
	leftBehindStop = dw.Update[leftBehindWork, string]("stop")
)

// leftBehindWorkflow waits for a child or an activity. When its cancellation
// ends the wait, it cleans up with five timers and an activity.
func leftBehindWorkflow(ctx workflow.Context, in leftBehindInput) (string, error) {
	work := leftBehindWork{X: in.Work, Fail: in.Fail}
	wait := func(ctx workflow.Context) error {
		if in.Form == "activity" {
			_, err := workflow.CallActivityWithOptions(ctx, leftBehindStep, work, workflow.ActivityOptions{
				TaskQueue: in.Queue, StartToCloseTimeout: 3 * time.Minute, ScheduleToCloseTimeout: 5 * time.Minute,
				CancellationPolicy: workflow.ActivityCancellationPolicy(in.Pol),
			})
			return err
		}
		options := workflow.ChildWorkflowOptions{TaskQueue: in.Queue, CancellationPolicy: workflow.ChildCancellationPolicy(in.Pol)}
		if in.Fail {
			options.RetryPolicy = &workflow.ChildWorkflowRetryPolicy{MaxAttempts: 2, Backoff: []time.Duration{time.Second}}
		}
		_, err := workflow.CallChildWorkflowWithOptions(ctx, leftBehindKid, work, options)
		return err
	}
	var err error
	if in.Scope {
		err = workflow.WithCancellationScope(ctx, workflow.CancellationScopeOptions{}, func(ctx workflow.Context, _ *workflow.CancellationScope) error { return wait(ctx) })
	} else {
		err = wait(ctx)
	}
	var cancelled *workflow.CancellationError
	if !errors.As(err, &cancelled) {
		return "the wait returned no cancellation", err
	}
	for range 5 {
		if err := workflow.Sleep(ctx, 4*time.Second); err != nil {
			return "", err
		}
	}
	_, err = workflow.CallActivityWithOptions(ctx, leftBehindStep, leftBehindWork{}, workflow.ActivityOptions{StartToCloseTimeout: time.Minute})
	return "cleaned", err
}

func leftBehindRegistry(t *testing.T) *Registry { return leftBehindRegistryWith(t, 0) }

// leftBehindRegistryWith has a child that takes a while, and fails if it is told to.
func leftBehindRegistryWith(t *testing.T, while time.Duration) *Registry {
	t.Helper()
	var registry Registry
	stop := func(ctx workflow.Context, _ leftBehindWork) (string, error) {
		scope := workflow.CurrentCancellationScope(ctx)
		return scope.ID(), scope.Cancel(ctx, workflow.ScopeCancelOptions{Reason: "stop"})
	}
	for _, err := range []error{
		RegisterWorkflow(&registry, leftBehindFlow, leftBehindWorkflow),
		RegisterWorkflow(&registry, leftBehindKid, func(ctx workflow.Context, in leftBehindWork) (string, error) {
			if while == 0 {
				return "", nil
			}
			if err := workflow.Sleep(ctx, while); err != nil || !in.Fail {
				return "", err
			}
			return "", errors.New("the child fails")
		}),
		RegisterActivity(&registry, leftBehindStep, func(context.Context, leftBehindWork) (string, error) { return "", nil }),
		RegisterUpdate(&registry, leftBehindFlow, leftBehindStop, stop),
	} {
		if err != nil {
			t.Fatal(err)
		}
	}
	return &registry
}

// Native 3.74.0 recorded these runs. The work that the wait's cancellation
// left behind ended, or its child moved to another run, while the cleanup ran
// or after the run had closed.
func TestWorkLeftBehindByACancellationDoesNotStopReplay(t *testing.T) {
	t.Parallel()
	for name, late := range map[string]struct{ event, after string }{
		"child-abandon":        {"ChildRunCompleted", cancellationDeliveredEvent},
		"child-try-cancel":     {"ChildRunCancelled", cancellationDeliveredEvent},
		"child-retried":        {"ChildRunStarted", cancellationDeliveredEvent},
		"activity-abandon":     {"ActivityCompleted", cancellationDeliveredEvent},
		"activity-after-close": {"ActivityCompleted", "WorkflowCancelled"},
		"scope-child-retried":  {"ChildRunStarted", "CancellationScopeDelivered"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			path := "testdata/native-3.74.0-left-behind-" + name + "-export.json"
			if name == "scope-child-retried" {
				path = recordedPath("left-behind-" + name)
			}
			export, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			var bundle exportedHistoryBundle
			if err := json.Unmarshal(export, &bundle); err != nil {
				t.Fatal(err)
			}
			passed, recorded, cancelled := false, false, 0
			for index, event := range bundle.Events {
				recorded = recorded || passed && event.Type == late.event
				if cancelled == 0 && (event.Type == cancellationRequestedEvent || event.Type == late.after) {
					cancelled = index + 1
				}
				passed = passed || event.Type == late.after
			}
			if !recorded {
				t.Fatalf("the fixture has no %s after %s", late.event, late.after)
			}
			registry := leftBehindRegistry(t)
			if err := ReplayExport(t.Context(), registry, export); err != nil {
				t.Fatalf("replay: %v", err)
			}
			// A query is answered from the cancellation request to the end.
			for events := cancelled; events <= len(bundle.Events); events++ {
				if err := observeLeftBehind(t, registry, bundle, events); err != nil {
					t.Fatalf("a query after event %d: %v", events, err)
				}
			}
		})
	}
}

// observeLeftBehind replays the first events of a run as a query reads them.
func observeLeftBehind(t *testing.T, registry *Registry, bundle exportedHistoryBundle, events int) error {
	t.Helper()
	history := make([]historyEvent, 0, events)
	for _, event := range bundle.Events[:events] {
		event.Kind, event.TaskID = event.Type, event.WorkflowTaskID
		history = append(history, event.historyEvent)
	}
	arguments, err := json.Marshal(map[string]any{"codec": bundle.Payloads.Codec, "blob": bundle.Payloads.Arguments.Data})
	if err != nil {
		t.Fatal(err)
	}
	declared, err := registry.declaration()
	if err != nil {
		t.Fatal(err)
	}
	r := Registration{workflows: declared.WorkflowHandlers, updates: declared.UpdateHandlers}
	task := queryClaim{workflowObservation: workflowObservation{
		WorkflowID: bundle.Workflow.InstanceID, Run: bundle.Workflow.RunID, Workflow: bundle.Workflow.Type,
		Codec: bundle.Payloads.Codec, WorkflowArguments: arguments, History: history, LastSequence: events,
		Clock: replayClock{Schema: "durable-workflow.worker-replay-clock/v1", Source: "run_started_at", RunID: bundle.Workflow.RunID, Start: bundle.Workflow.StartedAt},
	}}
	handler, err := r.observedWorkflow(t.Context(), &task)
	if err != nil {
		t.Fatal(err)
	}
	_, err, _ = r.replayObservation(t.Context(), &task.workflowObservation, handler)
	return err
}

func TestAChildEventOutsideItsCancellationIsRefused(t *testing.T) {
	t.Parallel()
	export, err := os.ReadFile("testdata/native-3.74.0-left-behind-child-abandon-export.json")
	if err != nil {
		t.Fatal(err)
	}
	var bundle map[string]any
	if err := json.Unmarshal(export, &bundle); err != nil {
		t.Fatal(err)
	}
	for _, event := range bundle["history_events"].([]any) {
		if event := event.(map[string]any); event["type"] == "ChildRunCompleted" {
			event["payload"].(map[string]any)["child_call_id"] = "another call"
		}
	}
	changed, err := json.Marshal(bundle)
	if err != nil {
		t.Fatal(err)
	}
	if err := ReplayExport(t.Context(), leftBehindRegistry(t), changed); err == nil || !strings.Contains(err.Error(), "no matching schedule") {
		t.Fatalf("replay = %v", err)
	}
}
