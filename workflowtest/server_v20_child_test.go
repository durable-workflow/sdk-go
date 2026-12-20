package workflowtest

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/client"
	"go.durable-workflow.com/sdk/worker"
	"go.durable-workflow.com/sdk/workflow"
)

// A child takes a workflow ID, a task queue, a retry policy, timeouts and
// timeout cleanup on the pinned dev server, and each parent's export
// replays (sdk-go#452).
func TestPublishedDevServerStartsChildrenWithOptions(t *testing.T) {
	server, sdk, ctx := requireDevServer(t)
	const queue = "fixture.dev-server-child-options"
	const childQueue = queue + ".children"
	parent := dw.Workflow[note, string](queue)
	child := dw.Workflow[note, string](queue + ".child")
	attempt := dw.Activity[note, int](childQueue + ".attempt")
	options := map[string]workflow.ChildWorkflowOptions{
		"id":      {WorkflowID: "child-options-named", TaskQueue: childQueue},
		"retry":   {TaskQueue: childQueue, RetryPolicy: &workflow.ChildWorkflowRetryPolicy{MaxAttempts: 2, Backoff: []time.Duration{time.Second}}},
		"timeout": {TaskQueue: childQueue, ExecutionTimeout: 10 * time.Second, RunTimeout: 3 * time.Second},
		"cleanup": {WorkflowID: "child-options-cleaned", TaskQueue: childQueue, RunTimeout: 5 * time.Second, TimeoutCleanup: 2 * time.Second},
		"taken":   {WorkflowID: "child-options-named", TaskQueue: childQueue},
	}
	var parents worker.Registry
	if err := worker.RegisterWorkflow(&parents, parent, func(ctx workflow.Context, mode note) (string, error) {
		result, err := workflow.CallChildWorkflowWithOptions(ctx, child, mode, options[mode.Text])
		var failed *dw.ChildWorkflowError
		if errors.As(err, &failed) {
			return "child failed: " + failed.Error(), nil
		}
		return result, err
	}); err != nil {
		t.Fatal(err)
	}
	var children worker.Registry
	var attempts atomic.Int32
	if err := worker.RegisterWorkflow(&children, child, func(ctx workflow.Context, mode note) (string, error) {
		switch mode.Text {
		case "retry":
			if n, err := workflow.CallActivity(ctx, attempt, mode); err != nil || n == 1 {
				return "", errors.New("first run fails")
			}
		case "timeout":
			return "", workflow.Sleep(ctx, time.Hour)
		case "cleanup":
			err := workflow.Sleep(ctx, time.Hour)
			var cancelled *workflow.CancellationError
			if !errors.As(err, &cancelled) || cancelled.Cause != workflow.CancellationTimeout {
				return "", errors.New("the wait did not return timeout cleanup")
			}
			return "", err
		}
		return mode.Text + " ran as " + ctx.WorkflowID(), nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := worker.RegisterActivity(&children, attempt, func(context.Context, note) (int, error) {
		return int(attempts.Add(1)), nil
	}); err != nil {
		t.Fatal(err)
	}
	runRegisteredWorker(t, server, &parents, queue)
	runRegisteredWorker(t, server, &children, childQueue)
	for _, mode := range []string{"id", "retry", "timeout", "cleanup"} {
		handle, err := client.Start(ctx, sdk, parent, client.StartOptions{WorkflowID: "child-options-" + mode, TaskQueue: queue}, note{Text: mode})
		if err != nil {
			t.Fatal(err)
		}
		result, err := handle.Result(ctx)
		t.Logf("%s: %q, %v", mode, result, err)
		switch mode {
		case "id":
			if err != nil || result != "id ran as child-options-named" {
				t.Fatalf("named child = %q, %v", result, err)
			}
		case "retry":
			if err != nil || result[:5] != "retry" || attempts.Load() != 2 {
				t.Fatalf("retried child = %q, %v after %d attempts", result, err, attempts.Load())
			}
		default:
			if err != nil || len(result) < 12 || result[:12] != "child failed" {
				t.Fatalf("%s child = %q, %v", mode, result, err)
			}
		}
		export := exportRun(ctx, t, server, handle.WorkflowID, handle.RunID)
		keepExport(t, "child-options-"+mode, export)
		if err := worker.ReplayExport(ctx, &parents, export); err != nil {
			t.Errorf("replay the %s parent: %v", mode, err)
		}
	}
	// The child that reserved timeout cleanup ran it.
	cleaned, err := client.SelectWorkflow[string](ctx, sdk, "child-options-cleaned")
	if err != nil {
		t.Fatal(err)
	}
	export := exportRun(ctx, t, server, cleaned.WorkflowID, cleaned.RunID)
	if len(historyEvents(t, export, "WorkflowTimeoutCleanupStarted")) != 1 || len(historyEvents(t, export, "WorkflowTimedOut")) != 1 {
		t.Fatal("the child history lacks its timeout cleanup")
	}
	if err := worker.ReplayExport(ctx, &children, export); err != nil {
		t.Errorf("replay the cleaned child: %v", err)
	}
	// A child ID that another workflow holds: the Server refuses the whole
	// completion, so the worker fails the workflow task, and the retried
	// task meets the same conflict.
	handle, err := client.Start(ctx, sdk, parent, client.StartOptions{WorkflowID: "child-options-taken", TaskQueue: queue}, note{Text: "taken"})
	if err != nil {
		t.Fatal(err)
	}
	waitCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if result, err := handle.Result(waitCtx); err == nil {
		t.Fatalf("a child with a taken ID returned %q", result)
	}
	export = exportRun(ctx, t, server, handle.WorkflowID, handle.RunID)
	if description, err := handle.Describe(ctx); err != nil || description.Status != "pending" ||
		len(historyEvents(t, export, "ChildWorkflowScheduled")) != 0 {
		t.Fatalf("a child with a taken ID left the parent %+v, %v", description, err)
	}
}
