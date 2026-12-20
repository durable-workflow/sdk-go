package workflowtest

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/client"
	"go.durable-workflow.com/sdk/worker"
	"go.durable-workflow.com/sdk/workflow"
)

// A run started with StartOptions.TimeoutCleanup gets a cooperative
// cancellation with Cause CancellationTimeout at its work deadline on the
// pinned dev server, runs cleanup and closes timed out, and each kind of
// timed-out export replays (sdk-go#449).
func TestPublishedDevServerCleansUpBeforeATimeout(t *testing.T) {
	server, sdk, ctx := requireDevServer(t)
	const queue = "fixture.dev-server-timeout"
	flow := dw.Workflow[note, string](queue)
	cleanup := dw.Activity[note, string](queue + ".cleanup")
	var registry worker.Registry
	if err := worker.RegisterWorkflow(&registry, flow, func(ctx workflow.Context, mode note) (string, error) {
		err := workflow.Sleep(ctx, time.Hour)
		var cancelled *workflow.CancellationError
		if !errors.As(err, &cancelled) || cancelled.Cause != workflow.CancellationTimeout {
			return "", errors.New("the wait did not return timeout cleanup")
		}
		if mode.Text == "expire" {
			// Cleanup that outlasts the hard timeout.
			return "", workflow.Sleep(ctx, time.Hour)
		}
		released, cleanupErr := workflow.CallActivity(ctx, cleanup, mode)
		if cleanupErr != nil {
			return "", cleanupErr
		}
		if mode.Text == "fail" {
			return "", errors.New("cleanup " + released)
		}
		return "", err
	}); err != nil {
		t.Fatal(err)
	}
	if err := worker.RegisterActivity(&registry, cleanup, func(_ context.Context, mode note) (string, error) {
		return "released " + mode.Text, nil
	}); err != nil {
		t.Fatal(err)
	}

	// No worker on the queue declares timeout cleanup yet.
	_, err := client.Start(ctx, sdk, flow, client.StartOptions{
		WorkflowID: "timeout-0", TaskQueue: queue, RunTimeout: 5 * time.Second, TimeoutCleanup: 3 * time.Second,
	}, note{Text: "complete"})
	requireRefusal(t, err, http.StatusUnprocessableEntity, "timeout_cleanup_not_supported")

	runRegisteredWorker(t, server, &registry, queue)
	for _, mode := range []string{"complete", "fail"} {
		handle, err := client.Start(ctx, sdk, flow, client.StartOptions{
			WorkflowID: "timeout-" + mode, TaskQueue: queue, RunTimeout: 5 * time.Second, TimeoutCleanup: 3 * time.Second,
		}, note{Text: mode})
		if err != nil {
			t.Fatal(err)
		}
		_, err = handle.Result(ctx)
		requireRefusal(t, err, 0, "failed")
		if closed, err := handle.Describe(ctx); err != nil || closed.ClosedReason != "timed_out" {
			t.Fatalf("%s cleanup closed the run with %+v, %v", mode, closed, err)
		}
		export := exportRun(ctx, t, server, handle.WorkflowID, handle.RunID)
		keepExport(t, "timeout-cleanup-"+mode, export)
		if len(historyEvents(t, export, "WorkflowTimeoutCleanupStarted")) != 1 || len(historyEvents(t, export, "WorkflowTimedOut")) != 1 {
			t.Fatalf("%s history lacks the timeout cleanup", mode)
		}
		if err := worker.ReplayExport(ctx, &registry, export); err != nil {
			t.Errorf("replay the %s cleanup: %v", mode, err)
		}
	}
	// Cleanup that outlasts the hard timeout, and a hard timeout without
	// cleanup: the Server closes the run, and replay checks the history
	// before the close.
	for _, run := range []struct {
		mode    string
		cleanup time.Duration
	}{{"expire", 2 * time.Second}, {"hard", 0}} {
		handle, err := client.Start(ctx, sdk, flow, client.StartOptions{
			WorkflowID: "timeout-" + run.mode, TaskQueue: queue, RunTimeout: 4 * time.Second, TimeoutCleanup: run.cleanup,
		}, note{Text: run.mode})
		if err != nil {
			t.Fatal(err)
		}
		_, err = handle.Result(ctx)
		requireRefusal(t, err, 0, "failed")
		export := exportRun(ctx, t, server, handle.WorkflowID, handle.RunID)
		keepExport(t, "timeout-"+run.mode, export)
		if err := worker.ReplayExport(ctx, &registry, export); err != nil {
			t.Errorf("replay the %s run: %v", run.mode, err)
		}
	}
}
