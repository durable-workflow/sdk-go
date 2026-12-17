package workflowtest

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/client"
	"go.durable-workflow.com/sdk/worker"
	"go.durable-workflow.com/sdk/workflow"
)

// The pinned dev server runs a Parallel group that holds an activity and a
// timer as one parallel-calls barrier, and the history replays
// (sdk-go#292).
func TestPublishedDevServerRunsAMixedParallelGroup(t *testing.T) {
	server, sdk, ctx := requireDevServer(t)
	const queue = "fixture.dev-server-mixed-group"
	flow := dw.Workflow[dw.Unit, string](queue)
	echo := dw.Activity[item, item](queue + ".echo")
	var registry worker.Registry
	if err := worker.RegisterActivity(&registry, echo, func(_ context.Context, in item) (item, error) {
		return item{Name: "packed " + in.Name}, nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := worker.RegisterWorkflow(&registry, flow, func(ctx workflow.Context, _ dw.Unit) (string, error) {
		started := ctx.Now()
		values, err := workflow.Parallel(ctx,
			func(ctx workflow.Context) (string, error) {
				out, err := workflow.CallActivity(ctx, echo, item{Name: "box"})
				return out.Name, err
			},
			func(ctx workflow.Context) (string, error) {
				if err := workflow.Sleep(ctx, 2*time.Second); err != nil {
					return "", err
				}
				if ctx.Now().Sub(started) < 2*time.Second {
					return "early", nil
				}
				return "waited", nil
			})
		if err != nil {
			return "", err
		}
		return strings.Join(values, ", "), nil
	}); err != nil {
		t.Fatal(err)
	}
	runWorker(t, server, &registry, queue)
	handle, err := client.Start(ctx, sdk, flow, client.StartOptions{WorkflowID: queue, TaskQueue: queue}, dw.Unit{})
	if err != nil {
		t.Fatal(err)
	}
	if got, err := handle.Result(ctx); err != nil || got != "packed box, waited" {
		t.Fatalf("result = %q, %v", got, err)
	}
	export, err := server.ExportHistory(ctx, handle.WorkflowID, handle.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(export), `"parallel_group_id":"parallel-calls:1:2"`) ||
		!strings.Contains(string(export), `"parallel_group_kind":"mixed"`) {
		t.Fatalf("history does not carry the mixed group: %.2000s", export)
	}
	if err := worker.ReplayExport(ctx, &registry, export); err != nil {
		t.Fatalf("replay: %v", err)
	}
}

// Cancellation reaches a mixed group: the Server cancels its open activity
// and timer, the group returns the cancellation, and the history replays
// (sdk-go#292).
func TestPublishedDevServerCancelsAMixedParallelGroup(t *testing.T) {
	server, sdk, ctx := requireDevServer(t)
	const queue = "fixture.dev-server-mixed-cancel"
	flow := dw.Workflow[dw.Unit, string](queue)
	hold := dw.Activity[dw.Unit, string](queue + ".hold")
	var registry worker.Registry
	if err := worker.RegisterWorkflow(&registry, flow, func(ctx workflow.Context, _ dw.Unit) (string, error) {
		_, err := workflow.Parallel(ctx,
			func(ctx workflow.Context) (string, error) {
				// The activity's queue has no worker, so it stays open.
				return workflow.CallActivityWithOptions(ctx, hold, dw.Unit{}, workflow.ActivityOptions{TaskQueue: queue + ".unserved"})
			},
			func(ctx workflow.Context) (string, error) { return "", workflow.Sleep(ctx, time.Hour) })
		var cancelled *workflow.CancellationError
		if !errors.As(err, &cancelled) {
			return "", errors.New("mixed group did not return the cancellation")
		}
		return "", err
	}); err != nil {
		t.Fatal(err)
	}
	runWorker(t, server, &registry, queue)
	handle, err := client.Start(ctx, sdk, flow, client.StartOptions{WorkflowID: queue, TaskQueue: queue}, dw.Unit{})
	if err != nil {
		t.Fatal(err)
	}
	waitForStatus(ctx, t, handle, dw.RunStatusWaiting)
	if _, err := handle.RequestCancellation(ctx, client.CancellationOptions{Reason: "test"}); err != nil {
		t.Fatal(err)
	}
	var closed *client.Error
	if _, err := handle.Result(ctx); !errors.As(err, &closed) || closed.Code != "cancelled" {
		t.Fatalf("cancelled group result error = %v", err)
	}
	export, err := server.ExportHistory(ctx, handle.WorkflowID, handle.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(export), `"call_kind":"parallel"`) || !strings.Contains(string(export), `"parallel-calls:1:2"`) {
		t.Errorf("history does not deliver the cancellation at the mixed group: %.3000s", export)
	}
	if err := worker.ReplayExport(ctx, &registry, export); err != nil {
		t.Fatalf("replay: %v", err)
	}
}
