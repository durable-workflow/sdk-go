package workflowtest

import (
	"errors"
	"net/http"
	"strings"
	"testing"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/client"
	"go.durable-workflow.com/sdk/worker"
	"go.durable-workflow.com/sdk/workflow"
)

// Cancel ends the wait of a run, which then closes as cancelled. A second
// Cancel returns the first receipt, and a terminated run is refused
// (sdk-go#449).
func TestPublishedDevServerCancelsARun(t *testing.T) {
	server, sdk, ctx := requireDevServer(t)
	const queue = "fixture.dev-server-cancel"
	flow := dw.Workflow[dw.Unit, string](queue)
	release := dw.Signal[note](queue + ".release")
	var registry worker.Registry
	if err := worker.RegisterWorkflow(&registry, flow, func(ctx workflow.Context, _ dw.Unit) (string, error) {
		released, err := workflow.AwaitSignal(ctx, release)
		return released.Text, err
	}); err != nil {
		t.Fatal(err)
	}
	if err := worker.RegisterSignal(&registry, flow, release, ignoreNote); err != nil {
		t.Fatal(err)
	}
	runRegisteredWorker(t, server, &registry, queue)
	handle, err := client.Start(ctx, sdk, flow, client.StartOptions{WorkflowID: "cancel-1", TaskQueue: queue}, dw.Unit{})
	if err != nil {
		t.Fatal(err)
	}
	waitForStatus(ctx, t, handle, dw.RunStatusWaiting)

	receipt, err := handle.Cancel(ctx, client.CancelOptions{Reason: "customer withdrew"})
	if err != nil || receipt.RequestID == "" {
		t.Fatalf("cancel = %+v, %v", receipt, err)
	}
	var failure *client.Error
	if _, err := handle.Result(ctx); !errors.As(err, &failure) || failure.Code != "cancelled" {
		t.Fatalf("result after cancel = %v, want cancelled", err)
	}
	if description, err := handle.Describe(ctx); err != nil || description.Status != dw.RunStatusCancelled {
		t.Fatalf("describe after cancel = %+v, %v", description, err)
	}
	export := exportRun(ctx, t, server, handle.WorkflowID, handle.RunID)
	requested, cancelled := historyEvents(t, export, "CooperativeCancellationRequested"), historyEvents(t, export, "WorkflowCancelled")
	if len(requested) != 1 || len(cancelled) != 1 || !strings.Contains(requested[0], `"customer withdrew"`) {
		t.Fatalf("history has %v and %v, want one CooperativeCancellationRequested with the reason and one WorkflowCancelled", requested, cancelled)
	}
	keepExport(t, "cancel", export)
	if err := worker.ReplayExport(ctx, &registry, export); err != nil {
		t.Fatalf("replay the cancelled run: %v", err)
	}
	if again, err := handle.Cancel(ctx, client.CancelOptions{}); err != nil || !again.Duplicate || again.RequestID != receipt.RequestID {
		t.Fatalf("second cancel = %+v, %v, want the first receipt", again, err)
	}

	// A terminated run's export replays the same way.
	terminated, err := client.Start(ctx, sdk, flow, client.StartOptions{WorkflowID: "cancel-2", TaskQueue: queue}, dw.Unit{})
	if err != nil {
		t.Fatal(err)
	}
	waitForStatus(ctx, t, terminated, dw.RunStatusWaiting)
	if _, err := terminated.Terminate(ctx, client.TerminationOptions{Reason: "operator stop"}); err != nil {
		t.Fatal(err)
	}
	if _, err := terminated.Result(ctx); !errors.As(err, &failure) || failure.Code != "terminated" {
		t.Fatalf("result after terminate = %v, want terminated", err)
	}
	export = exportRun(ctx, t, server, terminated.WorkflowID, terminated.RunID)
	keepExport(t, "terminate", export)
	if err := worker.ReplayExport(ctx, &registry, export); err != nil {
		t.Fatalf("replay the terminated run: %v", err)
	}
	_, err = terminated.Cancel(ctx, client.CancelOptions{})
	requireRefusal(t, err, http.StatusConflict, "run_not_active")
}
