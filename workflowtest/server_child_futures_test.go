package workflowtest

import (
	"strings"
	"testing"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/client"
	"go.durable-workflow.com/sdk/worker"
	"go.durable-workflow.com/sdk/workflow"
)

// The pinned dev server runs prepared child workflow futures: one alone
// with Get, then two in an All group, and the history replays (sdk-go#292).
func TestPublishedDevServerRunsChildFutures(t *testing.T) {
	server, sdk, ctx := requireDevServer(t)
	const queue = "fixture.dev-server-child-futures"
	childFlow := dw.Workflow[item, string](queue + ".child")
	parent := dw.Workflow[dw.Unit, string](queue)
	var registry worker.Registry
	if err := worker.RegisterWorkflow(&registry, childFlow, func(_ workflow.Context, in item) (string, error) {
		return "child " + in.Name, nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := worker.RegisterWorkflow(&registry, parent, func(ctx workflow.Context, _ dw.Unit) (string, error) {
		first, err := workflow.PrepareChildWorkflow(childFlow, item{Name: "a"})
		if err != nil {
			return "", err
		}
		alone, err := first.Get(ctx)
		if err != nil {
			return "", err
		}
		second, err := workflow.PrepareChildWorkflow(childFlow, item{Name: "b"})
		if err != nil {
			return "", err
		}
		third, err := workflow.PrepareChildWorkflow(childFlow, item{Name: "c"})
		if err != nil {
			return "", err
		}
		values, err := workflow.All(ctx, second, third, first)
		return alone + "; " + strings.Join(values, ", "), err
	}); err != nil {
		t.Fatal(err)
	}
	runWorker(t, server, &registry, queue)
	handle, err := client.Start(ctx, sdk, parent, client.StartOptions{WorkflowID: queue, TaskQueue: queue}, dw.Unit{})
	if err != nil {
		t.Fatal(err)
	}
	if got, err := handle.Result(ctx); err != nil || got != "child a; child b, child c, child a" {
		t.Fatalf("result = %q, %v", got, err)
	}
	export, err := server.ExportHistory(ctx, handle.WorkflowID, handle.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(export), `"parallel-children:2:2"`) {
		t.Error("history does not carry the All group")
	}
	if err := worker.ReplayExport(ctx, &registry, export); err != nil {
		t.Fatalf("replay: %v", err)
	}
}
