package workflowtest

import (
	"context"
	"net/http"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/client"
	"go.durable-workflow.com/sdk/worker"
	"go.durable-workflow.com/sdk/workflow"
)

type hopInput struct {
	From string `json:"from"`
}

// workflow.ContinueAsNewWithOptions continues a run as another workflow
// type on another task queue, and on the promoted build once the queue has
// one, on the pinned dev server (sdk-go#449).
func TestPublishedDevServerContinuesWithOptions(t *testing.T) {
	server, sdk, ctx := requireDevServer(t)
	const queue = "fixture.dev-server-continue"
	first := dw.Workflow[hopInput, string](queue + ".first")
	second := dw.Workflow[hopInput, string](queue + ".second")
	var firsts, seconds worker.Registry
	if err := worker.RegisterWorkflow(&firsts, first, func(ctx workflow.Context, in hopInput) (string, error) {
		return "", workflow.ContinueAsNewWithOptions(ctx, workflow.ContinueAsNewOptions{
			WorkflowType: second.Name(), TaskQueue: queue + ".next",
			TargetBuild: workflow.ContinueAsNewTargetBuildInherited,
		}, hopInput{From: "first:" + in.From})
	}); err != nil {
		t.Fatal(err)
	}
	if err := worker.RegisterWorkflow(&seconds, second, func(ctx workflow.Context, in hopInput) (string, error) {
		return "second:" + in.From, nil
	}); err != nil {
		t.Fatal(err)
	}
	runRegisteredWorker(t, server, &firsts, queue)
	runRegisteredWorker(t, server, &seconds, queue+".next")
	handle, err := client.Start(ctx, sdk, first, client.StartOptions{WorkflowID: "continue-1", TaskQueue: queue}, hopInput{From: "start"})
	if err != nil {
		t.Fatal(err)
	}
	successor := currentRun(ctx, t, sdk, handle.WorkflowID, handle.RunID)
	if result, err := successor.Result(ctx); err != nil || result != "second:first:start" {
		t.Fatalf("successor result = %q, %v", result, err)
	}
	if description, err := successor.Describe(ctx); err != nil || description.WorkflowType != second.Name() || description.TaskQueue != queue+".next" {
		t.Fatalf("successor = %+v, %v", description, err)
	}
	original := exportRun(ctx, t, server, handle.WorkflowID, handle.RunID)
	next := exportRun(ctx, t, server, successor.WorkflowID, successor.RunID)
	keepExport(t, "continue-options", original)
	keepExport(t, "continue-options-successor", next)
	if err := worker.ReplayContinuation(ctx, &firsts, original, next); err != nil {
		t.Fatalf("replay the continuation: %v", err)
	}

	// A promoted target waits for the queue's promoted build.
	const promotedQueue = queue + ".promoted"
	looped := dw.Workflow[hopInput, string](promotedQueue)
	var loops worker.Registry
	if err := worker.RegisterWorkflow(&loops, looped, func(ctx workflow.Context, in hopInput) (string, error) {
		if in.From == "" {
			return "", workflow.ContinueAsNewWithOptions(ctx, workflow.ContinueAsNewOptions{
				TargetBuild: workflow.ContinueAsNewTargetBuildPromoted,
			}, hopInput{From: "promoted"})
		}
		return in.From, nil
	}); err != nil {
		t.Fatal(err)
	}
	ctxWorker, cancel := context.WithCancel(ctx)
	defer cancel()
	running := worker.New(&loops, worker.Config{
		Endpoint: server.Endpoint(), Token: server.Token(), TaskQueue: promotedQueue, WorkerID: promotedQueue, BuildID: "build-1",
	})
	stopped := make(chan error, 1)
	go func() { stopped <- running.Run(ctxWorker) }()
	defer func() { cancel(); <-stopped }()
	waitForWorker(t, server, promotedQueue, promotedQueue)
	promoted, err := client.Start(ctx, sdk, looped, client.StartOptions{WorkflowID: "continue-2", TaskQueue: promotedQueue}, hopInput{})
	if err != nil {
		t.Fatal(err)
	}
	for {
		var debug struct {
			Failure struct {
				Reason string `json:"reason"`
			} `json:"latest_workflow_task_failure"`
		}
		decodeJSON(t, controlRequest(ctx, t, server, http.MethodGet, "/api/workflows/continue-2/debug", nil), &debug)
		if debug.Failure.Reason == "promoted_build_unavailable" {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatalf("the promoted continuation was not refused: %+v", debug)
		case <-time.After(100 * time.Millisecond):
		}
	}
	response := controlRequest(ctx, t, server, http.MethodPost, "/api/task-queues/"+promotedQueue+"/build-ids/promote",
		map[string]any{"build_id": "build-1"})
	if response.StatusCode >= 300 {
		t.Fatalf("promote build: HTTP %d", response.StatusCode)
	}
	response.Body.Close()
	successor = currentRun(ctx, t, sdk, promoted.WorkflowID, promoted.RunID)
	if result, err := successor.Result(ctx); err != nil || result != "promoted" {
		t.Fatalf("promoted successor result = %q, %v", result, err)
	}
	original = exportRun(ctx, t, server, promoted.WorkflowID, promoted.RunID)
	next = exportRun(ctx, t, server, successor.WorkflowID, successor.RunID)
	keepExport(t, "continue-promoted", original)
	keepExport(t, "continue-promoted-successor", next)
	if err := worker.ReplayContinuation(ctx, &loops, original, next); err != nil {
		t.Fatalf("replay the continuation: %v", err)
	}
}
