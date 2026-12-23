package client_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"slices"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/client"
	"go.durable-workflow.com/sdk/worker"
	"go.durable-workflow.com/sdk/workflow"
)

// Finds a running worker and its task queue, and archives a closed run, on a
// real Native Server when DW_TEST_SERVER_URL is set.
func TestPublishedServerListsWorkersAndArchives(t *testing.T) {
	endpoint := os.Getenv("DW_TEST_SERVER_URL")
	if endpoint == "" {
		t.Skip("DW_TEST_SERVER_URL is not set")
	}
	token := os.Getenv("DW_TEST_SERVER_TOKEN")
	sdk, err := client.New(client.Config{Endpoint: endpoint, Token: token})
	if err != nil {
		t.Fatal(err)
	}
	refused := func(err error, status int, code string) {
		t.Helper()
		var failure *client.Error
		if !errors.As(err, &failure) || failure.StatusCode != status || failure.Code != code {
			t.Fatalf("error = %v, want HTTP %d (%s)", err, status, code)
		}
	}
	queue := fmt.Sprintf("go-workers-%d", time.Now().UnixNano())
	definition := dw.Workflow[struct{}, string]("go.live.workers")
	handle, err := client.Start(t.Context(), sdk, definition, client.StartOptions{WorkflowID: queue, TaskQueue: queue}, struct{}{})
	if err != nil {
		t.Fatal(err)
	}
	waiting, err := sdk.DescribeTaskQueue(t.Context(), queue)
	if err != nil || waiting.WorkflowTasks.Ready != 1 || waiting.ActiveWorkers != 0 {
		t.Fatalf("queue without a worker = %+v, %v", waiting, err)
	}
	var names []string
	for next := ""; ; {
		page, err := sdk.ListTaskQueues(t.Context(), next)
		if err != nil {
			t.Fatal(err)
		}
		for _, listed := range page.TaskQueues {
			names = append(names, listed.Name)
		}
		if next = page.NextPageToken; next == "" {
			break
		}
	}
	if !slices.Contains(names, queue) {
		t.Fatalf("task queues %v lack %s", names, queue)
	}
	_, err = handle.Archive(t.Context(), client.ArchiveOptions{})
	refused(err, http.StatusConflict, "run_not_closed")

	var registry worker.Registry
	if err := worker.RegisterWorkflow(&registry, definition, func(workflow.Context, struct{}) (string, error) { return "done", nil }); err != nil {
		t.Fatal(err)
	}
	running := worker.New(&registry, worker.Config{Endpoint: endpoint, Token: token, TaskQueue: queue, WorkerID: queue})
	ctx, stop := context.WithCancel(t.Context())
	stopped := make(chan error, 1)
	go func() { stopped <- running.Run(ctx) }()
	defer func() { stop(); <-stopped }()
	resultCtx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	if result, err := handle.Result(resultCtx); err != nil || result != "done" {
		t.Fatalf("result = %q, %v", result, err)
	}
	page, err := sdk.ListWorkers(t.Context(), client.WorkerListOptions{TaskQueue: queue})
	if err != nil || len(page.Workers) != 1 || page.NextPageToken != "" {
		t.Fatalf("workers = %+v, %v", page, err)
	}
	described, err := sdk.DescribeWorker(t.Context(), queue)
	if err != nil {
		t.Fatal(err)
	}
	for _, found := range []client.WorkerDescription{page.Workers[0], described} {
		if found.WorkerID != queue || found.Runtime != "go" || found.Status != "active" || !slices.Equal(found.WorkflowTypes, []string{"go.live.workers"}) || found.RegisteredAt.IsZero() {
			t.Fatalf("worker = %+v", found)
		}
	}
	if polled, err := sdk.DescribeTaskQueue(t.Context(), queue); err != nil || polled.ActiveWorkers != 1 {
		t.Fatalf("queue with a worker = %+v, %v", polled, err)
	}
	_, err = sdk.DescribeWorker(t.Context(), queue+"-gone")
	refused(err, http.StatusNotFound, "worker_not_found")
	for range 2 {
		if receipt, err := handle.Archive(t.Context(), client.ArchiveOptions{Reason: "audit"}); err != nil || receipt.CommandID == "" {
			t.Fatalf("archive = %+v, %v", receipt, err)
		}
	}
}
