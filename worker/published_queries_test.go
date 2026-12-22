package worker_test

import (
	"context"
	"crypto/rand"
	"errors"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	durableworkflow "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/client"
	"go.durable-workflow.com/sdk/worker"
	"go.durable-workflow.com/sdk/workflow"
)

// TestPublishedServerAnswersQueriesOfClosedRuns queries a run after it closed
// with an open child, after a late update, and after it was archived. For each of
// these the Server appends events after the run's outcome.
func TestPublishedServerAnswersQueriesOfClosedRuns(t *testing.T) {
	endpoint, token := os.Getenv("DW_TEST_SERVER_URL"), os.Getenv("DW_TEST_SERVER_TOKEN")
	if endpoint == "" {
		t.Skip("set DW_TEST_SERVER_URL and DW_TEST_SERVER_TOKEN to run against a published Server image")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	t.Cleanup(cancel) // after the parallel subtests
	type call struct {
		Policy string `json:"policy"`
	}
	queue := "fixture.closed-queries-" + rand.Text()
	flow := durableworkflow.Workflow[call, string](queue)
	child := durableworkflow.Workflow[call, string](queue + ".child")
	state := durableworkflow.Query[durableworkflow.Unit, string]("state")
	var registry worker.Registry
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	must(worker.RegisterWorkflow(&registry, child, func(ctx workflow.Context, _ call) (string, error) {
		return "child", workflow.Sleep(ctx, time.Minute)
	}))
	must(worker.RegisterWorkflow(&registry, flow, func(ctx workflow.Context, in call) (string, error) {
		open, err := workflow.PrepareChildWorkflowWithOptions(child, in,
			workflow.ChildWorkflowOptions{ParentClosePolicy: workflow.ParentClosePolicy(in.Policy)})
		if err != nil {
			return "", err
		}
		_, err = workflow.Select(ctx, open, workflow.PrepareTimer(time.Second))
		return "closed", err
	}))
	must(worker.RegisterQuery(&registry, flow, state, func(workflow.ReadOnlyContext, durableworkflow.Unit) (string, error) {
		return "answered", nil
	}))
	running := worker.New(&registry, worker.Config{Endpoint: endpoint, Token: token, TaskQueue: queue, WorkerID: queue,
		MaxConcurrentWorkflowTasks: 6})
	stopped := make(chan error, 1)
	workerCtx, stopWorker := context.WithCancel(context.Background())
	go func() { stopped <- running.Run(workerCtx) }()
	t.Cleanup(func() {
		stopWorker()
		if err := <-stopped; err != nil && !errors.Is(err, context.Canceled) {
			t.Errorf("worker: %v", err)
		}
	})
	sdk, err := client.New(client.Config{Endpoint: endpoint, Token: token})
	must(err)
	for _, policy := range []workflow.ParentClosePolicy{workflow.ParentCloseAbandon, workflow.ParentCloseRequestCancel,
		workflow.ParentCloseRequestCancellation, workflow.ParentCloseTerminate} {
		t.Run(string(policy), func(t *testing.T) {
			t.Parallel()
			id := queue + "-" + string(policy)
			handle, err := client.Start(ctx, sdk, flow, client.StartOptions{WorkflowID: id, TaskQueue: queue}, call{Policy: string(policy)})
			if err != nil {
				t.Fatal(err)
			}
			if got, err := handle.Result(ctx); err != nil || got != "closed" {
				t.Fatalf("result = %q, %v", got, err)
			}
			query := func(when string) {
				t.Helper()
				if got, err := client.Query(ctx, handle, state, durableworkflow.Unit{}); err != nil || got != "answered" {
					t.Errorf("query of the %s run = %q, %v", when, got, err)
				}
			}
			query("closed")
			post := func(route, body string, want int) {
				t.Helper()
				request, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint+"/api/workflows/"+id+route, strings.NewReader(body))
				if err != nil {
					t.Fatal(err)
				}
				for name, value := range map[string]string{"Authorization": "Bearer " + token, "Content-Type": "application/json",
					"X-Namespace": "default", "X-Durable-Workflow-Control-Plane-Version": "2"} {
					request.Header.Set(name, value)
				}
				response, err := http.DefaultClient.Do(request)
				if err != nil {
					t.Fatal(err)
				}
				_ = response.Body.Close()
				if response.StatusCode != want {
					t.Fatalf("%s: %s", route, response.Status)
				}
			}
			post("/update/late", `{"input":[],"wait_for":"accepted"}`, http.StatusConflict)
			query("late-updated")
			post("/archive", "{}", http.StatusOK)
			query("archived")
		})
	}
}
