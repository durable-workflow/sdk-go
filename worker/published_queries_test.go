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
		open := workflow.PrepareChildWorkflowWithOptions(child, in,
			workflow.ChildWorkflowOptions{ParentClosePolicy: workflow.ParentClosePolicy(in.Policy)})
		_, err := workflow.Select(ctx, open, workflow.PrepareTimer(time.Second))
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
	for _, policy := range []workflow.ParentClosePolicy{workflow.ParentCloseAbandon,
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

// TestPublishedServerValidatesUpdates answers a query, and has a validator
// refuse one update and take the next.
func TestPublishedServerValidatesUpdates(t *testing.T) {
	endpoint, token := os.Getenv("DW_TEST_SERVER_URL"), os.Getenv("DW_TEST_SERVER_TOKEN")
	if endpoint == "" {
		t.Skip("set DW_TEST_SERVER_URL and DW_TEST_SERVER_TOKEN to run against a published Server image")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	queue := "validates-" + rand.Text()
	flow := durableworkflow.Workflow[messageInput, string](queue)
	note := durableworkflow.Update[messageInput, string]("note")
	notes := durableworkflow.Query[durableworkflow.Unit, int]("notes")
	run := &messageRun{t: t, endpoint: endpoint, token: token, queue: queue}
	type taken struct{ notes []string }
	type key struct{}
	err := errors.Join(
		worker.RegisterWorkflow(&run.registry, flow, func(ctx workflow.Context, _ messageInput) (string, error) {
			var state taken
			ctx = workflow.WithValue(ctx, key{}, &state)
			err := workflow.AwaitCondition(ctx, workflow.ConditionOptions{Key: "noted", Revision: "1"}, func() bool { return len(state.notes) != 0 })
			return strings.Join(state.notes, ","), err
		}),
		worker.RegisterUpdate(&run.registry, flow, note, func(ctx workflow.Context, in messageInput) (string, error) {
			state := ctx.Value(key{}).(*taken)
			state.notes = append(state.notes, in.Text)
			return in.Text, nil
		}),
		worker.RegisterUpdateValidator(&run.registry, flow, note, func(_ workflow.ReadOnlyContext, in messageInput) error {
			if in.Text == "no" {
				return errors.New("the validator said no")
			}
			return nil
		}),
		worker.RegisterQuery(&run.registry, flow, notes, func(ctx workflow.ReadOnlyContext, _ durableworkflow.Unit) (int, error) {
			return len(ctx.Value(key{}).(*taken).notes), nil
		}),
	)
	if err != nil {
		t.Fatal(err)
	}
	run.work(endpoint)
	sdk, err := client.New(client.Config{Endpoint: endpoint, Token: token})
	if err != nil {
		t.Fatal(err)
	}
	handle, err := client.Start(ctx, sdk, flow, client.StartOptions{WorkflowID: queue, TaskQueue: queue}, messageInput{})
	if err != nil {
		t.Fatal(err)
	}
	update := func(text string) (string, error) {
		started, err := client.StartUpdate(ctx, handle, note, messageInput{text}, client.UpdateOptions{})
		for err != nil && strings.Contains(err.Error(), "contract_pending") && ctx.Err() == nil { // before the first workflow task
			time.Sleep(50 * time.Millisecond)
			started, err = client.StartUpdate(ctx, handle, note, messageInput{text}, client.UpdateOptions{})
		}
		if err != nil {
			return "", err
		}
		return started.Result(ctx)
	}
	if got, err := update("no"); err == nil || !strings.Contains(err.Error(), "update_validator_rejected") {
		t.Errorf("the refused update: %q, %v", got, err)
	}
	if got, err := client.Query(ctx, handle, notes, durableworkflow.Unit{}); err != nil || got != 0 {
		t.Errorf("the query: %d, %v", got, err)
	}
	if got, err := update("yes"); err != nil || got != "yes" {
		t.Errorf("the update: %q, %v", got, err)
	}
	if got, err := handle.Result(ctx); err != nil || got != "yes" {
		t.Errorf("the run: %q, %v", got, err)
	}
}
