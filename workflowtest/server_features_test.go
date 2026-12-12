package workflowtest

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/client"
	"go.durable-workflow.com/sdk/worker"
	"go.durable-workflow.com/sdk/workflow"
)

// runWorker runs a managed worker for registry on queue until the test ends.
func runWorker(t *testing.T, server *DevServer, registry *worker.Registry, queue string) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	running := worker.New(registry, worker.Config{
		Endpoint: server.Endpoint(), Token: server.Token(), TaskQueue: queue, WorkerID: queue,
	})
	stopped := make(chan error, 1)
	go func() { stopped <- running.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		if err := <-stopped; err != nil && !errors.Is(err, context.Canceled) {
			t.Errorf("worker %s: %v", queue, err)
		}
	})
}

// The pinned dev server records an activity and timer selection
// (Native 3.49.0 activity_timer_selection) and cancels the loser.
func TestPublishedDevServerSelectsActivityOrTimer(t *testing.T) {
	if os.Getenv("DW_TEST_DEV_SERVER") != "1" {
		t.Skip("set DW_TEST_DEV_SERVER=1 to run the pinned native dev server")
	}
	server := StartDevServer(t)
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()

	const queue = "fixture.dev-server-select"
	type race struct {
		Name         string `json:"name"`
		DelaySeconds int    `json:"delay_seconds"`
	}
	flow := dw.Workflow[race, string](queue)
	greet := dw.Activity[race, string](queue + ".greet")
	var registry worker.Registry
	if err := worker.RegisterActivity(&registry, greet, func(_ context.Context, in race) (string, error) {
		return "Hello, " + in.Name, nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := worker.RegisterWorkflow(&registry, flow, func(ctx workflow.Context, in race) (string, error) {
		// A one-second timer races an activity on a queue no worker polls.
		var options workflow.ActivityOptions
		if in.DelaySeconds == 1 {
			options.TaskQueue = queue + ".unserved"
		}
		activity, err := workflow.PrepareActivityWithOptions(greet, in, options)
		if err != nil {
			return "", err
		}
		timer := workflow.PrepareTimer(time.Duration(in.DelaySeconds) * time.Second)
		selected, err := workflow.Select(ctx, activity, timer)
		if err != nil {
			return "", err
		}
		if err := selected.CancelLosers(); err != nil {
			return "", err
		}
		result, err := activity.Get(ctx)
		if selected.Index() == 1 {
			if !errors.Is(err, workflow.ErrSelectionLost) {
				return "", fmt.Errorf("timer won but the activity returned %q, %v", result, err)
			}
			if _, err := timer.Get(ctx); err != nil {
				return "", err
			}
			return "timer", nil
		}
		return result, err
	}); err != nil {
		t.Fatal(err)
	}
	runWorker(t, server, &registry, queue)
	sdk, err := client.New(client.Config{Endpoint: server.Endpoint(), Token: server.Token()})
	if err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		name  string
		delay int
		want  string
	}{
		{name: "activity", delay: 3600, want: "Hello, selection"},
		{name: "timer", delay: 1, want: "timer"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			handle, err := client.Start(ctx, sdk, flow, client.StartOptions{
				WorkflowID: queue + "-" + tc.name, TaskQueue: queue,
			}, race{Name: "selection", DelaySeconds: tc.delay})
			if err != nil {
				t.Fatal(err)
			}
			got, err := handle.Result(ctx)
			if err != nil || got != tc.want {
				t.Fatalf("selection result = %q, %v; want %q", got, err, tc.want)
			}
			bundle, err := server.ExportHistory(ctx, handle.WorkflowID, handle.RunID)
			if err != nil {
				t.Fatal(err)
			}
			for _, kind := range []string{`"SelectionResolved"`, `"SelectionOperationCancelled"`} {
				if !strings.Contains(string(bundle), kind) {
					t.Errorf("history omits %s", kind)
				}
			}
		})
	}
}

// The pinned dev server delivers a cooperative cancellation to a waiting
// workflow (Native 3.42.0 workflow_cancellation_turn_release).
func TestPublishedDevServerDeliversWorkflowCancellation(t *testing.T) {
	if os.Getenv("DW_TEST_DEV_SERVER") != "1" {
		t.Skip("set DW_TEST_DEV_SERVER=1 to run the pinned native dev server")
	}
	server := StartDevServer(t)
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()

	const queue = "fixture.dev-server-cancel"
	flow := dw.Workflow[dw.Unit, string](queue)
	delivered := make(chan workflow.CancellationError, 1)
	var registry worker.Registry
	if err := worker.RegisterWorkflow(&registry, flow, func(ctx workflow.Context, _ dw.Unit) (string, error) {
		err := workflow.Sleep(ctx, time.Hour)
		var cancellation *workflow.CancellationError
		if !errors.As(err, &cancellation) {
			return "", fmt.Errorf("sleep returned %v, want a cancellation", err)
		}
		select {
		case delivered <- *cancellation:
		default:
		}
		return "", cancellation
	}); err != nil {
		t.Fatal(err)
	}
	runWorker(t, server, &registry, queue)
	sdk, err := client.New(client.Config{Endpoint: server.Endpoint(), Token: server.Token()})
	if err != nil {
		t.Fatal(err)
	}
	handle, err := client.Start(ctx, sdk, flow, client.StartOptions{WorkflowID: queue, TaskQueue: queue}, dw.Unit{})
	if err != nil {
		t.Fatal(err)
	}
	waitForStatus(ctx, t, handle, dw.RunStatusWaiting)
	receipt, err := handle.RequestCancellation(ctx, client.CancellationOptions{Reason: "test cleanup"})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case got := <-delivered:
		if got.RequestID != receipt.RequestID || got.Reason != "test cleanup" {
			t.Fatalf("delivered cancellation = %+v, receipt %+v", got, receipt)
		}
	case <-ctx.Done():
		t.Fatal("the workflow did not observe the cancellation")
	}
	var closed *client.Error
	if _, err := handle.Result(ctx); !errors.As(err, &closed) || closed.Code != "cancelled" {
		t.Fatalf("cancelled run result error = %v", err)
	}
}

func waitForStatus(ctx context.Context, t *testing.T, handle *client.Handle[string], status dw.RunStatus) {
	t.Helper()
	for {
		description, err := handle.Describe(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if description.Status == status {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("run stayed %q, want %q", description.Status, status)
		case <-time.After(100 * time.Millisecond):
		}
	}
}
