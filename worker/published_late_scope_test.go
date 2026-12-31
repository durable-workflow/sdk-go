package worker_test

import (
	"context"
	"crypto/rand"
	"errors"
	"os"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/client"
	"go.durable-workflow.com/sdk/worker"
	"go.durable-workflow.com/sdk/workflow"
)

// TestPublishedServerClosesARunWhoseScopeComesTooLate opens a scope after the
// time for the run's cleanup, or the run's own time, is over. The Server
// refuses it, the worker gives the task up, and the Server closes the run.
func TestPublishedServerClosesARunWhoseScopeComesTooLate(t *testing.T) {
	endpoint, token := os.Getenv("DW_TEST_SERVER_URL"), os.Getenv("DW_TEST_SERVER_TOKEN")
	if endpoint == "" {
		t.Skip("set DW_TEST_SERVER_URL and DW_TEST_SERVER_TOKEN to run against a published Server image")
	}
	sdk, err := client.New(client.Config{Endpoint: endpoint, Token: token})
	if err != nil {
		t.Fatal(err)
	}
	// A run that is out of time closes as failed.
	for _, want := range []string{"cancelled", "failed"} {
		t.Run(want, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(t.Context(), 40*time.Second)
			defer cancel()
			queue := "late-scope-" + rand.Text()
			flow := dw.Workflow[dw.Unit, string](queue)
			inside, late := make(chan struct{}, 99), make(chan struct{})
			opened := make(chan struct{}, 99)
			var registry worker.Registry
			if err := worker.RegisterWorkflow(&registry, flow, func(ctx workflow.Context, _ dw.Unit) (string, error) {
				if _, err := workflow.SideEffect(ctx, func() (int, error) {
					inside <- struct{}{}
					<-late
					return 1, nil
				}); err != nil {
					return "", err
				}
				return "went on", workflow.WithCancellationScope(ctx, workflow.CancellationScopeOptions{}, func(workflow.Context, *workflow.CancellationScope) error {
					opened <- struct{}{}
					return nil
				})
			}); err != nil {
				t.Fatal(err)
			}
			options := client.StartOptions{WorkflowID: queue, TaskQueue: queue}
			if want == "failed" {
				options.RunTimeout = 2 * time.Second
			}
			run, err := client.Start(ctx, sdk, flow, options, dw.Unit{})
			if err != nil {
				t.Fatal(err)
			}
			running := worker.New(&registry, worker.Config{Endpoint: endpoint, Token: token, TaskQueue: queue, WorkerID: queue})
			workerCtx, stop := context.WithCancel(context.Background())
			stopped := make(chan struct{})
			go func() { defer close(stopped); _ = running.Run(workerCtx) }()
			defer func() { stop(); <-stopped }()
			<-inside
			if want == "cancelled" {
				if _, err := run.Cancel(ctx, client.CancelOptions{Reason: "enough", CleanupTimeout: time.Second}); err != nil {
					t.Fatal(err)
				}
			}
			time.AfterFunc(2100*time.Millisecond, func() { close(late) })
			_, err = run.Result(ctx)
			var closed *client.Error
			if !errors.As(err, &closed) || closed.Code != want {
				t.Errorf("the run ended with %v", err)
			}
			if len(opened) != 0 {
				t.Error("the workflow went into a scope that the Server refused")
			}
		})
	}
}
