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

// TestPublishedServerRunsAShieldedLocalActivity runs a local activity inside a
// shield after the run was cancelled: in the cleanup after a scope, and in a
// shield that was already open when the cancellation arrived.
func TestPublishedServerRunsAShieldedLocalActivity(t *testing.T) {
	endpoint, token := os.Getenv("DW_TEST_SERVER_URL"), os.Getenv("DW_TEST_SERVER_TOKEN")
	if endpoint == "" {
		t.Skip("set DW_TEST_SERVER_URL and DW_TEST_SERVER_TOKEN to run against a published Server image")
	}
	type input struct {
		Case string `json:"case"`
	}
	local, step := dw.Activity[input, string]("local"), dw.Activity[input, string]("step")
	shield := workflow.CancellationScopeOptions{Shielded: true}
	sdk, err := client.New(client.Config{Endpoint: endpoint, Token: token})
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"after a scope", "in an open shield"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			queue := "shielded-local-" + rand.Text()
			flow := dw.Workflow[input, string](queue)
			ran, waiting, cancelled := make(chan struct{}, 9), make(chan struct{}, 9), make(chan struct{})
			var registry worker.Registry
			if err := errors.Join(
				worker.RegisterWorkflow(&registry, flow, func(ctx workflow.Context, in input) (string, error) {
					var err error
					if in.Case == "after a scope" {
						err = workflow.WithCancellationScope(ctx, workflow.CancellationScopeOptions{}, func(ctx workflow.Context, _ *workflow.CancellationScope) error {
							_, err := workflow.CallActivity(ctx, step, in)
							return err
						})
					}
					if failed := workflow.WithCancellationScope(ctx, shield, func(ctx workflow.Context, _ *workflow.CancellationScope) error {
						if in.Case == "in an open shield" {
							if _, err := workflow.CallActivity(ctx, step, in); err != nil {
								return err
							}
						}
						_, err := workflow.CallLocalActivity(ctx, local, in)
						return err
					}); failed != nil {
						return "", failed
					}
					if err != nil {
						return "", err
					}
					return "", workflow.Sleep(ctx, time.Hour)
				}),
				worker.RegisterActivity(&registry, step, func(context.Context, input) (string, error) {
					waiting <- struct{}{}
					<-cancelled
					return "done", nil
				}),
				worker.RegisterActivity(&registry, local, func(context.Context, input) (string, error) {
					ran <- struct{}{}
					return "done", nil
				}),
			); err != nil {
				t.Fatal(err)
			}
			run, err := client.Start(ctx, sdk, flow, client.StartOptions{WorkflowID: queue, TaskQueue: queue}, input{Case: name})
			if err != nil {
				t.Fatal(err)
			}
			running := worker.New(&registry, worker.Config{Endpoint: endpoint, Token: token, TaskQueue: queue, WorkerID: queue, LocalActivities: true})
			workerCtx, stop := context.WithCancel(context.Background())
			stopped := make(chan struct{})
			go func() { defer close(stopped); _ = running.Run(workerCtx) }()
			defer func() { stop(); <-stopped }()
			<-waiting
			if _, err := run.Cancel(ctx, client.CancelOptions{Reason: "enough", CleanupTimeout: 20 * time.Second}); err != nil {
				t.Fatal(err)
			}
			close(cancelled)
			_, err = run.Result(ctx)
			var closed *client.Error
			if !errors.As(err, &closed) || closed.Code != "cancelled" {
				t.Errorf("the run ended with %v", err)
			}
			if len(ran) != 1 {
				t.Fatalf("the local activity ran %d times, not once", len(ran))
			}
		})
	}
}
