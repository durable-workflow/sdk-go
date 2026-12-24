package worker_test

import (
	"context"
	"crypto/rand"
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

// TestPublishedServerRecordsHowACleanupEnds cancels a run and a child of it,
// and reads how the Server says that the cleanup ended.
func TestPublishedServerRecordsHowACleanupEnds(t *testing.T) {
	endpoint, token := os.Getenv("DW_TEST_SERVER_URL"), os.Getenv("DW_TEST_SERVER_TOKEN")
	if endpoint == "" {
		t.Skip("set DW_TEST_SERVER_URL and DW_TEST_SERVER_TOKEN to run against a published Server image")
	}
	type input struct {
		Child bool `json:"child"`
	}
	refund := dw.Activity[input, string]("refund")
	failed := func(ctx workflow.Context) error {
		_, err := workflow.CallActivity(ctx, refund, input{})
		return err
	}
	for name, test := range map[string]struct {
		end      func(ctx workflow.Context, cancelled error) error
		limit    time.Duration
		reason   dw.ClosedReason
		contains string
	}{
		"clean":   {func(_ workflow.Context, cancelled error) error { return cancelled }, 0, dw.ClosedReasonCancelled, "enough"},
		"wrapped": {func(_ workflow.Context, cancelled error) error { return fmt.Errorf("order 42: %w", cancelled) }, 0, dw.ClosedReasonCancelled, "enough"},
		"result":  {func(workflow.Context, error) error { return nil }, 0, dw.ClosedReasonCancelled, "enough"},
		"failed": {func(ctx workflow.Context, _ error) error { return failed(ctx) }, 0, dw.ClosedReasonCleanupFailed,
			"enough (the cleanup failed: RefundRefused: the card is closed)"},
		"joined": {func(ctx workflow.Context, cancelled error) error { return errors.Join(cancelled, failed(ctx)) }, 0, dw.ClosedReasonCleanupFailed,
			"the card is closed"},
		"saga": {func(ctx workflow.Context, cancelled error) error {
			var saga workflow.Saga
			saga.AddCompensation("payment", failed)
			return saga.Compensate(ctx, cancelled)
		}, 0, dw.ClosedReasonCleanupFailed, "enough (the cleanup failed: RefundRefused: the card is closed)"},
		"too long": {func(ctx workflow.Context, _ error) error { return workflow.Sleep(ctx, time.Hour) }, 2 * time.Second, dw.ClosedReasonCleanupTimedOut, "enough"},
	} {
		for _, child := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s child=%t", name, child), func(t *testing.T) {
				t.Parallel()
				ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
				defer cancel()
				queue := "cleanup-" + strings.ToLower(rand.Text())
				flow := dw.Workflow[input, string]("cleanup-ends")
				var registry worker.Registry
				if err := errors.Join(
					worker.RegisterWorkflow(&registry, flow, func(ctx workflow.Context, in input) (string, error) {
						if in.Child {
							_, err := workflow.CallChildWorkflowWithOptions(ctx, flow, input{}, workflow.ChildWorkflowOptions{WorkflowID: queue + "-child"})
							var ended *dw.ChildWorkflowError
							if !errors.As(err, &ended) {
								return "", fmt.Errorf("the child ended with %w", err)
							}
							return string(ended.ClosedReason), nil
						}
						return "", test.end(ctx, workflow.Sleep(ctx, time.Hour))
					}),
					worker.RegisterActivity(&registry, refund, func(context.Context, input) (string, error) {
						return "", &dw.ApplicationError{Type: "RefundRefused", Message: "the card is closed", NonRetryable: true}
					}),
				); err != nil {
					t.Fatal(err)
				}
				running := worker.New(&registry, worker.Config{Endpoint: endpoint, Token: token, TaskQueue: queue, WorkerID: queue})
				workerCtx, stop := context.WithCancel(context.Background())
				stopped := make(chan struct{})
				go func() { defer close(stopped); _ = running.Run(workerCtx) }()
				defer func() { stop(); <-stopped }()
				sdk, err := client.New(client.Config{Endpoint: endpoint, Token: token})
				if err != nil {
					t.Fatal(err)
				}
				run, err := client.Start(ctx, sdk, flow, client.StartOptions{WorkflowID: queue, TaskQueue: queue}, input{Child: child})
				if err != nil {
					t.Fatal(err)
				}
				waiting := run
				if child {
					publishedEvent(t, ctx, run, "ChildRunStarted")
					if waiting, err = client.SelectWorkflow[string](ctx, sdk, queue+"-child"); err != nil {
						t.Fatal(err)
					}
				}
				publishedEvent(t, ctx, waiting, "TimerScheduled")
				if _, err := waiting.Cancel(ctx, client.CancelOptions{Reason: "enough", CleanupTimeout: test.limit}); err != nil {
					t.Fatal(err)
				}
				result, err := run.Result(ctx)
				if child {
					if err != nil || result != string(test.reason) {
						t.Fatalf("the parent ended with %q, %v", result, err)
					}
				} else {
					if err == nil || !strings.Contains(err.Error(), test.contains) {
						t.Fatalf("the run ended with %q, %v", result, err)
					}
					if closed, err := run.Describe(ctx); err != nil || closed.Status != dw.RunStatusCancelled || closed.ClosedReason != test.reason {
						t.Fatalf("the run is %+v, %v", closed, err)
					}
				}
				history, err := run.ExportPortableHistory(ctx, client.PortableHistoryOptions{})
				if err != nil {
					t.Fatal(err)
				}
				if err := worker.ReplayExport(ctx, &registry, history); err != nil {
					t.Fatalf("the replay failed: %v", err)
				}
			})
		}
	}
}

// publishedEvent waits until the run has recorded an event.
func publishedEvent(t *testing.T, ctx context.Context, run *client.Handle[string], kind string) {
	t.Helper()
	for {
		for event, err := range run.HistoryEvents(ctx, client.HistoryOptions{}) {
			if err != nil {
				t.Fatalf("waiting for %s: %v", kind, err)
			}
			if event.EventType == kind {
				return
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
}
