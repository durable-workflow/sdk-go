package worker_test

import (
	"context"
	"crypto/rand"
	"errors"
	"log/slog"
	"math"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/client"
	"go.durable-workflow.com/sdk/worker"
	"go.durable-workflow.com/sdk/workflow"
)

// A task that fails comes again. The local activities that ran in it don't
// (durable-workflow/.github#1052).
func TestPublishedServerRunsNoLocalActivityAgainAfterAFailedTask(t *testing.T) {
	endpoint, token := os.Getenv("DW_TEST_SERVER_URL"), os.Getenv("DW_TEST_SERVER_TOKEN")
	if endpoint == "" {
		t.Skip("set DW_TEST_SERVER_URL and DW_TEST_SERVER_TOKEN to run against a published Server image")
	}
	type amount struct{ Value float64 }
	pay := dw.Activity[amount, int]("pay")
	for name, fault := range map[string]func(workflow.Context) error{
		"panic": func(workflow.Context) error { panic("a mistake in the workflow") },
		"an argument that no payload can hold": func(ctx workflow.Context) error {
			_, err := workflow.CallActivity(ctx, pay, amount{math.NaN()})
			return err
		},
		"an undeclared signal": func(ctx workflow.Context) error {
			_, _ = workflow.AwaitSignal(ctx, dw.Signal[word]("release"))
			return nil
		},
		"a result that no payload can hold": nil,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
			defer cancel()
			sdk, err := client.New(client.Config{Endpoint: endpoint, Token: token})
			if err != nil {
				t.Fatal(err)
			}
			queue := "failed-" + strings.ToLower(rand.Text())
			flow, charge := dw.Workflow[number, amount](queue), dw.Activity[number, int]("charge")
			var charged atomic.Int32
			var registry worker.Registry
			err = worker.RegisterWorkflow(&registry, flow, func(ctx workflow.Context, _ number) (amount, error) {
				for range 2 {
					if _, err := workflow.CallLocalActivity(ctx, charge, number{1}); err != nil {
						return amount{}, err
					}
				}
				if fault == nil {
					return amount{math.NaN()}, nil
				}
				return amount{}, fault(ctx)
			})
			err = errors.Join(err, worker.RegisterActivity(&registry, charge, func(context.Context, number) (int, error) { return int(charged.Add(1)), nil }))
			if err != nil {
				t.Fatal(err)
			}
			var logged lockedBuffer
			running := worker.New(&registry, worker.Config{Endpoint: endpoint, Token: token, TaskQueue: queue, WorkerID: queue, Logger: slog.New(slog.NewTextHandler(&logged, nil))})
			workerCtx, stop := context.WithCancel(context.Background())
			stopped := make(chan struct{})
			go func() { defer close(stopped); _ = running.Run(workerCtx) }()
			defer func() { stop(); <-stopped }()
			for ; ctx.Err() == nil; time.Sleep(50 * time.Millisecond) {
				if _, err := sdk.DescribeWorker(ctx, queue); err == nil {
					break
				}
			}
			if _, err := client.Start(ctx, sdk, flow, client.StartOptions{WorkflowID: queue, TaskQueue: queue}, number{1}); err != nil {
				t.Fatal(err)
			}
			time.Sleep(10 * time.Second)
			if charged.Load() != 2 {
				t.Fatalf("two local activities ran %d times\n%s", charged.Load(), logged.String())
			}
		})
	}
}
