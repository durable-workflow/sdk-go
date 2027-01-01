package worker_test

import (
	"context"
	"crypto/rand"
	"errors"
	"os"
	"sync/atomic"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/client"
	"go.durable-workflow.com/sdk/worker"
	"go.durable-workflow.com/sdk/workflow"
)

// TestPublishedServerKeepsARunWhoseSignalHandlerIsWrong makes a call in a signal
// handler that only the workflow can make, and hides its error. The third try is
// the corrected code.
func TestPublishedServerKeepsARunWhoseSignalHandlerIsWrong(t *testing.T) {
	endpoint, token := os.Getenv("DW_TEST_SERVER_URL"), os.Getenv("DW_TEST_SERVER_TOKEN")
	if endpoint == "" {
		t.Skip("set DW_TEST_SERVER_URL and DW_TEST_SERVER_TOKEN to run against a published Server image")
	}
	type input struct{}
	type toldKey struct{}
	queue := "wrong-call-" + rand.Text()
	flow, tell := dw.Workflow[input, string](queue), dw.Signal[input]("tell")
	var registry worker.Registry
	var tries atomic.Int32
	if err := errors.Join(
		worker.RegisterWorkflow(&registry, flow, func(ctx workflow.Context, _ input) (string, error) {
			told := new(bool)
			ctx = workflow.WithValue(ctx, toldKey{}, told)
			return "told", workflow.AwaitCondition(ctx, workflow.ConditionOptions{Key: "told", Revision: "v1"}, func() bool { return *told })
		}),
		worker.RegisterSignal(&registry, flow, tell, func(ctx workflow.Context, _ input) error {
			if tries.Add(1) < 3 {
				_ = workflow.Sleep(ctx, time.Second)
			}
			*ctx.Value(toldKey{}).(*bool) = true
			return nil
		}),
	); err != nil {
		t.Fatal(err)
	}
	sdk, err := client.New(client.Config{Endpoint: endpoint, Token: token})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	go func() {
		_ = worker.New(&registry, worker.Config{Endpoint: endpoint, Token: token, WorkerID: queue, TaskQueue: queue}).Run(ctx)
	}()
	run, err := client.Start(ctx, sdk, flow, client.StartOptions{WorkflowID: queue, TaskQueue: queue}, input{})
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(2 * time.Second)
	if err := client.Signal(ctx, run, tell, input{}); err != nil {
		t.Fatal(err)
	}
	result, err := run.Result(ctx)
	if err != nil || result != "told" || tries.Load() < 3 {
		t.Fatalf("the run ended with %q after %d tries: %v", result, tries.Load(), err)
	}
}
