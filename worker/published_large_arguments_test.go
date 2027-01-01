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

// TestPublishedServerPassesLargeArgumentsOn sends arguments over the limit of
// one payload to a child, to the next run and to another workflow, by way of
// the namespace's external storage. Each run then replays what it sent.
func TestPublishedServerPassesLargeArgumentsOn(t *testing.T) {
	endpoint, token := os.Getenv("DW_TEST_SERVER_URL"), os.Getenv("DW_TEST_SERVER_TOKEN")
	if endpoint == "" {
		t.Skip("set DW_TEST_SERVER_URL and DW_TEST_SERVER_TOKEN to run against a published Server image")
	}
	type input struct {
		Step string `json:"step"`
		Text string `json:"text"`
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	name := "go-large-" + strings.ToLower(rand.Text())
	admin, err := client.New(client.Config{Endpoint: endpoint, Token: token})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := admin.CreateNamespace(ctx, name, client.CreateNamespaceOptions{}); err != nil {
		t.Fatal(err)
	}
	defer func() { _, _ = admin.DeleteNamespace(context.WithoutCancel(ctx), name) }()
	if _, err := admin.SetNamespaceExternalStorage(ctx, name, client.NamespaceExternalStorageOptions{Driver: "local"}); err != nil {
		t.Fatal(err)
	}
	sdk, err := client.New(client.Config{Endpoint: endpoint, Token: token, Namespace: name})
	if err != nil {
		t.Fatal(err)
	}
	const size = 3 << 20
	flow, tell := dw.Workflow[input, string]("go.large"), dw.Signal[input]("tell")
	var registry worker.Registry
	if err := errors.Join(
		worker.RegisterWorkflow(&registry, flow, func(ctx workflow.Context, in input) (string, error) {
			switch in.Step {
			case "child":
				return fmt.Sprint(len(in.Text)), nil
			case "listen":
				first, err := workflow.AwaitSignal(ctx, tell)
				if err != nil {
					return "", err
				}
				second, err := workflow.AwaitSignal(ctx, tell)
				return fmt.Sprint(first.Step, len(first.Text), second.Step, len(second.Text)), err
			case "start":
				in.Step = "child"
				result, err := workflow.CallChildWorkflow(ctx, flow, in)
				if err != nil || result != fmt.Sprint(size) {
					return result, err
				}
				if err := workflow.SignalExternalWorkflow(ctx, "listen", "", tell, in); err != nil {
					return "", err
				}
				if err := workflow.Sleep(ctx, time.Second); err != nil {
					return "", err
				}
				in.Step = "next"
				return "", workflow.ContinueAsNew(ctx, in)
			}
			// The next run, with what the one before gave it.
			if err := workflow.SignalExternalWorkflow(ctx, "listen", "", tell, in); err != nil {
				return "", err
			}
			return "", workflow.Sleep(ctx, time.Second)
		}),
		worker.RegisterSignal(&registry, flow, tell, func(workflow.Context, input) error { return nil }),
	); err != nil {
		t.Fatal(err)
	}
	listener, err := client.Start(ctx, sdk, flow, client.StartOptions{WorkflowID: "listen", TaskQueue: name}, input{Step: "listen"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.Start(ctx, sdk, flow, client.StartOptions{WorkflowID: "send", TaskQueue: name}, input{Step: "start", Text: strings.Repeat("x", size)}); err != nil {
		t.Fatal(err)
	}
	running := worker.New(&registry, worker.Config{Endpoint: endpoint, Token: token, Namespace: name, TaskQueue: name, WorkerID: name})
	workerCtx, stop := context.WithCancel(context.Background())
	stopped := make(chan struct{})
	go func() { defer close(stopped); _ = running.Run(workerCtx) }()
	defer func() { stop(); <-stopped }()
	if result, err := listener.Result(ctx); err != nil || result != fmt.Sprint("child", size, "next", size) {
		t.Fatalf("the listener got %q, %v", result, err)
	}
}
