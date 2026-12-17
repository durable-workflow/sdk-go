package workflowtest

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/client"
	"go.durable-workflow.com/sdk/worker"
	"go.durable-workflow.com/sdk/workflow"
)

// The pinned dev server runs Select over a child workflow and a signal, in
// both orders and with each winner, and over two signals. A losing signal's
// name stays usable, and the histories replay (sdk-go#292).
func TestPublishedDevServerSelectsChildrenAndSignals(t *testing.T) {
	server, sdk, ctx := requireDevServer(t)
	const queue = "fixture.dev-server-select-pairs"
	childFlow := dw.Workflow[item, string](queue + ".child")
	first := dw.Signal[item](queue + ".first")
	second := dw.Signal[item](queue + ".second")
	var registry worker.Registry
	if err := worker.RegisterWorkflow(&registry, childFlow, func(ctx workflow.Context, in item) (string, error) {
		if in.Name == "slow" {
			if err := workflow.Sleep(ctx, 30*time.Second); err != nil {
				return "", err
			}
		}
		return "child " + in.Name, nil
	}); err != nil {
		t.Fatal(err)
	}
	child := func(name string) workflow.Awaitable {
		future, err := workflow.PrepareChildWorkflow(childFlow, item{Name: name})
		if err != nil {
			panic(err)
		}
		return future
	}
	signal := func(ref dw.SignalRef[item]) workflow.Awaitable {
		future, err := workflow.PrepareSignal(ref)
		if err != nil {
			panic(err)
		}
		return future
	}
	value := func(ctx workflow.Context, future workflow.Awaitable) (string, error) {
		switch future := future.(type) {
		case *workflow.Future[string]:
			return future.Get(ctx)
		case *workflow.Future[item]:
			in, err := future.Get(ctx)
			return "signal " + in.Name, err
		}
		return "", errors.New("unknown future")
	}
	pick := func(ctx workflow.Context, futures ...workflow.Awaitable) (string, error) {
		selection, err := workflow.Select(ctx, futures...)
		if err != nil {
			return "", err
		}
		won, err := value(ctx, futures[selection.Index()])
		if err != nil {
			return "", err
		}
		if _, lost := value(ctx, futures[1-selection.Index()]); !errors.Is(lost, workflow.ErrSelectionLost) {
			return "", fmt.Errorf("loser returned %v", lost)
		}
		return fmt.Sprintf("%d:%s", selection.Index(), won), nil
	}
	then := func(ctx workflow.Context, picked string) (string, error) {
		next, err := workflow.AwaitSignal(ctx, first)
		return picked + "; then " + next.Name, err
	}
	type scenario struct {
		name    string
		body    func(workflow.Context) (string, error)
		signals []func(context.Context, *client.Handle[string]) error
		want    string
	}
	send := func(ref dw.SignalRef[item], name string) func(context.Context, *client.Handle[string]) error {
		return func(ctx context.Context, handle *client.Handle[string]) error {
			return client.Signal(ctx, handle, ref, item{Name: name})
		}
	}
	scenarios := []scenario{
		{"signal-wins", func(ctx workflow.Context) (string, error) {
			picked, err := pick(ctx, child("slow"), signal(first))
			if err != nil {
				return "", err
			}
			return then(ctx, picked)
		}, []func(context.Context, *client.Handle[string]) error{send(first, "one"), send(first, "two")}, "1:signal one; then two"},
		{"child-wins", func(ctx workflow.Context) (string, error) {
			picked, err := pick(ctx, child("fast"), signal(first))
			if err != nil {
				return "", err
			}
			return then(ctx, picked)
		}, []func(context.Context, *client.Handle[string]) error{send(first, "later")}, "0:child fast; then later"},
		{"late-loser", func(ctx workflow.Context) (string, error) {
			picked, err := pick(ctx, child("fast"), signal(first))
			if err != nil {
				return "", err
			}
			if err := workflow.Sleep(ctx, 5*time.Second); err != nil {
				return "", err
			}
			return then(ctx, picked)
		}, []func(context.Context, *client.Handle[string]) error{send(first, "early")}, "0:child fast; then early"},
		{"signal-first", func(ctx workflow.Context) (string, error) {
			return pick(ctx, signal(first), child("slow"))
		}, []func(context.Context, *client.Handle[string]) error{send(first, "x")}, "0:signal x"},
		{"two-signals", func(ctx workflow.Context) (string, error) {
			return pick(ctx, signal(first), signal(second))
		}, []func(context.Context, *client.Handle[string]) error{send(second, "y")}, "1:signal y"},
	}
	flows := make([]dw.WorkflowRef[dw.Unit, string], len(scenarios))
	for i, test := range scenarios {
		flows[i] = dw.Workflow[dw.Unit, string](queue + "." + test.name)
		body := test.body
		if err := worker.RegisterWorkflow(&registry, flows[i], func(ctx workflow.Context, _ dw.Unit) (string, error) { return body(ctx) }); err != nil {
			t.Fatal(err)
		}
		for _, ref := range []dw.SignalRef[item]{first, second} {
			if err := worker.RegisterSignal(&registry, flows[i], ref, func(workflow.Context, item) error { return nil }); err != nil {
				t.Fatal(err)
			}
		}
	}
	runWorker(t, server, &registry, queue)
	for i, test := range scenarios {
		t.Run(test.name, func(t *testing.T) {
			handle, err := client.Start(ctx, sdk, flows[i], client.StartOptions{WorkflowID: queue + "." + test.name, TaskQueue: queue}, dw.Unit{})
			if err != nil {
				t.Fatal(err)
			}
			for _, signal := range test.signals {
				time.Sleep(2 * time.Second)
				if err := signal(ctx, handle); err != nil {
					t.Fatal(err)
				}
			}
			waitCtx, cancelWait := context.WithTimeout(ctx, 20*time.Second)
			got, err := handle.Result(waitCtx)
			cancelWait()
			if err != nil || got != test.want {
				t.Fatalf("result = %q, %v", got, err)
			}
			export, err := server.ExportHistory(ctx, handle.WorkflowID, handle.RunID)
			if err != nil {
				t.Fatal(err)
			}
			if err := worker.ReplayExport(ctx, &registry, export); err != nil {
				t.Fatalf("replay: %v", err)
			}
		})
	}
}
