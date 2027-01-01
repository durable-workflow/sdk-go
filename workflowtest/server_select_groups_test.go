package workflowtest

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/client"
	"go.durable-workflow.com/sdk/worker"
	"go.durable-workflow.com/sdk/workflow"
)

type selectGroupsState struct {
	approved bool
	noise    int
}

type selectGroupsStateKey struct{}

// The pinned dev server runs Select over a condition and a child workflow
// or child group, and over a child group and a signal, with each winner. A
// false condition wake reopens the member, a group wins when its last child
// finishes or at a child failure, and the histories replay (sdk-go#292).
func TestPublishedDevServerSelectsConditionsAndChildGroups(t *testing.T) {
	server, sdk, ctx := requireDevServer(t)
	const queue = "fixture.dev-server-select-groups"
	childFlow := dw.Workflow[item, string](queue + ".child")
	first := dw.Signal[item](queue + ".first")
	approve := dw.Signal[item](queue + ".approve")
	noise := dw.Signal[item](queue + ".noise")
	var registry worker.Registry
	if err := worker.RegisterWorkflow(&registry, childFlow, func(ctx workflow.Context, in item) (string, error) {
		switch in.Name {
		case "slow":
			if err := workflow.Sleep(ctx, 30*time.Second); err != nil {
				return "", err
			}
		case "medium":
			if err := workflow.Sleep(ctx, 3*time.Second); err != nil {
				return "", err
			}
		case "fail":
			return "", errors.New("child failed")
		}
		return "child " + in.Name, nil
	}); err != nil {
		t.Fatal(err)
	}
	child := func(name string) *workflow.Future[string] {
		future, err := workflow.PrepareChildWorkflow(childFlow, item{Name: name})
		if err != nil {
			panic(err)
		}
		return future
	}
	group := func(names ...string) workflow.Awaitable {
		futures := make([]*workflow.Future[string], len(names))
		for i, name := range names {
			futures[i] = child(name)
		}
		future, err := workflow.PrepareChildGroup(futures...)
		if err != nil {
			panic(err)
		}
		return future
	}
	approved := func(ctx workflow.Context, limit time.Duration) workflow.Awaitable {
		state := ctx.Value(selectGroupsStateKey{}).(*selectGroupsState)
		future, err := workflow.PrepareConditionFor(limit, workflow.ConditionOptions{Key: "approved", Revision: "v1"},
			func() bool { return state.approved })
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
		case *workflow.Future[[]string]:
			results, err := future.Get(ctx)
			return "group " + strings.Join(results, ","), err
		case *workflow.Future[bool]:
			satisfied, err := future.Get(ctx)
			return fmt.Sprintf("condition %t", satisfied), err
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
		if err := selection.CancelLosers(); err == nil {
			return "", errors.New("CancelLosers accepted a selection with a child, group, signal or condition")
		}
		won, err := value(ctx, futures[selection.Index()])
		if err != nil {
			won = "failed: " + err.Error()
		}
		if _, lost := value(ctx, futures[1-selection.Index()]); !errors.Is(lost, workflow.ErrSelectionLost) {
			return "", fmt.Errorf("loser returned %v", lost)
		}
		return fmt.Sprintf("%d:%s", selection.Index(), won), nil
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
	type signals = []func(context.Context, *client.Handle[string]) error
	// pause sends nothing: the next signal follows two seconds later.
	pause := func(context.Context, *client.Handle[string]) error { return nil }
	scenarios := []scenario{
		{"child-condition-reopen", func(ctx workflow.Context) (string, error) {
			return pick(ctx, child("slow"), approved(ctx, time.Hour))
		}, signals{send(noise, "n"), send(approve, "a")}, "1:condition true"},
		{"condition-group-reopen", func(ctx workflow.Context) (string, error) {
			return pick(ctx, approved(ctx, time.Minute), group("slow", "slow"))
		}, signals{send(noise, "n"), send(approve, "a")}, "0:condition true"},
		{"condition-loses-to-child", func(ctx workflow.Context) (string, error) {
			picked, err := pick(ctx, approved(ctx, time.Hour), child("fast"))
			if err != nil {
				return "", err
			}
			if err := workflow.Sleep(ctx, 5*time.Second); err != nil {
				return "", err
			}
			state := ctx.Value(selectGroupsStateKey{}).(*selectGroupsState)
			err = workflow.AwaitCondition(ctx, workflow.ConditionOptions{Key: "after", Revision: "v1"}, func() bool { return state.approved })
			return fmt.Sprintf("%s; then %t", picked, err == nil), err
		}, signals{send(approve, "a")}, "1:child fast; then true"},
		{"condition-timeout", func(ctx workflow.Context) (string, error) {
			return pick(ctx, group("slow", "slow"), approved(ctx, 3*time.Second))
		}, nil, "1:condition false"},
		{"group-wins-condition", func(ctx workflow.Context) (string, error) {
			return pick(ctx, group("fast", "medium"), approved(ctx, time.Minute))
		}, nil, "0:group child fast,child medium"},
		{"signal-wins-group", func(ctx workflow.Context) (string, error) {
			return pick(ctx, signal(first), group("slow", "slow"))
		}, signals{send(first, "one")}, "0:signal one"},
		{"group-wins-signal", func(ctx workflow.Context) (string, error) {
			picked, err := pick(ctx, group("fast", "medium"), signal(first))
			if err != nil {
				return "", err
			}
			next, err := workflow.AwaitSignal(ctx, first)
			return picked + "; then " + next.Name, err
		}, signals{pause, pause, send(first, "later")}, "0:group child fast,child medium; then later"},
		{"group-fails", func(ctx workflow.Context) (string, error) {
			return pick(ctx, signal(first), group("fail", "slow"))
		}, nil, "1:failed: "},
	}
	flows := make([]dw.WorkflowRef[dw.Unit, string], len(scenarios))
	for i, test := range scenarios {
		flows[i] = dw.Workflow[dw.Unit, string](queue + "." + test.name)
		body := test.body
		if err := worker.RegisterWorkflow(&registry, flows[i], func(ctx workflow.Context, _ dw.Unit) (string, error) {
			return body(workflow.WithValue(ctx, selectGroupsStateKey{}, &selectGroupsState{}))
		}); err != nil {
			t.Fatal(err)
		}
		if err := worker.RegisterSignal(&registry, flows[i], first, func(workflow.Context, item) error { return nil }); err != nil {
			t.Fatal(err)
		}
		if err := worker.RegisterSignal(&registry, flows[i], approve, func(ctx workflow.Context, _ item) error {
			ctx.Value(selectGroupsStateKey{}).(*selectGroupsState).approved = true
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if err := worker.RegisterSignal(&registry, flows[i], noise, func(ctx workflow.Context, _ item) error {
			ctx.Value(selectGroupsStateKey{}).(*selectGroupsState).noise++
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	runWorker(t, server, &registry, queue)
	for i, test := range scenarios {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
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
			if err != nil || !strings.HasPrefix(got, test.want) {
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
