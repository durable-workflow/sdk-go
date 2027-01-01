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

type selectTimersState struct {
	approved bool
	noise    int
}

type selectTimersStateKey struct{}

// The pinned dev server runs Select over the pairs Native 3.67.0 added: a
// child workflow and a timer, a child group and a timer, and a timer and a
// condition, in both orders and with each winner (SDK v1.17.0, sdk-go#424).
// CancelLosers cancels a timer that lost and refuses any other loser, a
// false condition wake reopens the condition while its timer keeps
// running, and the histories replay.
func TestPublishedDevServerSelectsTimersWithChildrenGroupsAndConditions(t *testing.T) {
	server, sdk, ctx := requireDevServer(t)
	const queue = "fixture.dev-server-select-timers"
	childFlow := dw.Workflow[item, string](queue + ".child")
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
			if err := workflow.Sleep(ctx, 2*time.Second); err != nil {
				return "", err
			}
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
	approved := func(ctx workflow.Context) workflow.Awaitable {
		state := ctx.Value(selectTimersStateKey{}).(*selectTimersState)
		future, err := workflow.PrepareCondition(workflow.ConditionOptions{Key: "approved", Revision: "v1"},
			func() bool { return state.approved })
		if err != nil {
			panic(err)
		}
		return future
	}
	timer := func(delay time.Duration) workflow.Awaitable { return workflow.PrepareTimer(delay) }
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
		case *workflow.Future[dw.Unit]:
			_, err := future.Get(ctx)
			return "timer", err
		}
		return "", errors.New("unknown future")
	}
	pick := func(ctx workflow.Context, futures ...workflow.Awaitable) (string, error) {
		selection, err := workflow.Select(ctx, futures...)
		if err != nil {
			return "", err
		}
		loser := futures[1-selection.Index()]
		_, timerLost := loser.(*workflow.Future[dw.Unit])
		if err := selection.CancelLosers(); (err == nil) != timerLost {
			return "", fmt.Errorf("CancelLosers with a %T loser returned %v", loser, err)
		}
		won, err := value(ctx, futures[selection.Index()])
		if err != nil {
			return "", err
		}
		if _, lost := value(ctx, loser); !errors.Is(lost, workflow.ErrSelectionLost) {
			return "", fmt.Errorf("loser returned %v", lost)
		}
		return fmt.Sprintf("%d:%s", selection.Index(), won), nil
	}
	send := func(ref dw.SignalRef[item]) func(context.Context, *client.Handle[string]) error {
		return func(ctx context.Context, handle *client.Handle[string]) error {
			return client.Signal(ctx, handle, ref, item{Name: "x"})
		}
	}
	type signals = []func(context.Context, *client.Handle[string]) error
	// pause sends nothing: the next signal follows a second later.
	pause := func(context.Context, *client.Handle[string]) error { return nil }
	type scenario struct {
		name    string
		body    func(workflow.Context) (string, error)
		signals signals
		want    string
		// timerCancelled is whether the losing timer is cancelled.
		timerCancelled bool
	}
	scenarios := []scenario{
		{"child-beats-timer", func(ctx workflow.Context) (string, error) {
			return pick(ctx, child("fast"), timer(time.Minute))
		}, nil, "0:child fast", true},
		{"timer-beats-child", func(ctx workflow.Context) (string, error) {
			return pick(ctx, timer(time.Second), child("slow"))
		}, nil, "0:timer", false},
		{"group-beats-timer", func(ctx workflow.Context) (string, error) {
			return pick(ctx, timer(time.Minute), group("fast", "medium"))
		}, nil, "1:group child fast,child medium", true},
		{"timer-beats-group", func(ctx workflow.Context) (string, error) {
			return pick(ctx, group("fast", "slow"), timer(2*time.Second))
		}, nil, "1:timer", false},
		{"condition-beats-timer", func(ctx workflow.Context) (string, error) {
			return pick(ctx, timer(time.Minute), approved(ctx))
		}, signals{send(noise), send(approve)}, "1:condition true", true},
		{"timer-beats-condition", func(ctx workflow.Context) (string, error) {
			picked, err := pick(ctx, approved(ctx), timer(2*time.Second))
			if err != nil {
				return "", err
			}
			// The losing condition is not evaluated again. A later
			// approve still runs its handler.
			state := ctx.Value(selectTimersStateKey{}).(*selectTimersState)
			err = workflow.AwaitCondition(ctx, workflow.ConditionOptions{Key: "after", Revision: "v1"}, func() bool { return state.approved })
			return fmt.Sprintf("%s; then %t", picked, err == nil), err
		}, signals{send(noise), pause, pause, send(approve)}, "1:timer; then true", false},
	}
	flows := make([]dw.WorkflowRef[dw.Unit, string], len(scenarios))
	for i, test := range scenarios {
		flows[i] = dw.Workflow[dw.Unit, string](queue + "." + test.name)
		body := test.body
		if err := worker.RegisterWorkflow(&registry, flows[i], func(ctx workflow.Context, _ dw.Unit) (string, error) {
			return body(workflow.WithValue(ctx, selectTimersStateKey{}, &selectTimersState{}))
		}); err != nil {
			t.Fatal(err)
		}
		if err := worker.RegisterSignal(&registry, flows[i], approve, func(ctx workflow.Context, _ item) error {
			ctx.Value(selectTimersStateKey{}).(*selectTimersState).approved = true
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if err := worker.RegisterSignal(&registry, flows[i], noise, func(ctx workflow.Context, _ item) error {
			ctx.Value(selectTimersStateKey{}).(*selectTimersState).noise++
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
				time.Sleep(time.Second)
				if err := signal(ctx, handle); err != nil {
					t.Fatal(err)
				}
			}
			waitCtx, cancelWait := context.WithTimeout(ctx, 20*time.Second)
			got, err := handle.Result(waitCtx)
			cancelWait()
			if err != nil || got != test.want {
				t.Fatalf("result = %q, %v; want %q", got, err, test.want)
			}
			export, err := server.ExportHistory(ctx, handle.WorkflowID, handle.RunID)
			if err != nil {
				t.Fatal(err)
			}
			if cancelled := len(historyEvents(t, export, "TimerCancelled")) == 1; cancelled != test.timerCancelled {
				t.Fatalf("losing timer cancelled = %t, want %t", cancelled, test.timerCancelled)
			}
			if err := worker.ReplayExport(ctx, &registry, export); err != nil {
				t.Fatalf("replay: %v", err)
			}
		})
	}
}
