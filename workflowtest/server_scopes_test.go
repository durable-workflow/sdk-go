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

type scopeCase struct {
	Case string `json:"case"`
}

// The pinned dev server runs cancellation scopes (SDK v1.7.0, #284): an
// update handler cancels a scope holding an activity, a timer and a child
// while the parent continues; a cancelled outer scope reaches its nested
// scope and a shielded scope then runs cleanup; run cancellation leaves a
// shielded scope's timer running; and the worker refuses members a scope
// cannot hold (#337).
func TestPublishedDevServerRunsCancellationScopes(t *testing.T) {
	server, sdk, ctx := requireDevServer(t)
	if version := clusterVersion(ctx, t, server); !nativeAtLeast358(version) {
		t.Fatalf("dev server reports Native version %q, want a release that serves cancellation scopes", version)
	}

	const queue = "fixture.dev-server-scopes"
	flow := dw.Workflow[scopeCase, string](queue)
	child := dw.Workflow[scopeCase, string](queue + ".child")
	echo := dw.Activity[item, string](queue + ".echo")
	cancelScope := dw.Update[scopeCase, string](queue + ".cancel-scope")
	childWaiting := make(chan struct{}, 1)
	shieldDone := make(chan struct{}, 1)

	call := func(ctx workflow.Context, name string) (string, error) {
		return workflow.CallActivityWithOptions(ctx, echo, item{Name: name}, oneAttempt)
	}
	var registry worker.Registry
	if err := worker.RegisterActivity(&registry, echo, func(_ context.Context, in item) (string, error) {
		return "echo:" + in.Name, nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := worker.RegisterWorkflow(&registry, child, func(ctx workflow.Context, _ scopeCase) (string, error) {
		select {
		case childWaiting <- struct{}{}:
		default:
		}
		err := workflow.Sleep(ctx, time.Hour)
		var cancelled *workflow.CancellationError
		if errors.As(err, &cancelled) {
			return "child cleaned up", nil
		}
		return "child slept", err
	}); err != nil {
		t.Fatal(err)
	}
	if err := worker.RegisterWorkflow(&registry, flow, func(ctx workflow.Context, in scopeCase) (string, error) {
		switch in.Case {
		case "members":
			// An activity, a timer and a child join one scope. The update
			// handler cancels it while the child runs; the parent continues.
			var first string
			err := workflow.WithCancellationScope(ctx, workflow.CancellationScopeOptions{}, func(ctx workflow.Context, _ *workflow.CancellationScope) error {
				var err error
				if first, err = call(ctx, "first"); err != nil {
					return err
				}
				if err := workflow.Sleep(ctx, time.Second); err != nil {
					return err
				}
				_, err = workflow.CallChildWorkflowWithOptions(ctx, child, scopeCase{Case: "child"},
					workflow.ChildWorkflowOptions{CancellationPolicy: workflow.ChildCancellationTryCancel})
				return err
			})
			var cancelled *workflow.CancellationError
			if !errors.As(err, &cancelled) || cancelled.ScopeID == "" {
				return "", fmt.Errorf("members: scope returned %v", err)
			}
			after, err := call(ctx, "after")
			if err != nil {
				return "", err
			}
			return fmt.Sprintf("%s reason=%s %s", first, cancelled.Reason, after), nil
		case "nested":
			// Cancelling the outer scope reaches the inner scope's timer. A
			// shielded scope then runs the cleanup activity.
			err := workflow.WithCancellationScope(ctx, workflow.CancellationScopeOptions{}, func(ctx workflow.Context, outer *workflow.CancellationScope) error {
				return workflow.WithCancellationScope(ctx, workflow.CancellationScopeOptions{}, func(ctx workflow.Context, inner *workflow.CancellationScope) error {
					if inner.ID() == outer.ID() || inner.Shielded() {
						return errors.New("the inner scope is not a separate unshielded scope")
					}
					if err := workflow.Sleep(ctx, time.Second); err != nil {
						return err
					}
					if err := outer.Cancel(ctx, workflow.ScopeCancelOptions{Reason: "outer", CleanupTimeout: 10 * time.Second}); err != nil {
						return err
					}
					return workflow.Sleep(ctx, time.Hour)
				})
			})
			var cancelled *workflow.CancellationError
			if !errors.As(err, &cancelled) || cancelled.Reason != "outer" {
				return "", fmt.Errorf("nested: scope returned %v", err)
			}
			var cleanup string
			err = workflow.WithCancellationScope(ctx, workflow.CancellationScopeOptions{Shielded: true}, func(ctx workflow.Context, scope *workflow.CancellationScope) error {
				if !scope.Shielded() {
					return errors.New("the cleanup scope is not shielded")
				}
				var err error
				cleanup, err = call(ctx, "cleanup")
				return err
			})
			if err != nil {
				return "", err
			}
			return "nested " + cleanup, nil
		case "shielded":
			// Run cancellation leaves the shielded scope's timer running. The
			// run's cancellation reaches the activity wait after it.
			err := workflow.WithCancellationScope(ctx, workflow.CancellationScopeOptions{Shielded: true}, func(ctx workflow.Context, _ *workflow.CancellationScope) error {
				return workflow.Sleep(ctx, 5*time.Second)
			})
			if err != nil {
				return "", fmt.Errorf("shielded: scope returned %v", err)
			}
			select {
			case shieldDone <- struct{}{}:
			default:
			}
			_, err = call(ctx, "root")
			return "", err
		case "refusals":
			// A scope cannot hold a parallel group or an abandoned activity.
			// The worker refuses them before anything reaches history. Signal
			// waits join the scope since Native 3.63.0 (SDK v1.14.0).
			group := workflow.WithCancellationScope(ctx, workflow.CancellationScopeOptions{}, func(ctx workflow.Context, _ *workflow.CancellationScope) error {
				_, err := workflow.Parallel(ctx, func(ctx workflow.Context) (string, error) { return call(ctx, "branch") })
				return err
			})
			abandon := workflow.WithCancellationScope(ctx, workflow.CancellationScopeOptions{}, func(ctx workflow.Context, _ *workflow.CancellationScope) error {
				_, err := workflow.CallActivityWithOptions(ctx, echo, item{Name: "x"}, workflow.ActivityOptions{
					CancellationPolicy: workflow.ActivityCancellationAbandon, ScheduleToCloseTimeout: time.Minute,
				})
				return err
			})
			var reasons []string
			for _, err := range []error{group, abandon} {
				var refused *workflow.CancellationScopeError
				if !errors.As(err, &refused) {
					return "", fmt.Errorf("refusals: expected a refusal, got %v", err)
				}
				reasons = append(reasons, refused.Reason)
			}
			return strings.Join(reasons, " "), nil
		}
		return "", fmt.Errorf("unknown case %q", in.Case)
	}); err != nil {
		t.Fatal(err)
	}
	if err := worker.RegisterUpdate(&registry, flow, cancelScope, func(ctx workflow.Context, in scopeCase) (string, error) {
		scope := workflow.CurrentCancellationScope(ctx)
		if scope == nil {
			return "", errors.New("no scope is waiting")
		}
		return "requested", scope.Cancel(ctx, workflow.ScopeCancelOptions{Reason: in.Case})
	}); err != nil {
		t.Fatal(err)
	}
	runWorker(t, server, &registry, queue)

	start := func(name string) *client.Handle[string] {
		t.Helper()
		handle, err := client.Start(ctx, sdk, flow, client.StartOptions{WorkflowID: queue + "." + name, TaskQueue: queue}, scopeCase{Case: name})
		if err != nil {
			t.Fatal(err)
		}
		return handle
	}

	t.Run("update handler cancels a scope while the parent continues", func(t *testing.T) {
		handle := start("members")
		select {
		case <-childWaiting:
		case <-ctx.Done():
			t.Fatal("the scoped child did not start")
		}
		update, err := client.StartUpdate(ctx, handle, cancelScope, scopeCase{Case: "stop"}, client.UpdateOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if got, err := update.Result(ctx); err != nil || got != "requested" {
			t.Fatalf("cancel update = %q, %v", got, err)
		}
		if got, err := handle.Result(ctx); err != nil || got != "echo:first reason=stop echo:after" {
			t.Fatalf("result = %q, %v", got, err)
		}
	})

	t.Run("outer scope reaches a nested scope and a shielded scope cleans up", func(t *testing.T) {
		if got, err := start("nested").Result(ctx); err != nil || got != "nested echo:cleanup" {
			t.Fatalf("result = %q, %v", got, err)
		}
	})

	t.Run("run cancellation leaves a shielded scope running", func(t *testing.T) {
		handle := start("shielded")
		waitForStatus(ctx, t, handle, dw.RunStatusWaiting)
		if _, err := handle.RequestCancellation(ctx, client.CancellationOptions{Reason: "stop the run"}); err != nil {
			t.Fatal(err)
		}
		select {
		case <-shieldDone:
		case <-ctx.Done():
			t.Fatal("the shielded timer did not finish after run cancellation")
		}
		var closed *client.Error
		if _, err := handle.Result(ctx); !errors.As(err, &closed) || closed.Code != "cancelled" {
			t.Fatalf("cancelled run result error = %v", err)
		}
	})

	t.Run("refuses members a scope cannot hold", func(t *testing.T) {
		want := workflow.CancellationScopeMemberNotSupported + " " + workflow.CancellationScopeActivityAbandonNotSupported
		if got, err := start("refusals").Result(ctx); err != nil || got != want {
			t.Fatalf("result = %q, %v; want %q", got, err, want)
		}
	})
}
