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

// TestPublishedServerGoesOnAfterACallThatLeftNothing runs workflows with a call that history
// doesn't show, followed by one of the same kind that it does show. Every task replays from the
// start, so the worker meets the first call with the second one's step as the next one.
func TestPublishedServerGoesOnAfterACallThatLeftNothing(t *testing.T) {
	endpoint, token := os.Getenv("DW_TEST_SERVER_URL"), os.Getenv("DW_TEST_SERVER_TOKEN")
	if endpoint == "" {
		t.Skip("set DW_TEST_SERVER_URL and DW_TEST_SERVER_TOKEN to run against a published Server image")
	}
	sdk, err := client.New(client.Config{Endpoint: endpoint, Token: token})
	if err != nil {
		t.Fatal(err)
	}
	type input struct {
		Name string `json:"name"`
	}
	work, slow := dw.Activity[input, string]("work"), dw.Activity[input, string]("slow")
	scopes := func(ctx workflow.Context) (a, b *workflow.CancellationScope, err error) {
		keep := func(kept **workflow.CancellationScope) func(workflow.Context, *workflow.CancellationScope) error {
			return func(_ workflow.Context, scope *workflow.CancellationScope) error { *kept = scope; return nil }
		}
		err = workflow.WithCancellationScope(ctx, workflow.CancellationScopeOptions{}, keep(&a))
		if err == nil {
			err = workflow.WithCancellationScope(ctx, workflow.CancellationScopeOptions{}, keep(&b))
		}
		return a, b, err
	}
	again := func(ctx workflow.Context, between bool) (string, error) {
		a, b, err := scopes(ctx)
		if err != nil {
			return "", err
		}
		if err := a.Cancel(ctx, workflow.ScopeCancelOptions{}); err != nil {
			return "", err
		}
		if between {
			if _, err := workflow.CallActivity(ctx, work, input{"between"}); err != nil {
				return "", err
			}
		}
		if err := a.Cancel(ctx, workflow.ScopeCancelOptions{}); err != nil {
			return "", err
		}
		if err := b.Cancel(ctx, workflow.ScopeCancelOptions{}); err != nil {
			return "", err
		}
		return workflow.CallActivity(ctx, work, input{"done"})
	}
	group := func(names ...string) []*workflow.Future[string] {
		var group []*workflow.Future[string]
		for _, name := range names {
			group = append(group, workflow.PrepareActivity(work, input{name}))
		}
		return group
	}
	for name, form := range map[string]struct {
		run     func(workflow.Context, dw.Unit) (string, error)
		cancels bool
	}{
		"a scope cancelled again after a step": {run: func(ctx workflow.Context, _ dw.Unit) (string, error) { return again(ctx, true) }},
		"a scope cancelled again at once":      {run: func(ctx workflow.Context, _ dw.Unit) (string, error) { return again(ctx, false) }},
		"a group in a cancelled run": {cancels: true, run: func(ctx workflow.Context, _ dw.Unit) (string, error) {
			if _, err := workflow.CallLocalActivity(ctx, slow, input{"slow"}); err != nil {
				return "", err
			}
			_, cancelled := workflow.All(ctx, group("never", "never")...)
			if cancelled == nil {
				return "", errors.New("the group took no cancellation")
			}
			options := workflow.ParallelOptions{FailurePolicy: workflow.ParallelCancelRemaining}
			if _, err := workflow.AllWithOptions(ctx, options, group("cleanup 1", "cleanup 2")...); err != nil {
				return "", err
			}
			if _, err := workflow.CallActivity(ctx, work, input{"done"}); err != nil {
				return "", err
			}
			return "", cancelled
		}},
		"a scope of the cancelled run": {cancels: true, run: func(ctx workflow.Context, _ dw.Unit) (string, error) {
			a, _, err := scopes(ctx)
			if err != nil {
				return "", err
			}
			_, cancelled := workflow.CallActivity(ctx, slow, input{"slow"})
			_, b, err := scopes(ctx)
			if err != nil {
				return "", err
			}
			if err := errors.Join(a.Cancel(ctx, workflow.ScopeCancelOptions{}), b.Cancel(ctx, workflow.ScopeCancelOptions{})); err != nil {
				return "", err
			}
			if _, err := workflow.CallActivity(ctx, work, input{"done"}); err != nil {
				return "", err
			}
			return "", cancelled
		}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
			defer cancel()
			queue := "left-nothing-" + rand.Text()
			flow := dw.Workflow[dw.Unit, string](queue)
			var registry worker.Registry
			if err := errors.Join(
				worker.RegisterWorkflow(&registry, flow, form.run),
				worker.RegisterActivity(&registry, work, func(_ context.Context, in input) (string, error) {
					if in.Name == "never" {
						t.Error("an activity of the cancelled group ran")
					}
					return in.Name, nil
				}),
				worker.RegisterActivity(&registry, slow, func(_ context.Context, in input) (string, error) {
					time.Sleep(2 * time.Second)
					return in.Name, nil
				}),
			); err != nil {
				t.Fatal(err)
			}
			running := worker.New(&registry, worker.Config{Endpoint: endpoint, Token: token, TaskQueue: queue, WorkerID: queue})
			workerCtx, stop := context.WithCancel(context.Background())
			stopped := make(chan struct{})
			go func() {
				defer close(stopped)
				if err := running.Run(workerCtx); err != nil && workerCtx.Err() == nil {
					t.Errorf("the worker ended: %v", err)
				}
			}()
			defer func() { stop(); <-stopped }()
			handle, err := client.Start(ctx, sdk, flow, client.StartOptions{TaskQueue: queue, WorkflowID: queue}, dw.Unit{})
			if err != nil {
				t.Fatal(err)
			}
			if form.cancels {
				time.Sleep(time.Second)
				if _, err := handle.Cancel(ctx, client.CancelOptions{}); err != nil {
					t.Fatal(err)
				}
			}
			result, err := handle.Result(ctx)
			if form.cancels != (err != nil) || ctx.Err() != nil || !form.cancels && result != "done" {
				t.Errorf("the run gave %q, %v", result, err)
			}
		})
	}
}
