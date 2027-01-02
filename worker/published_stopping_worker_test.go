package worker_test

import (
	"context"
	"crypto/rand"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/worker"
	"go.durable-workflow.com/sdk/workflow"
)

// A worker takes longer to stop than the Server waits for a sign of life. It
// keeps what it runs, although another worker is waiting.
func TestPublishedServerAStoppingWorkerKeepsItsTasks(t *testing.T) {
	const long = 45 * time.Second
	step := dw.Activity[messageInput, string]("long")
	once := &workflow.ActivityRetryPolicy{MaxAttempts: 1}
	session := &workflow.WorkerSessionOptions{ID: "stopping-" + rand.Text(), LeaseDuration: 10 * time.Second}
	for name, call := range map[string]func(workflow.Context) (string, error){
		"activity": func(ctx workflow.Context) (string, error) {
			return workflow.CallActivityWithOptions(ctx, step, messageInput{}, workflow.ActivityOptions{RetryPolicy: once})
		},
		"activity in a session": func(ctx workflow.Context) (string, error) {
			return workflow.CallActivityWithOptions(ctx, step, messageInput{}, workflow.ActivityOptions{RetryPolicy: once, WorkerSession: session})
		},
		"local activity": func(ctx workflow.Context) (string, error) {
			return workflow.CallLocalActivityWithOptions(ctx, step, messageInput{}, workflow.LocalActivityOptions{RetryPolicy: once})
		},
		"local activity in a scope": func(ctx workflow.Context) (result string, err error) {
			return result, workflow.WithCancellationScope(ctx, workflow.CancellationScopeOptions{}, func(ctx workflow.Context, _ *workflow.CancellationScope) error {
				result, err = workflow.CallLocalActivityWithOptions(ctx, step, messageInput{}, workflow.LocalActivityOptions{RetryPolicy: once})
				return err
			})
		},
		"local activity between two attempts": func(ctx workflow.Context) (string, error) {
			return workflow.CallLocalActivityWithOptions(ctx, step, messageInput{"again"}, workflow.LocalActivityOptions{
				RetryPolicy: &workflow.ActivityRetryPolicy{MaxAttempts: 2, Backoff: []time.Duration{long}},
			})
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			run := newMessageRun(t, func(ctx workflow.Context) (string, error) {
				if err := workflow.Sleep(ctx, time.Second); err != nil {
					return "", err
				}
				return call(ctx)
			})
			run.stop()
			var runs atomic.Int32
			started := make(chan string, 9)
			if err := worker.RegisterActivity(&run.registry, step, func(ctx context.Context, in messageInput) (string, error) {
				info, _ := worker.ActivityInfoFromContext(ctx)
				started <- info.WorkerID
				if runs.Add(1); in.Text == "again" {
					if info.AttemptNumber == 1 {
						return "", errors.New("not yet")
					}
					return info.WorkerID, nil
				}
				select {
				case <-time.After(long):
					return info.WorkerID, nil
				case <-ctx.Done():
					return "", context.Cause(ctx)
				}
			}); err != nil {
				t.Fatal(err)
			}
			run.shutdown = time.Minute
			run.work(run.endpoint)
			first, stopFirst := <-started, run.stop
			run.work(run.endpoint)
			time.Sleep(2 * time.Second)
			go stopFirst()
			run.ends(first)
			stopFirst()
			want := int32(1)
			if name == "local activity between two attempts" {
				want = 2
			}
			if runs.Load() != want {
				t.Errorf("the activity ran %d times, want %d", runs.Load(), want)
			}
		})
	}
}
