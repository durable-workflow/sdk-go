package worker_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/worker"
	"go.durable-workflow.com/sdk/workflow"
)

// The Server ends a local activity's attempt at its time limit by itself,
// often before the worker asks. The other ones in the group run to their end.
func TestPublishedServerEndsALocalAttemptAtItsLimit(t *testing.T) {
	over, late, long := dw.Activity[messageInput, string]("over"), dw.Activity[messageInput, string]("late"), dw.Activity[messageInput, string]("long")
	call := func(ref dw.ActivityRef[messageInput, string], limit time.Duration, attempts int) func(workflow.Context) (string, error) {
		return func(ctx workflow.Context) (string, error) {
			return workflow.CallLocalActivityWithOptions(ctx, ref, messageInput{}, workflow.LocalActivityOptions{
				StartToCloseTimeout: limit, RetryPolicy: &workflow.ActivityRetryPolicy{MaxAttempts: attempts, Backoff: []time.Duration{time.Second}},
			})
		}
	}
	const limit = 2 * time.Second
	for name, test := range map[string]struct {
		members []func(workflow.Context) (string, error)
		want    string
		// attempts are the numbers of attempts of over, late and long.
		attempts [3]int32
	}{
		"its only attempt":               {[]func(workflow.Context) (string, error){call(over, limit, 1), call(long, 0, 2)}, "timed out", [3]int32{1, 0, 1}},
		"beside one with one attempt":    {[]func(workflow.Context) (string, error){call(over, limit, 2), call(long, 0, 1)}, "in time,long", [3]int32{2, 0, 1}},
		"beside one with two attempts":   {[]func(workflow.Context) (string, error){call(over, limit, 2), call(long, 0, 2)}, "in time,long", [3]int32{2, 0, 1}},
		"two at the same time":           {[]func(workflow.Context) (string, error){call(over, limit, 2), call(late, limit, 2), call(long, 0, 1)}, "in time,in time,long", [3]int32{2, 2, 1}},
		"alone in a scope":               {[]func(workflow.Context) (string, error){call(over, limit, 2)}, "in time", [3]int32{2, 0, 0}},
		"alone in a scope, only attempt": {[]func(workflow.Context) (string, error){call(over, limit, 1)}, "timed out", [3]int32{1, 0, 0}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			var runs [3]atomic.Int32
			run := newMessageRun(t, func(ctx workflow.Context) (string, error) {
				if err := workflow.Sleep(ctx, time.Second); err != nil {
					return "", err
				}
				var results []string
				var err error
				if len(test.members) > 1 {
					results, err = workflow.Parallel(ctx, test.members...)
				} else {
					err = workflow.WithCancellationScope(ctx, workflow.CancellationScopeOptions{}, func(ctx workflow.Context, _ *workflow.CancellationScope) error {
						result, err := test.members[0](ctx)
						results = []string{result}
						return err
					})
				}
				var failed *dw.ActivityError
				if errors.As(err, &failed) && failed.ActivityType == "over" {
					return "timed out", nil
				}
				return strings.Join(results, ","), err
			})
			run.stop()
			limited := func(count *atomic.Int32) func(context.Context, messageInput) (string, error) {
				return func(ctx context.Context, _ messageInput) (string, error) {
					if count.Add(1) == 1 {
						<-ctx.Done()
						return "", ctx.Err()
					}
					return "in time", nil
				}
			}
			if err := errors.Join(
				worker.RegisterActivity(&run.registry, over, limited(&runs[0])),
				worker.RegisterActivity(&run.registry, late, limited(&runs[1])),
				worker.RegisterActivity(&run.registry, long, func(ctx context.Context, _ messageInput) (string, error) {
					runs[2].Add(1)
					select {
					case <-time.After(7 * time.Second):
						return "long", nil
					case <-ctx.Done():
						t.Errorf("the other local activity was stopped: %v", context.Cause(ctx))
						return "", ctx.Err()
					}
				}),
			); err != nil {
				t.Fatal(err)
			}
			began := time.Now()
			run.work(run.endpoint)
			events := run.ends(test.want)
			if took := time.Since(began).Round(time.Second); took > 25*time.Second {
				t.Errorf("the run took %s: %v", took, run.kinds())
			}
			if got := [3]int32{runs[0].Load(), runs[1].Load(), runs[2].Load()}; got != test.attempts {
				t.Errorf("the functions ran %v times, want %v: %v", got, test.attempts, run.kinds())
			}
			if test.attempts[2] != 0 && !slices.ContainsFunc(events, func(event messageEvent) bool {
				return event.Kind == "ActivityCompleted" && event.Payload["activity_type"] == "long"
			}) {
				t.Errorf("the other local activity didn't complete: %v", run.kinds())
			}
		})
	}
}
