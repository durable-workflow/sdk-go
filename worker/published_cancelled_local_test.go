package worker_test

import (
	"context"
	"crypto/rand"
	"errors"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/client"
	"go.durable-workflow.com/sdk/worker"
	"go.durable-workflow.com/sdk/workflow"
)

// TestPublishedServerCancelsDuringALocalActivity cancels a run while the worker
// runs a local activity, which ends inside the workflow task. The workflow gets
// its outcome, and the cancellation goes to the next call. If the activity stops
// for the cancellation, the same task delivers it, so the cleanup starts at once.
func TestPublishedServerCancelsDuringALocalActivity(t *testing.T) {
	endpoint, token := os.Getenv("DW_TEST_SERVER_URL"), os.Getenv("DW_TEST_SERVER_TOKEN")
	if endpoint == "" {
		t.Skip("set DW_TEST_SERVER_URL and DW_TEST_SERVER_TOKEN to run against a published Server image")
	}
	type input struct {
		Case string `json:"case"`
	}
	local, other := dw.Activity[input, string]("local"), dw.Activity[input, string]("other")
	cleanup, broken := dw.Activity[input, string]("cleanup"), dw.Activity[input, string]("broken")
	child := dw.Workflow[input, string]("broken child")
	call := func(ref dw.ActivityRef[input, string], in input) func(workflow.Context) (string, error) {
		policy := &workflow.ActivityRetryPolicy{MaxAttempts: 1}
		if in.Case == "between attempts" {
			policy = &workflow.ActivityRetryPolicy{MaxAttempts: 2, Backoff: []time.Duration{20 * time.Second}}
		}
		return func(ctx workflow.Context) (string, error) {
			return workflow.CallLocalActivityWithOptions(ctx, ref, in, workflow.LocalActivityOptions{RetryPolicy: policy})
		}
	}
	// Inside a scope or a group, the Server records each attempt as it starts
	// and stops it with the cancellation.
	wants := map[string]string{
		"alone": "ended", "failing": "failed", "before another": "cancelled", "just before another": "either", "before many": "cancelled", "long": "cancelled", "stubborn": "ended",
		"between attempts": "cancelled", "twice": "cancelled",
		"in a scope": "cancelled", "in a group": "cancelled", "in a failed group": "failed",
		"beside a failed child": "failed",
	}
	sdk, err := client.New(client.Config{Endpoint: endpoint, Token: token})
	if err != nil {
		t.Fatal(err)
	}
	for name, want := range wants {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
			defer cancel()
			queue := "cancel-local-" + rand.Text()
			flow := dw.Workflow[input, string](queue)
			var run *client.Handle[string]
			var lock sync.Mutex
			var attempts, others int
			var asked, cleaned time.Time
			var seen []string
			started := make(chan struct{})
			var registry worker.Registry
			if err := errors.Join(
				worker.RegisterWorkflow(&registry, flow, func(ctx workflow.Context, in input) (string, error) {
					var err error
					switch in.Case {
					case "in a scope":
						err = workflow.WithCancellationScope(ctx, workflow.CancellationScopeOptions{}, func(ctx workflow.Context, _ *workflow.CancellationScope) error {
							_, err := call(local, in)(ctx)
							return err
						})
					case "in a group":
						_, err = workflow.Parallel(ctx, call(local, in), call(other, in))
					case "in a failed group":
						_, err = workflow.Parallel(ctx, call(local, in), func(ctx workflow.Context) (string, error) {
							return workflow.CallActivityWithOptions(ctx, broken, in, workflow.ActivityOptions{RetryPolicy: &workflow.ActivityRetryPolicy{MaxAttempts: 1}})
						})
					case "beside a failed child":
						_, err = workflow.Parallel(ctx, call(local, in), func(ctx workflow.Context) (string, error) {
							return workflow.CallChildWorkflow(ctx, child, in)
						})
					case "twice":
						if _, err = call(other, in)(ctx); err == nil {
							_, err = call(local, in)(ctx)
						}
					default:
						_, err = call(local, in)(ctx)
						after := map[string]int{"before another": 1, "just before another": 1, "before many": 100}[in.Case]
						for ; err == nil && after > 0; after-- {
							_, err = call(other, in)(ctx)
						}
					}
					outcome := "ended"
					var failed *dw.ActivityError
					var failedChild *dw.ChildWorkflowError
					var cancelled *workflow.CancellationError
					switch {
					case errors.As(err, &failed), errors.As(err, &failedChild):
						outcome = "failed"
					case errors.As(err, &cancelled):
						outcome = "cancelled"
					case err != nil:
						return "", err // The task ends here, and the next one goes on.
					}
					lock.Lock()
					seen = append(seen, outcome)
					lock.Unlock()
					if outcome != "cancelled" {
						err = workflow.Sleep(ctx, time.Hour)
					}
					if outcome == "cancelled" {
						if _, failed := call(other, in)(ctx); failed != nil {
							return "", failed
						}
					}
					if _, failed := workflow.CallActivity(ctx, cleanup, in); failed != nil {
						return "", failed
					}
					return "", err
				}),
				worker.RegisterActivity(&registry, local, func(activity context.Context, in input) (string, error) {
					lock.Lock()
					attempts++
					lock.Unlock()
					<-started
					// The other member's failure is recorded before the cancellation.
					failure := map[string]string{"in a failed group": "ActivityFailed", "beside a failed child": "ChildRunFailed"}[in.Case]
					if failure != "" {
						if err := recorded(ctx, run, failure); err != nil {
							t.Error(err)
						}
					}
					if _, err := run.Cancel(ctx, client.CancelOptions{Reason: "enough"}); err != nil {
						t.Error(err)
					}
					lock.Lock()
					asked = time.Now()
					lock.Unlock()
					switch in.Case {
					case "failing", "between attempts":
						return "", errors.New("no")
					case "long", "twice", "in a failed group", "beside a failed child":
						<-activity.Done()
						return "", context.Cause(activity)
					case "stubborn":
						<-activity.Done()
					case "before another":
						// The worker asks again only after a second. What starts sooner still runs, as in the next two cases.
						time.Sleep(1100 * time.Millisecond)
					}
					return "done", nil
				}),
				worker.RegisterActivity(&registry, other, func(_ context.Context, in input) (string, error) {
					lock.Lock()
					others++
					lock.Unlock()
					if in.Case == "before many" {
						time.Sleep(100 * time.Millisecond)
					}
					return "done", nil
				}),
				worker.RegisterActivity(&registry, broken, func(context.Context, input) (string, error) { return "", errors.New("no") }),
				worker.RegisterWorkflow(&registry, child, func(workflow.Context, input) (string, error) { return "", errors.New("no") }),
				worker.RegisterActivity(&registry, cleanup, func(context.Context, input) (string, error) {
					lock.Lock()
					cleaned = time.Now()
					lock.Unlock()
					return "clean", nil
				}),
			); err != nil {
				t.Fatal(err)
			}
			run, err = client.Start(ctx, sdk, flow, client.StartOptions{WorkflowID: queue, TaskQueue: queue}, input{Case: name})
			if err != nil {
				t.Fatal(err)
			}
			close(started)
			running := worker.New(&registry, worker.Config{Endpoint: endpoint, Token: token, TaskQueue: queue, WorkerID: queue})
			workerCtx, stop := context.WithCancel(context.Background())
			stopped := make(chan struct{})
			go func() { defer close(stopped); _ = running.Run(workerCtx) }()
			defer func() { stop(); <-stopped }()
			_, err := run.Result(ctx)
			var kinds []string
			completed := 0
			for event, failed := range run.HistoryEvents(t.Context(), client.HistoryOptions{}) {
				if failed != nil {
					t.Fatal(failed)
				}
				kinds = append(kinds, event.EventType)
				if event.EventType == "ActivityCompleted" {
					completed++
				}
			}
			var closed *client.Error
			if !errors.As(err, &closed) || closed.Code != "cancelled" {
				t.Fatalf("the run ended with %v: %v", err, kinds)
			}
			lock.Lock()
			defer lock.Unlock()
			if waited := cleaned.Sub(asked); waited > 5*time.Second {
				t.Errorf("the cleanup started %s after the cancellation", waited)
			}
			if scheduled := slices.Contains(kinds, "ActivityScheduled") && slices.Index(kinds, "ActivityScheduled") < slices.Index(kinds, "CooperativeCancellationDelivered"); scheduled == (name == "long" || name == "between attempts") {
				t.Errorf("the local activity's outcome is recorded: %t", scheduled)
			}
			if attempts != 1 || slices.ContainsFunc(seen, func(outcome string) bool { return outcome != want && want != "either" }) {
				t.Errorf("the local activity ran %d times and the workflow saw %v, want %q: %v", attempts, seen, want, kinds)
			}
			if strings.HasSuffix(name, "before another") || name == "before many" {
				// The first activity and the cleanup ran as well.
				if completed != others+2 {
					t.Errorf("%d local activities ran after the first, and history has %d results: %v", others, completed-2, kinds)
				}
				if waited := cleaned.Sub(asked); waited > 3*time.Second {
					t.Errorf("the workflow saw the cancellation after %s", waited)
				}
			}
			t.Log(attempts, others, seen, kinds)
		})
	}
}

// recorded waits until the run's history has an event of the kind.
func recorded(ctx context.Context, run *client.Handle[string], kind string) error {
	for {
		for event, err := range run.HistoryEvents(ctx, client.HistoryOptions{}) {
			if err != nil {
				return err
			}
			if event.EventType == kind {
				return nil
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
}
