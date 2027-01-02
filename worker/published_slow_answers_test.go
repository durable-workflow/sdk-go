package worker_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/client"
	"go.durable-workflow.com/sdk/worker"
	"go.durable-workflow.com/sdk/workflow"
)

// slowAnswers holds back each answer to a renewal of a task's lease and to a
// local activity's outcome. The Server has the request at once.
type slowAnswers struct {
	// reported is when a local activity's end first went out after returned.
	returned, reported *atomic.Int64
}

func (slow slowAnswers) RoundTrip(request *http.Request) (*http.Response, error) {
	if path := request.URL.Path; slow.returned.Load() != 0 && (strings.HasSuffix(path, "/complete") || strings.HasSuffix(path, "/outcome")) {
		slow.reported.CompareAndSwap(0, time.Now().UnixNano())
	}
	answer, err := http.DefaultTransport.RoundTrip(request)
	if path := request.URL.Path; strings.Contains(path, "/workflow-tasks/") {
		for _, slow := range []string{"/heartbeat", "/control", "/outcome"} {
			if strings.HasSuffix(path, slow) {
				time.Sleep(1500 * time.Millisecond)
			}
		}
	}
	return answer, err
}

// The Server's answers are slow. A local activity that ends in time runs once and
// is reported at once, and one that is over its limit times out on time.
func TestPublishedServerSlowAnswersDecideNothing(t *testing.T) {
	step := dw.Activity[messageInput, string]("limited")
	for name, form := range map[string]struct {
		takes, limit time.Duration
		result       string
		group        int64
	}{
		"in time":             {2400 * time.Millisecond, 3 * time.Second, "done", 0},
		"too late":            {6 * time.Second, 2 * time.Second, "start_to_close", 0},
		"in time in a group":  {2400 * time.Millisecond, 3 * time.Second, "done", 3},
		"too late in a group": {6 * time.Second, 2 * time.Second, "start_to_close", 1},
	} {
		// What the worker saw first was a matter of chance before.
		for range 4 {
			t.Run(name, func(t *testing.T) {
				t.Parallel()
				call := func(ctx workflow.Context) (string, error) {
					return workflow.CallLocalActivityWithOptions(ctx, step, messageInput{}, workflow.LocalActivityOptions{
						StartToCloseTimeout: form.limit, RetryPolicy: &workflow.ActivityRetryPolicy{MaxAttempts: 2},
					})
				}
				run := newMessageRun(t, func(ctx workflow.Context) (string, error) {
					if err := workflow.Sleep(ctx, time.Second); err != nil {
						return "", err
					}
					var results []string
					var err error
					if form.group == 0 {
						results = make([]string, 1)
						results[0], err = call(ctx)
					} else {
						results, err = workflow.Parallel(ctx, slices.Repeat([]func(workflow.Context) (string, error){call}, int(form.group))...)
					}
					var activity *dw.ActivityError
					if errors.As(err, &activity) {
						return fmt.Sprint(activity.TimeoutKind), nil
					}
					return strings.Join(slices.Compact(results), ","), err
				})
				run.stop()
				var runs, told, returned, reported atomic.Int64
				if err := worker.RegisterActivity(&run.registry, step, func(ctx context.Context, _ messageInput) (string, error) {
					runs.Add(1)
					began := time.Now()
					context.AfterFunc(ctx, func() { told.CompareAndSwap(0, int64(time.Since(began))) })
					time.Sleep(form.takes)
					returned.CompareAndSwap(0, time.Now().UnixNano())
					return "done", nil
				}); err != nil {
					t.Fatal(err)
				}
				run.http = &http.Client{Transport: slowAnswers{&returned, &reported}}
				run.work(run.endpoint)
				run.ends(form.result)
				if late := form.takes > form.limit; runs.Load() != max(form.group, 1) && !late {
					t.Errorf("the function ran %d times", runs.Load())
				} else if over := time.Duration(told.Load()) - form.limit; late && form.group == 0 && over > 400*time.Millisecond {
					t.Errorf("the function heard of its limit %v late", over)
				} else if wait := time.Duration(reported.Load() - returned.Load()); !late && (wait < 0 || wait > 500*time.Millisecond) {
					t.Errorf("the end went out after %v", wait)
				}
			})
		}
	}
}

// A local activity fails for good well within its limit, while another one of its
// group runs on. The failure is recorded at once. Later it would count as a
// timeout, and the function would run again.
func TestPublishedServerAFinalFailureDoesNotWaitForItsGroup(t *testing.T) {
	fails, long := dw.Activity[messageInput, string]("fails"), dw.Activity[messageInput, string]("long")
	run := newMessageRun(t, func(ctx workflow.Context) (string, error) {
		if err := workflow.Sleep(ctx, time.Second); err != nil {
			return "", err
		}
		_, err := workflow.Parallel(ctx, func(ctx workflow.Context) (string, error) {
			return workflow.CallLocalActivityWithOptions(ctx, fails, messageInput{}, workflow.LocalActivityOptions{
				StartToCloseTimeout: 2 * time.Second, RetryPolicy: &workflow.ActivityRetryPolicy{MaxAttempts: 2},
			})
		}, func(ctx workflow.Context) (string, error) {
			return workflow.CallLocalActivity(ctx, long, messageInput{})
		})
		var failed *dw.ApplicationError
		if errors.As(err, &failed) {
			return failed.Message, nil
		}
		return "", err
	})
	run.stop()
	var runs, others atomic.Int32
	if err := errors.Join(
		worker.RegisterActivity(&run.registry, fails, func(context.Context, messageInput) (string, error) {
			runs.Add(1)
			return "", &dw.ApplicationError{Type: "Declined", Message: "declined", NonRetryable: true}
		}),
		worker.RegisterActivity(&run.registry, long, func(context.Context, messageInput) (string, error) {
			others.Add(1)
			time.Sleep(4 * time.Second)
			return "done", nil
		}),
	); err != nil {
		t.Fatal(err)
	}
	run.work(run.endpoint)
	run.ends("declined")
	if runs.Load() != 1 || others.Load() != 1 {
		t.Errorf("the functions ran %d and %d times", runs.Load(), others.Load())
	}
}

// The run is cancelled just before its local activity ends, too late for the
// worker to hear of it. The Server refuses the group that the workflow starts
// next, but the local activity counts and doesn't run again.
func TestPublishedServerCancelsJustBeforeALocalActivityEnds(t *testing.T) {
	step := dw.Activity[messageInput, string]("last")
	for end, failure := range map[string]error{
		"ActivityCompleted": nil,
		"ActivityFailed":    &dw.ApplicationError{Type: "Declined", Message: "declined", NonRetryable: true},
	} {
		t.Run(end, func(t *testing.T) {
			t.Parallel()
			run := newMessageRun(t, func(ctx workflow.Context) (string, error) {
				if err := workflow.Sleep(ctx, time.Second); err != nil {
					return "", err
				}
				var failed *dw.ActivityError
				if _, err := workflow.CallLocalActivity(ctx, step, messageInput{}); err != nil && !errors.As(err, &failed) {
					return "", err
				}
				nap := func(ctx workflow.Context) (string, error) { return "slept", workflow.Sleep(ctx, time.Minute) }
				_, err := workflow.Parallel(ctx, nap, nap)
				return "", err
			})
			run.stop()
			var runs atomic.Int32
			if err := worker.RegisterActivity(&run.registry, step, func(ctx context.Context, _ messageInput) (string, error) {
				runs.Add(1)
				time.Sleep(2200 * time.Millisecond) // The worker renews after each second.
				if _, err := run.handle.Cancel(ctx, client.CancelOptions{}); err != nil {
					t.Error(err)
				}
				time.Sleep(200 * time.Millisecond)
				return "done", failure
			}); err != nil {
				t.Fatal(err)
			}
			run.work(run.endpoint)
			var closed *client.Error
			if _, err := run.handle.Result(run.ctx); !errors.As(err, &closed) || closed.Code != "cancelled" {
				t.Errorf("the run ended with %v", err)
			}
			ends := 0
			for _, kind := range run.kinds() {
				if kind == end {
					ends++
				}
			}
			if runs.Load() != 1 || ends != 1 {
				t.Errorf("the function ran %d times: %v", runs.Load(), run.kinds())
			}
		})
	}
}

// slowAdmissions holds back each answer that admits a local activity of a group.
type slowAdmissions struct{}

func (slowAdmissions) RoundTrip(request *http.Request) (*http.Response, error) {
	answer, err := http.DefaultTransport.RoundTrip(request)
	if strings.HasSuffix(request.URL.Path, "/local-activities/prepare") {
		time.Sleep(1500 * time.Millisecond)
	}
	return answer, err
}

// Three local activities of a group are admitted one after the other, slowly. Each
// starts with its own admission, whatever becomes of the others.
func TestPublishedServerStartsALocalActivityWithItsAdmission(t *testing.T) {
	member := dw.Activity[messageInput, string]("member")
	for name, form := range map[string]struct {
		takes  time.Duration
		cancel bool  // the run, while the first one runs
		fails  error // the first one
		want   string
		runs   int32
	}{
		"each ends in time":              {takes: 2400 * time.Millisecond, want: "done", runs: 3},
		"one ends before the last":       {takes: 100 * time.Millisecond, want: "done", runs: 3},
		"one fails before the last":      {takes: 100 * time.Millisecond, want: "declined", runs: 3, fails: &dw.ApplicationError{Type: "Declined", Message: "declined", NonRetryable: true}},
		"one is retried":                 {takes: 100 * time.Millisecond, want: "done", runs: 4, fails: errors.New("busy")},
		"the run is cancelled meanwhile": {takes: 20 * time.Second, want: "cancelled", runs: 1, cancel: true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			run := newMessageRun(t, func(ctx workflow.Context) (string, error) {
				if err := workflow.Sleep(ctx, time.Second); err != nil {
					return "", err
				}
				call := func(name string) func(workflow.Context) (string, error) {
					return func(ctx workflow.Context) (string, error) {
						return workflow.CallLocalActivityWithOptions(ctx, member, messageInput{name}, workflow.LocalActivityOptions{
							StartToCloseTimeout: max(5*time.Second, form.takes), RetryPolicy: &workflow.ActivityRetryPolicy{MaxAttempts: 2},
						})
					}
				}
				results, err := workflow.Parallel(ctx, call("1"), call("2"), call("3"))
				var failed *dw.ApplicationError
				if errors.As(err, &failed) {
					return failed.Message, nil
				}
				return strings.Join(slices.Compact(results), ","), err
			})
			run.stop()
			var runs atomic.Int32
			var stopped atomic.Bool
			if err := worker.RegisterActivity(&run.registry, member, func(ctx context.Context, in messageInput) (string, error) {
				runs.Add(1)
				if form.cancel {
					if _, err := run.handle.Cancel(run.ctx, client.CancelOptions{}); err != nil {
						t.Error(err)
					}
				}
				select {
				case <-time.After(form.takes):
				case <-ctx.Done():
					stopped.Store(true)
					return "", ctx.Err()
				}
				if info, _ := worker.ActivityInfoFromContext(ctx); in.Text == "1" && info.AttemptNumber == 1 && form.fails != nil {
					return "", form.fails
				}
				return "done", nil
			}); err != nil {
				t.Fatal(err)
			}
			run.http = &http.Client{Transport: slowAdmissions{}}
			run.work(run.endpoint)
			if form.cancel {
				var closed *client.Error
				if _, err := run.handle.Result(run.ctx); !errors.As(err, &closed) || closed.Code != "cancelled" || !stopped.Load() {
					t.Errorf("the run ended with %v, stopped = %v", err, stopped.Load())
				}
			} else {
				run.ends(form.want)
			}
			if runs.Load() != form.runs {
				t.Errorf("the functions ran %d times, want %d: %v", runs.Load(), form.runs, run.kinds())
			}
		})
	}
}

// Many short local activities run one after the other in a cancellation scope,
// for longer together than the lease of their task. CI's Server gives a lease of
// 10 seconds.
func TestPublishedServerRunsShortLocalActivitiesForLongerThanALease(t *testing.T) {
	const calls = 24
	step := dw.Activity[messageInput, string]("short")
	run := newMessageRun(t, func(ctx workflow.Context) (string, error) {
		return "done", workflow.WithCancellationScope(ctx, workflow.CancellationScopeOptions{}, func(ctx workflow.Context, _ *workflow.CancellationScope) error {
			for range calls {
				if _, err := workflow.CallLocalActivity(ctx, step, messageInput{}); err != nil {
					return err
				}
			}
			return nil
		})
	})
	run.stop()
	var runs atomic.Int64
	if err := worker.RegisterActivity(&run.registry, step, func(context.Context, messageInput) (string, error) {
		runs.Add(1)
		time.Sleep(600 * time.Millisecond)
		return "done", nil
	}); err != nil {
		t.Fatal(err)
	}
	run.work(run.endpoint)
	run.ends("done")
	if runs.Load() != calls {
		t.Errorf("the function ran %d times; want %d", runs.Load(), calls)
	}
}
