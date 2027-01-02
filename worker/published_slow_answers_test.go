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
	"go.durable-workflow.com/sdk/worker"
	"go.durable-workflow.com/sdk/workflow"
)

// slowAnswers holds back each answer to a renewal of a task's lease and to a
// local activity's outcome. The Server has the request at once.
type slowAnswers struct{}

func (slowAnswers) RoundTrip(request *http.Request) (*http.Response, error) {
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

// The Server's answers are slow. A local activity that ends in time runs once, and
// one that is over its limit times out on time.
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
				var runs, told atomic.Int64
				if err := worker.RegisterActivity(&run.registry, step, func(ctx context.Context, _ messageInput) (string, error) {
					runs.Add(1)
					began := time.Now()
					context.AfterFunc(ctx, func() { told.CompareAndSwap(0, int64(time.Since(began))) })
					time.Sleep(form.takes)
					return "done", nil
				}); err != nil {
					t.Fatal(err)
				}
				run.http = &http.Client{Transport: slowAnswers{}}
				run.work(run.endpoint)
				run.ends(form.result)
				if late := form.takes > form.limit; runs.Load() != max(form.group, 1) && !late {
					t.Errorf("the function ran %d times", runs.Load())
				} else if over := time.Duration(told.Load()) - form.limit; late && form.group == 0 && over > 400*time.Millisecond {
					t.Errorf("the function heard of its limit %v late", over)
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
