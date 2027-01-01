package worker_test

import (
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
	"go.durable-workflow.com/sdk/workflow"
)

// Updates arrive during the first attempt of a local activity. They're answered
// before the next attempt, whatever their handlers do and whoever runs it.
func TestPublishedServerAnswersUpdatesBeforeTheNextAttempt(t *testing.T) {
	retried := func(ctx workflow.Context) (string, error) {
		return workflow.CallLocalActivityWithOptions(ctx, messageRetry, messageInput{"retried"}, workflow.LocalActivityOptions{
			RetryPolicy: &workflow.ActivityRetryPolicy{MaxAttempts: 2, Backoff: []time.Duration{5 * time.Second}},
		})
	}
	inGroup := func(ctx workflow.Context) (string, error) {
		results, err := workflow.Parallel(ctx, retried, func(ctx workflow.Context) (string, error) {
			return "", workflow.Sleep(ctx, time.Second)
		})
		return strings.Join(results, ""), err
	}
	inScope := func(body func(workflow.Context) (string, error)) func(workflow.Context) (string, error) {
		return func(ctx workflow.Context) (result string, err error) {
			err = workflow.WithCancellationScope(ctx, workflow.CancellationScopeOptions{}, func(ctx workflow.Context, scope *workflow.CancellationScope) error {
				messagesOf(ctx).scope = scope
				result, err = body(ctx)
				return err
			})
			var cancelled *workflow.CancellationError
			if errors.As(err, &cancelled) {
				return cancelled.Reason, nil
			}
			return result, err
		}
	}
	for name, test := range map[string]struct {
		code func(workflow.Context) (string, error)
		ask  dw.UpdateRef[messageInput, string]
		lost bool
		want string
		// attempts is how often the local activity starts.
		attempts int
	}{
		"in a group":               {inGroup, messageAsk, false, "retried a,b", 2},
		"in a scope":               {inScope(retried), messageAsk, false, "retried a,b", 2},
		"without the first worker": {inGroup, messageAsk, true, "retried a,b", 2},
		"cancelling the scope":     {inScope(retried), messageStop, false, "b a,b", 1},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			run := newMessageRun(t, func(ctx workflow.Context) (string, error) {
				if err := workflow.Sleep(ctx, time.Second); err != nil {
					return "", err
				}
				result, err := test.code(ctx)
				if err != nil {
					return "", err
				}
				_, err = awaitMessages(ctx, 2)
				return result + " " + strings.Join(messagesOf(ctx).got, ","), err
			})
			died := make(chan struct{})
			if test.lost {
				var gone atomic.Bool
				proxy := newOutageProxy(t, run.endpoint)
				proxy.fault = func(w http.ResponseWriter, _ *http.Request) bool {
					if gone.Load() {
						closeConnection(w)
					}
					return gone.Load()
				}
				proxy.lose = func(r *http.Request, _ *http.Response) bool {
					last := strings.HasSuffix(r.URL.Path, "/cancellation-scopes/checkpoint") && !gone.Swap(true)
					if last {
						close(died)
					}
					return last
				}
				run.stop()
				run.work(proxy.URL)
			}
			run.waitFor("ActivityStarted", 1)
			first, misread, err := run.ask(messageAsk, "a"), (*client.UpdateHandle[string])(nil), error(nil)
			if misread, err = client.StartUpdate(run.ctx, run.handle, messageOther, messageMisread{[]int{1}}, client.UpdateOptions{}); err != nil {
				t.Fatal(err)
			}
			last := run.ask(test.ask, "b")
			if test.lost {
				select {
				case <-died:
				case <-run.ctx.Done():
					t.Fatalf("no answer went out ahead: %v", run.kinds())
				}
				run.stop()
				run.work(run.endpoint)
			}
			for want, handle := range map[string]*client.UpdateHandle[string]{"a": first, "a,b": last} {
				if got, err := handle.Result(run.ctx); err != nil || got != want {
					t.Errorf("answer %q, %v; want %q", got, err, want)
				}
			}
			if got, err := misread.Result(run.ctx); err == nil {
				t.Errorf("the misread update was answered with %q", got)
			}
			var starts, answers []int
			for index, event := range run.ends(test.want) {
				switch event.Kind {
				case "ActivityStarted":
					starts = append(starts, index)
				case "UpdateCompleted":
					answers = append(answers, index)
				}
			}
			if len(starts) != test.attempts || len(answers) != 3 || len(starts) == 2 && slices.Max(answers) > starts[1] {
				t.Errorf("attempts started at %v, updates were answered at %v: %v", starts, answers, fmt.Sprint(run.kinds()))
			}
		})
	}
}
