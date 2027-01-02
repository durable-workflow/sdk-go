package worker_test

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/worker"
	"go.durable-workflow.com/sdk/workflow"
)

// The Server doesn't answer while one of an activity's few heartbeats is due.
// Unless the worker repeats it, the heartbeat timeout ends the only attempt.
func TestPublishedServerActivityOutlastsAnOutage(t *testing.T) {
	const limit, every = 10 * time.Second, 6 * time.Second
	step := dw.Activity[messageInput, string]("outlasts")
	once := &workflow.ActivityRetryPolicy{MaxAttempts: 1}
	for name, call := range map[string]func(workflow.Context) (string, error){
		"activity": func(ctx workflow.Context) (string, error) {
			return workflow.CallActivityWithOptions(ctx, step, messageInput{}, workflow.ActivityOptions{HeartbeatTimeout: limit, RetryPolicy: once})
		},
		"local activity in a scope": func(ctx workflow.Context) (result string, err error) {
			return result, workflow.WithCancellationScope(ctx, workflow.CancellationScopeOptions{}, func(ctx workflow.Context, _ *workflow.CancellationScope) error {
				result, err = workflow.CallLocalActivityWithOptions(ctx, step, messageInput{}, workflow.LocalActivityOptions{HeartbeatTimeout: limit, RetryPolicy: once})
				return err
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
			var away atomic.Bool
			proxy := newOutageProxy(t, run.endpoint)
			proxy.fault = func(w http.ResponseWriter, request *http.Request) bool {
				if !away.Load() {
					return false
				}
				for away.Load() && request.Context().Err() == nil {
					time.Sleep(10 * time.Millisecond)
				}
				closeConnection(w)
				return true
			}
			if err := worker.RegisterActivity(&run.registry, step, func(ctx context.Context, _ messageInput) (string, error) {
				time.AfterFunc(every-500*time.Millisecond, func() { away.Store(true) })
				time.AfterFunc(every+2500*time.Millisecond, func() { away.Store(false) })
				for range 2 {
					if err := worker.RecordActivityHeartbeat(ctx, worker.ActivityProgress{}); err != nil {
						return "", err
					}
					select {
					case <-time.After(every):
					case <-ctx.Done():
						return "", context.Cause(ctx)
					}
				}
				return "done", nil
			}); err != nil {
				t.Fatal(err)
			}
			run.work(proxy.URL)
			run.ends("done")
		})
	}
}

// outage fails a worker's requests for three seconds, like a Server that is away.
type outage struct {
	away atomic.Bool
	fail func(*http.Request) error
}

func (o *outage) RoundTrip(request *http.Request) (*http.Response, error) {
	if o.away.Load() {
		return nil, o.fail(request)
	}
	return http.DefaultTransport.RoundTrip(request)
}

func (o *outage) begin() {
	o.away.Store(true)
	time.AfterFunc(3*time.Second, func() { o.away.Store(false) })
}

// The Server is away for three seconds during an activity's only attempt. The
// function runs once, whether it goes on afterwards or ends meanwhile.
func TestPublishedServerActivityRunsOnceThroughAnOutage(t *testing.T) {
	const limit = 5 * time.Second
	step := dw.Activity[messageInput, string]("through-an-outage")
	once := &workflow.ActivityRetryPolicy{MaxAttempts: 1}
	local := func(policy workflow.ActivityCancellationPolicy, limit time.Duration) func(workflow.Context) (string, error) {
		return func(ctx workflow.Context) (string, error) {
			return workflow.CallLocalActivityWithOptions(ctx, step, messageInput{}, workflow.LocalActivityOptions{
				HeartbeatTimeout: limit, RetryPolicy: once, CancellationPolicy: policy,
			})
		}
	}
	calls := map[string]func(workflow.Context, time.Duration) (string, error){
		"activity": func(ctx workflow.Context, limit time.Duration) (string, error) {
			return workflow.CallActivityWithOptions(ctx, step, messageInput{}, workflow.ActivityOptions{HeartbeatTimeout: limit, RetryPolicy: once})
		},
		"local activity": func(ctx workflow.Context, limit time.Duration) (string, error) { return local("", limit)(ctx) },
		"local activity in a group": func(ctx workflow.Context, limit time.Duration) (string, error) {
			results, err := workflow.Parallel(ctx, local("", limit), func(ctx workflow.Context) (string, error) {
				return "done", workflow.Sleep(ctx, time.Second)
			})
			if err != nil {
				return "", err
			}
			return results[0], nil
		},
		"local activity with a policy in a scope": func(ctx workflow.Context, limit time.Duration) (result string, err error) {
			return result, workflow.WithCancellationScope(ctx, workflow.CancellationScopeOptions{}, func(ctx workflow.Context, _ *workflow.CancellationScope) error {
				result, err = local(workflow.ActivityCancellationWaitForStop, limit)(ctx)
				return err
			})
		},
	}
	outages := map[string]func(*outage, *http.Request) error{
		"refuses the connection": func(_ *outage, request *http.Request) error {
			refused := request.Clone(request.Context())
			refused.URL.Host = "127.0.0.1:1"
			answer, err := http.DefaultTransport.RoundTrip(refused)
			if err == nil {
				_ = answer.Body.Close()
				return errors.New("port 1 accepts connections")
			}
			return err
		},
		"doesn't answer": func(o *outage, request *http.Request) error {
			for o.away.Load() && request.Context().Err() == nil {
				time.Sleep(10 * time.Millisecond)
			}
			return cmp.Or(request.Context().Err(), io.ErrUnexpectedEOF)
		},
		"loses its answers": func(_ *outage, request *http.Request) error {
			answer, err := http.DefaultTransport.RoundTrip(request)
			if err != nil {
				return err
			}
			_ = answer.Body.Close()
			return io.ErrUnexpectedEOF
		},
	}
	for name, call := range calls {
		for form, fail := range outages {
			for _, beats := range []bool{true, false} {
				t.Run(fmt.Sprintf("%s, %s, heartbeats %v", name, form, beats), func(t *testing.T) {
					t.Parallel()
					away := &outage{}
					away.fail = func(request *http.Request) error { return fail(away, request) }
					run := newMessageRun(t, func(ctx workflow.Context) (string, error) {
						if err := workflow.Sleep(ctx, time.Second); err != nil {
							return "", err
						}
						if !beats {
							return call(ctx, 0)
						}
						return call(ctx, limit)
					})
					run.stop()
					var started atomic.Int64
					if err := worker.RegisterActivity(&run.registry, step, func(ctx context.Context, _ messageInput) (string, error) {
						started.Add(1)
						time.AfterFunc(time.Second, away.begin)
						lasts := 2500 * time.Millisecond // It ends during the outage.
						if beats {
							lasts = limit + time.Second
						}
						for began := time.Now(); time.Since(began) < lasts; {
							if beats {
								if err := worker.RecordActivityHeartbeat(ctx, worker.ActivityProgress{}); err != nil {
									return "", err
								}
							}
							select {
							case <-time.After(500 * time.Millisecond):
							case <-ctx.Done():
								return "", context.Cause(ctx)
							}
						}
						return "done", nil
					}); err != nil {
						t.Fatal(err)
					}
					run.http = &http.Client{Transport: away}
					run.work(run.endpoint)
					run.ends("done")
					if times := started.Load(); times != 1 {
						t.Errorf("the function ran %d times\n%v", times, run.kinds())
					}
				})
			}
		}
	}
}
