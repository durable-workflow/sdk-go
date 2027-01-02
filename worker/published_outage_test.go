package worker_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/client"
	"go.durable-workflow.com/sdk/worker"
	"go.durable-workflow.com/sdk/workflow"
)

// outageProxy stands between a worker and the Server. fault may take over a
// request before it is forwarded, and lose drops an answer after the Server
// has served the request.
type outageProxy struct {
	*httptest.Server
	fault func(http.ResponseWriter, *http.Request) bool
	lose  func(*http.Request, *http.Response) bool

	mu      sync.Mutex
	answers []string
}

func newOutageProxy(t *testing.T, endpoint string) *outageProxy {
	t.Helper()
	target, err := url.Parse(endpoint)
	if err != nil {
		t.Fatal(err)
	}
	proxy := &outageProxy{}
	forward := &httputil.ReverseProxy{
		Rewrite: func(r *httputil.ProxyRequest) {
			r.SetURL(target)
			// The proxy reads the answers, so its own client must decompress them.
			r.Out.Header.Del("Accept-Encoding")
		},
		ModifyResponse: func(answer *http.Response) error {
			if strings.HasSuffix(answer.Request.URL.Path, "/complete") {
				body, err := io.ReadAll(answer.Body)
				if err != nil {
					return err
				}
				answer.Body = io.NopCloser(strings.NewReader(string(body)))
				proxy.mu.Lock()
				proxy.answers = append(proxy.answers, fmt.Sprintf("%d %s", answer.StatusCode, body))
				proxy.mu.Unlock()
			}
			if proxy.lose != nil && proxy.lose(answer.Request, answer) {
				return errors.New("answer lost")
			}
			return nil
		},
		ErrorHandler: func(w http.ResponseWriter, _ *http.Request, _ error) { closeConnection(w) },
	}
	proxy.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if proxy.fault == nil || !proxy.fault(w, r) {
			forward.ServeHTTP(w, r)
		}
	}))
	t.Cleanup(proxy.Close)
	return proxy
}

// loseTask loses the first poll answer that carries a task. The run then has
// to finish long before the task's lease ends.
func loseTask(path string) func(*outageProxy, *atomic.Int64) func(*testing.T) {
	return func(proxy *outageProxy, _ *atomic.Int64) func(*testing.T) {
		started := time.Now()
		var lost atomic.Bool
		proxy.lose = func(r *http.Request, answer *http.Response) bool {
			if !strings.HasSuffix(r.URL.Path, path) {
				return false
			}
			body, err := io.ReadAll(answer.Body)
			answer.Body = io.NopCloser(bytes.NewReader(body))
			return err == nil && bytes.Contains(body, []byte(`"task":{`)) && !lost.Swap(true)
		}
		return func(t *testing.T) {
			if !lost.Load() || time.Since(started) > 20*time.Second {
				t.Errorf("answer lost: %v; the run ended after %s", lost.Load(), time.Since(started))
			}
		}
	}
}

// completions returns the answers to completions that contain text. It waits
// for want of them, because a run can end before the worker has repeated a
// report.
func (proxy *outageProxy) completions(text string, want int) []string {
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(50 * time.Millisecond) {
		var found []string
		proxy.mu.Lock()
		for _, answer := range proxy.answers {
			if strings.Contains(answer, text) {
				found = append(found, answer)
			}
		}
		proxy.mu.Unlock()
		if len(found) >= want || time.Now().After(deadline) {
			return found
		}
	}
}

func closeConnection(w http.ResponseWriter) {
	if conn, _, err := http.NewResponseController(w).Hijack(); err == nil {
		_ = conn.Close()
	}
}

// Runs one activity through each kind of short outage on a real Native
// Server when DW_TEST_SERVER_URL is set (sdk-go#496). The activity must run once,
// and its result must be recorded once.
func TestPublishedServerOutagesKeepAnActivityResult(t *testing.T) {
	endpoint := os.Getenv("DW_TEST_SERVER_URL")
	if endpoint == "" {
		t.Skip("DW_TEST_SERVER_URL is not set")
	}
	token := os.Getenv("DW_TEST_SERVER_TOKEN")
	if token == "" {
		token = "local-it-token"
	}
	const outage = 8 * time.Second
	type order struct{ ID string }

	for name, prepare := range map[string]func(proxy *outageProxy, ended *atomic.Int64) (verify func(*testing.T)){
		"the connection is refused": func(proxy *outageProxy, ended *atomic.Int64) func(*testing.T) {
			proxy.fault = func(w http.ResponseWriter, _ *http.Request) bool {
				down := ended.Load() != 0 && time.Since(time.UnixMilli(ended.Load())) < outage
				if down {
					closeConnection(w)
				}
				return down
			}
			return nil
		},
		"every answer is 503": func(proxy *outageProxy, ended *atomic.Int64) func(*testing.T) {
			proxy.fault = func(w http.ResponseWriter, _ *http.Request) bool {
				down := ended.Load() != 0 && time.Since(time.UnixMilli(ended.Load())) < outage
				if down {
					w.WriteHeader(http.StatusServiceUnavailable)
				}
				return down
			}
			return nil
		},
		"the answer to the result is lost": func(proxy *outageProxy, _ *atomic.Int64) func(*testing.T) {
			var lost atomic.Bool
			proxy.lose = func(r *http.Request, _ *http.Response) bool {
				return strings.Contains(r.URL.Path, "/activity-tasks/") && strings.HasSuffix(r.URL.Path, "/complete") && !lost.Swap(true)
			}
			return func(t *testing.T) {
				reports := proxy.completions("activity_attempt_id", 2)
				if len(reports) != 2 || !strings.HasPrefix(reports[0], "200 ") || !strings.HasPrefix(reports[1], "409 ") ||
					!strings.Contains(reports[1], `"stale_attempt"`) || !strings.Contains(reports[1], `"activity_status":"completed"`) {
					t.Errorf("answers to the result: %v", reports)
				}
			}
		},
		"the answer that carries a workflow task is lost": loseTask("/workflow-tasks/poll"),
		"the answer that carries an activity is lost":     loseTask("/activity-tasks/poll"),
		"the answer to a workflow task is lost": func(proxy *outageProxy, _ *atomic.Int64) func(*testing.T) {
			var lost atomic.Bool
			proxy.lose = func(r *http.Request, _ *http.Response) bool {
				return strings.Contains(r.URL.Path, "/workflow-tasks/") && strings.HasSuffix(r.URL.Path, "/complete") && !lost.Swap(true)
			}
			return func(t *testing.T) {
				if len(proxy.completions(`"already_completed"`, 1)) != 1 {
					t.Error("the Server did not say that it had recorded the repeated completion")
				}
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()
			var ended atomic.Int64
			var starts atomic.Int32
			proxy := newOutageProxy(t, endpoint)
			verify := prepare(proxy, &ended)

			queue := fmt.Sprintf("go.live.outage.%d", time.Now().UnixNano())
			flow, step := dw.Workflow[order, string](queue), dw.Activity[order, string](queue+".step")
			var registry worker.Registry
			if err := errors.Join(
				worker.RegisterWorkflow(&registry, flow, func(ctx workflow.Context, in order) (string, error) {
					return workflow.CallActivity(ctx, step, in)
				}),
				worker.RegisterActivity(&registry, step, func(_ context.Context, in order) (string, error) {
					starts.Add(1)
					ended.Store(time.Now().UnixMilli())
					return "charged " + in.ID, nil
				}),
			); err != nil {
				t.Fatal(err)
			}
			w := worker.New(&registry, worker.Config{Endpoint: proxy.URL, Token: token, TaskQueue: queue, WorkerID: queue})
			workerCtx, stop := context.WithCancel(context.Background())
			stopped := make(chan struct{})
			go func() {
				defer close(stopped)
				_ = w.Run(workerCtx)
			}()
			defer func() {
				stop()
				<-stopped
			}()

			sdk, err := client.New(client.Config{Endpoint: endpoint, Token: token})
			if err != nil {
				t.Fatal(err)
			}
			handle, err := client.Start(ctx, sdk, flow, client.StartOptions{WorkflowID: queue, TaskQueue: queue}, order{ID: "order-1"})
			if err != nil {
				t.Fatal(err)
			}
			if got, err := handle.Result(ctx); err != nil || got != "charged order-1" || starts.Load() != 1 {
				t.Fatalf("result = %q after %d starts, %v", got, starts.Load(), err)
			}
			completed := 0
			for event, err := range handle.HistoryEvents(ctx, client.HistoryOptions{}) {
				if err != nil {
					t.Fatal(err)
				}
				if event.EventType == "ActivityCompleted" {
					completed++
				}
			}
			if completed != 1 {
				t.Errorf("history has %d ActivityCompleted events", completed)
			}
			if verify != nil {
				verify(t)
			}
		})
	}
}

// The run waits until a cancelled activity has stopped. The Server is away when
// the worker confirms that, so the worker confirms it again. Without that, the
// run would wait for a third of its cleanup time, 20 seconds.
func TestPublishedServerOutagesKeepTheConfirmationOfAStop(t *testing.T) {
	work, clean := dw.Activity[messageInput, string]("work"), dw.Activity[messageInput, string]("clean")
	run := newMessageRun(t, func(ctx workflow.Context) (string, error) {
		options := workflow.ActivityOptions{CancellationPolicy: workflow.ActivityCancellationWaitForStop}
		_, cancelled := workflow.CallActivityWithOptions(ctx, work, messageInput{}, options)
		if _, err := workflow.CallActivity(ctx, clean, messageInput{}); err != nil {
			return "", err
		}
		return "", cancelled
	})
	run.stop()
	var cleanups, refused, until atomic.Int64
	started := make(chan struct{}, 1)
	if err := errors.Join(
		worker.RegisterActivity(&run.registry, work, func(ctx context.Context, _ messageInput) (string, error) {
			started <- struct{}{}
			<-ctx.Done()
			return "", ctx.Err()
		}),
		worker.RegisterActivity(&run.registry, clean, func(context.Context, messageInput) (string, error) {
			cleanups.Add(1)
			return "", nil
		}),
	); err != nil {
		t.Fatal(err)
	}
	proxy := newOutageProxy(t, run.endpoint)
	proxy.fault = func(w http.ResponseWriter, r *http.Request) bool {
		if !strings.HasSuffix(r.URL.Path, "/acknowledge-cancellation") {
			return false
		}
		until.CompareAndSwap(0, time.Now().Add(6*time.Second).UnixMilli())
		if time.Now().UnixMilli() >= until.Load() {
			return false
		}
		refused.Add(1)
		w.WriteHeader(http.StatusServiceUnavailable)
		return true
	}
	run.work(proxy.URL)
	<-started
	asked := time.Now()
	if _, err := run.handle.Cancel(run.ctx, client.CancelOptions{CleanupTimeout: time.Minute}); err != nil {
		t.Fatal(err)
	}
	_, err := run.handle.Result(run.ctx)
	if took := time.Since(asked); took > 18*time.Second || cleanups.Load() != 1 || refused.Load() == 0 {
		t.Errorf("the run ended after %s with %v; %d cleanups, %d refused\n%v", took, err, cleanups.Load(), refused.Load(), run.kinds())
	}
}
