package worker

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/internal/transport"
)

type refusingRuntime struct {
	mu      sync.Mutex
	refuse  map[string]int
	answers map[string]int
}

func (runtime *refusingRuntime) set(path string, status int) {
	runtime.mu.Lock()
	defer runtime.mu.Unlock()
	if runtime.refuse == nil {
		runtime.refuse = map[string]int{}
	}
	runtime.refuse[path] = status
}

func (runtime *refusingRuntime) count(path string, refused bool) int {
	runtime.mu.Lock()
	defer runtime.mu.Unlock()
	return runtime.answers[answerKey(path, refused)]
}

func answerKey(path string, refused bool) string {
	if refused {
		return path + " refused"
	}
	return path
}

func (runtime *refusingRuntime) ServeHTTP(w http.ResponseWriter, request *http.Request) {
	_, _ = io.Copy(io.Discard, request.Body)
	path := strings.TrimPrefix(request.URL.Path, "/api")
	runtime.mu.Lock()
	status := runtime.refuse[path]
	if runtime.answers == nil {
		runtime.answers = map[string]int{}
	}
	runtime.answers[answerKey(path, status != 0)]++
	runtime.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	switch {
	case status != 0:
		w.WriteHeader(status)
		_, _ = io.WriteString(w, `{"reason":"unauthorized","message":"refused"}`)
	case path == "/cluster/info":
		_, _ = io.WriteString(w, `{"worker_protocol":{"version":"1.20","server_capabilities":{"worker_deregistration_fencing":{"supported":true}}}}`)
	case path == "/worker/register":
		_, _ = io.WriteString(w, `{"registered":true,"worker_id":"owner","task_queue":"queue","namespace":"default","runtime":"go","heartbeat_interval_seconds":1,"registration_token":"`+fixtureFence+`"}`)
	case strings.HasSuffix(path, "/poll"):
		time.Sleep(20 * time.Millisecond)
		_, _ = io.WriteString(w, `{"task":null}`)
	case path == "/worker/heartbeat":
		_, _ = io.WriteString(w, `{"worker_id":"owner","acknowledged":true}`)
	case strings.HasSuffix(path, "/deregister"):
		_, _ = io.WriteString(w, `{"worker_id":"owner","outcome":"deregistered","recovered_workflow_task_count":0,"registration_token":"`+fixtureFence+`"}`)
	default:
		w.WriteHeader(http.StatusNotFound)
	}
}

func startRefusedTokenWorker(t *testing.T, runtime *refusingRuntime, timeout time.Duration, logs io.Writer) (*Worker, <-chan error) {
	t.Helper()
	server := httptest.NewServer(runtime)
	t.Cleanup(server.Close)
	var registry Registry
	if err := RegisterActivity(&registry, durableworkflow.Activity[input, string]("example.echo"), func(context.Context, input) (string, error) { return "", nil }); err != nil {
		t.Fatal(err)
	}
	w := New(&registry, Config{
		Endpoint: server.URL, Token: "a-token-that-stays-private", WorkerID: "owner", TaskQueue: "queue",
		MaxConcurrentActivityTasks: 2, RefusedTokenTimeout: timeout, ShutdownTimeout: time.Second,
		Logger: slog.New(slog.NewTextHandler(logs, nil)),
	})
	finished := make(chan error, 1)
	go func() { finished <- w.Run(t.Context()) }()
	return w, finished
}

func awaitRefusedToken(t *testing.T, what string, reached func() bool) {
	t.Helper()
	for deadline := time.Now().Add(10 * time.Second); !reached(); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for " + what)
		}
	}
}

func awaitRunEnd(t *testing.T, finished <-chan error) error {
	t.Helper()
	select {
	case err := <-finished:
		return err
	case <-time.After(15 * time.Second):
		t.Fatal("the worker didn't stop")
		return nil
	}
}

type lockedBuffer struct {
	mu   sync.Mutex
	data bytes.Buffer
}

func (buffer *lockedBuffer) Write(data []byte) (int, error) {
	buffer.mu.Lock()
	defer buffer.mu.Unlock()
	return buffer.data.Write(data)
}

func (buffer *lockedBuffer) String() string {
	buffer.mu.Lock()
	defer buffer.mu.Unlock()
	return buffer.data.String()
}

func TestAWorkerStopsWhenOneKindOfRequestStaysRefused(t *testing.T) {
	for _, row := range []struct {
		route  string
		status int
	}{
		{"/worker/activity-tasks/poll", 401},
		{"/worker/activity-tasks/poll", 403},
		{"/worker/heartbeat", 403},
	} {
		t.Run(row.route, func(t *testing.T) {
			t.Parallel()
			var runtime refusingRuntime
			var logs lockedBuffer
			_, finished := startRefusedTokenWorker(t, &runtime, 1200*time.Millisecond, &logs)
			awaitRefusedToken(t, "an accepted request", func() bool { return runtime.count(row.route, false) > 0 })
			runtime.set(row.route, row.status)
			err := awaitRunEnd(t, finished)
			var refused *TokenRefusedError
			if !errors.As(err, &refused) || refused.Route != row.route || refused.StatusCode != row.status || refused.Duration < 1200*time.Millisecond {
				t.Fatalf("Run = %v", err)
			}
			if runtime.count(row.route, true) < 2 {
				t.Fatal("the worker didn't try again")
			}
			if text := logs.String() + err.Error(); strings.Contains(text, "a-token-that-stays-private") || !strings.Contains(logs.String(), "level=ERROR") {
				t.Fatal(text)
			}
		})
	}
}

func TestAWorkerGoesOnAfterAShortRefusal(t *testing.T) {
	var runtime refusingRuntime
	const poll = "/worker/activity-tasks/poll"
	w, finished := startRefusedTokenWorker(t, &runtime, time.Minute, io.Discard)
	awaitRefusedToken(t, "a poll", func() bool { return runtime.count(poll, false) > 0 })
	runtime.set(poll, 401)
	awaitRefusedToken(t, "refused polls", func() bool { return runtime.count(poll, true) > 3 })
	polled := runtime.count(poll, false)
	runtime.set(poll, 0)
	awaitRefusedToken(t, "accepted polls", func() bool { return runtime.count(poll, false) > polled+3 })
	if err := w.Stop(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := awaitRunEnd(t, finished); err != nil {
		t.Fatal(err)
	}
}

// Ten pollers send one request at a time while the token is refused. They all
// go on once a poll stays open, before that poll has its answer.
func TestOnePollerAsksWhileTheTokenIsRefused(t *testing.T) {
	t.Parallel()
	const slots = 10
	var gate tokenGate
	var status, refused, open atomic.Int32
	status.Store(http.StatusUnauthorized)
	ctx, cancel := context.WithCancel(t.Context())
	var pollers sync.WaitGroup
	for range slots {
		pollers.Go(func() {
			for ctx.Err() == nil {
				_, _ = gate.poll(ctx, func(err error) bool {
					var answer *transport.Error
					return errors.As(err, &answer) && answer.StatusCode == http.StatusUnauthorized
				}, func() (bool, error) {
					switch answer := int(status.Load()); answer {
					case http.StatusOK:
						open.Add(1)
						<-ctx.Done()
						return false, ctx.Err()
					case http.StatusUnauthorized:
						refused.Add(1)
						fallthrough
					default:
						time.Sleep(5 * time.Millisecond)
						return false, &transport.Error{StatusCode: answer}
					}
				})
			}
		})
	}
	awaitRefusedToken(t, "three rounds of refusals", func() bool { return refused.Load() >= slots+2 })
	if polls := refused.Load(); polls > slots+3 {
		t.Errorf("%d refused polls, want one of each poller and then one at a time", polls)
	}
	// An answer that says nothing about the token leaves the turn to the next poller.
	status.Store(http.StatusServiceUnavailable)
	time.Sleep(200 * time.Millisecond)
	status.Store(http.StatusOK)
	awaitRefusedToken(t, "every poller", func() bool { return open.Load() == slots })
	cancel()
	pollers.Wait()
}

func TestANegativeRefusedTokenTimeoutStopsAtTheFirstRefusal(t *testing.T) {
	var runtime refusingRuntime
	_, finished := startRefusedTokenWorker(t, &runtime, -1, io.Discard)
	awaitRefusedToken(t, "a poll", func() bool { return runtime.count("/worker/activity-tasks/poll", false) > 0 })
	runtime.set("/worker/activity-tasks/poll", 401)
	var refused *TokenRefusedError
	if err := awaitRunEnd(t, finished); !errors.As(err, &refused) || refused.StatusCode != 401 {
		t.Fatalf("Run = %v", err)
	}
}

func TestARefusalAtTheStartStopsAtOnce(t *testing.T) {
	var runtime refusingRuntime
	runtime.set("/worker/register", 401)
	_, finished := startRefusedTokenWorker(t, &runtime, 0, io.Discard)
	if err := awaitRunEnd(t, finished); err == nil || runtime.count("/worker/register", true) != 1 {
		t.Fatalf("Run = %v after %d registrations", err, runtime.count("/worker/register", true))
	}
}

func TestEachKindOfRequestIsCountedByItself(t *testing.T) {
	now := time.Unix(0, 0)
	refused := &refusedToken{timeout: 5 * time.Minute, logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
		now: func() time.Time { return now }, kinds: map[string]*refusedKind{}}
	answer := func(at time.Duration, path string, status int) *TokenRefusedError {
		now = time.Unix(0, 0).Add(at)
		return refused.answered(t.Context(), path, status)
	}
	for _, step := range []struct {
		at     time.Duration
		path   string
		status int
	}{
		{0, "/api/worker/heartbeat", 401},
		{200 * time.Second, "/api/worker/workflow-tasks/one/complete", 403},
		{200 * time.Second, "/api/worker/workflow-tasks/poll", 200},
		{200 * time.Second, "/api/worker/heartbeat", 503},
	} {
		if stop := answer(step.at, step.path, step.status); stop != nil {
			t.Fatal(stop)
		}
	}
	stop := answer(5*time.Minute, "/api/worker/heartbeat", 403)
	if stop == nil || stop.Route != "/worker/heartbeat" || stop.StatusCode != 403 || stop.Duration != 5*time.Minute {
		t.Fatalf("heartbeat = %v", stop)
	}
	// A conflict comes from a Server that has accepted the token.
	if stop := answer(6*time.Minute, "/api/worker/workflow-tasks/two/complete", 409); stop != nil {
		t.Fatal(stop)
	}
	if stop := answer(9*time.Minute, "/api/worker/workflow-tasks/three/complete", 401); stop != nil {
		t.Fatal(stop)
	}
	if stop := answer(14*time.Minute, "/api/worker/workflow-tasks/four/complete", 401); stop == nil || stop.Route != "/worker/workflow-tasks/{task_id}/complete" {
		t.Fatalf("completion = %v", stop)
	}
}

func TestAWorkerRequestKindHasNoIDs(t *testing.T) {
	for path, want := range map[string]string{
		"/api/worker/activity-tasks/poll":                                      "/worker/activity-tasks/poll",
		"/api/worker/registrations/owner/deregister":                           "/worker/registrations/{worker_id}/deregister",
		"/api/worker/sessions/documents:1/heartbeat":                           "/worker/sessions/{session_id}/heartbeat",
		"/api/worker/workflow-tasks/task-1/local-activities/attempt-1/outcome": "/worker/workflow-tasks/{task_id}/local-activities/{attempt_id}/outcome",
		"/api/worker/workflow-tasks/task-1/local-activities/prepare":           "/worker/workflow-tasks/{task_id}/local-activities/prepare",
		"/api/worker/workflow-tasks/task-1/cancellation-scopes/open?wait=1":    "/worker/workflow-tasks/{task_id}/cancellation-scopes/open",
	} {
		if got := workerRequestKind(path); got != want {
			t.Errorf("%s = %s, want %s", path, got, want)
		}
	}
}

// A running worker rides out the refusal, and so does the work that it has
// already claimed. Without Run, the caller gets the refusal.
func TestAClaimedActivityOutlastsARefusedToken(t *testing.T) {
	const fence = `"task_id":"task-1","activity_attempt_id":"attempt-1","lease_owner":"owner"`
	for name, running := range map[string]bool{"a running worker": true, "a single activity": false} {
		t.Run(name, func(t *testing.T) {
			var requests atomic.Int32
			var recorded atomic.Bool
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
				path := strings.TrimPrefix(request.URL.Path, "/api/worker/activity-tasks/")
				if path == "poll" {
					writeObservableActivityClaim(t, w)
					return
				}
				if requests.Add(1) <= 3 {
					w.WriteHeader(http.StatusUnauthorized)
					_, _ = io.WriteString(w, `{"reason":"unauthorized"}`)
					return
				}
				switch path {
				case "task-1/status":
					_, _ = io.WriteString(w, `{`+fence+`,"can_continue":true,"cancel_requested":false,"heartbeat_recorded":false}`)
				case "task-1/complete":
					recorded.Store(true)
					_, _ = io.WriteString(w, `{`+fence+`,"recorded":true,"outcome":"completed"}`)
				default:
					t.Errorf("unexpected request %s", path)
				}
			}))
			defer server.Close()
			registration := activityTestRegistration(t, server, bindHandler(RegistrationSite{}, func(ctx context.Context, _ input) (string, error) {
				select {
				case <-ctx.Done():
					return "", context.Cause(ctx)
				case <-time.After(1500 * time.Millisecond):
					return "done", nil
				}
			}))
			registration.observeActivity = true
			registration.followsToken = running
			registration.logger = slog.New(slog.NewTextHandler(io.Discard, nil))
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			worked, err := registration.RunOneActivity(ctx)
			if !worked || (err == nil) != running || recorded.Load() != running {
				t.Fatalf("worked=%t, err=%v, recorded=%t", worked, err, recorded.Load())
			}
		})
	}
}
