package workflowtest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/client"
	"go.durable-workflow.com/sdk/worker"
	"go.durable-workflow.com/sdk/workflow"
)

type sessionJob struct {
	ID   string `json:"id"`
	Mode string `json:"mode"`
}

// sessionTransport counts a worker's activity polls and can lose the
// worker: once lost, every request fails except the completion of the
// activity that was running, as when the process dies right after it
// reports its last result.
type sessionTransport struct {
	lost  atomic.Bool
	polls atomic.Int32
	base  http.RoundTripper
}

func (transport *sessionTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	path := request.URL.Path
	if transport.lost.Load() && !strings.HasSuffix(path, "/complete") {
		return nil, errors.New("the worker is lost")
	}
	if strings.HasSuffix(path, "/worker/activity-tasks/poll") {
		transport.polls.Add(1)
	}
	return transport.base.RoundTrip(request)
}

// sessionState is the part of Native's worker session snapshot the test
// checks.
type sessionState struct {
	Status        string `json:"status"`
	FailureReason string `json:"failure_reason"`
	LeaseOwner    string `json:"lease_owner"`
}

// The pinned dev server runs worker sessions (SDK v1.14.0, sdk-go#294):
// several activities run on the worker that holds the session while
// another capable worker polls; an activity closes the session; a holder
// lost with NoReacquire leaves its session expired; and another worker
// takes over a session whose holder was lost.
func TestPublishedDevServerRunsWorkerSessions(t *testing.T) {
	server, sdk, _ := requireDevServer(t)
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Minute)
	defer cancel()

	const name = "fixture.dev-server-sessions"
	flow := dw.Workflow[sessionJob, string](name)
	use := dw.Activity[sessionJob, string](name + ".use")
	release := dw.Activity[sessionJob, string](name + ".release")
	sessionID := func(job sessionJob) string { return "documents:" + job.ID }

	newWorkflows := func() *worker.Registry {
		var registry worker.Registry
		if err := worker.RegisterWorkflow(&registry, flow, func(ctx workflow.Context, job sessionJob) (string, error) {
			session := &workflow.WorkerSessionOptions{
				ID: sessionID(job), Requirements: []string{"fs:documents"},
				LeaseDuration: 4 * time.Second, TTL: 10 * time.Minute,
			}
			call := func(ref dw.ActivityRef[sessionJob, string], scheduleToStart time.Duration) (string, error) {
				return workflow.CallActivityWithOptions(ctx, ref, job, workflow.ActivityOptions{
					StartToCloseTimeout: 30 * time.Second, ScheduleToStartTimeout: scheduleToStart,
					RetryPolicy: &workflow.ActivityRetryPolicy{MaxAttempts: 1}, WorkerSession: session,
				})
			}
			never := func(err error) (string, error) {
				var activity *dw.ActivityError
				if !errors.As(err, &activity) {
					return "", fmt.Errorf("the activity returned %v, want an activity error", err)
				}
				return "never started: " + string(activity.TimeoutKind), nil
			}
			switch job.Mode {
			case "several":
				// The timer and the activities outlast the four-second
				// lease, so the holder renews it between activities.
				first, err := call(use, 0)
				if err != nil {
					return "", err
				}
				if err := workflow.Sleep(ctx, 5*time.Second); err != nil {
					return "", err
				}
				second, err := call(use, 0)
				if err != nil {
					return "", err
				}
				third, err := call(release, 0)
				if err != nil {
					return "", err
				}
				return strings.Join([]string{first, second, third}, ","), nil
			case "closed":
				first, err := call(release, 0)
				if err != nil {
					return "", err
				}
				_, err = call(use, 3*time.Second)
				next, err := never(err)
				return first + ", then " + next, err
			case "lost":
				session.NoReacquire = true
				first, err := call(use, 0)
				if err != nil {
					return "", err
				}
				_, err = call(use, 3*time.Second)
				next, err := never(err)
				return first + ", then " + next, err
			case "taken-over":
				// The default lease is two minutes. Native orphans the session
				// sooner, when the holder's registration goes stale. The
				// schedule-to-start timeout only ends a run that is never
				// taken over.
				session.LeaseDuration = 0
				first, err := call(use, 0)
				if err != nil {
					return "", err
				}
				second, err := call(use, 2*time.Minute)
				if err != nil {
					return "", err
				}
				return first + "," + second, nil
			}
			return "", fmt.Errorf("unknown mode %q", job.Mode)
		}); err != nil {
			t.Fatal(err)
		}
		return &registry
	}

	// newActivities registers the session activities for one worker. They
	// return the worker's name. onUse runs inside the use activity.
	newActivities := func(workerName string, onUse func()) *worker.Registry {
		var registry worker.Registry
		check := func(ctx context.Context, job sessionJob) error {
			info, ok := worker.ActivityInfoFromContext(ctx)
			if !ok || info.WorkerSessionID != sessionID(job) {
				return fmt.Errorf("the activity runs in session %q, want %q", info.WorkerSessionID, sessionID(job))
			}
			return nil
		}
		if err := worker.RegisterActivity(&registry, use, func(ctx context.Context, job sessionJob) (string, error) {
			if err := check(ctx, job); err != nil {
				return "", err
			}
			if onUse != nil {
				onUse()
			}
			return workerName, nil
		}); err != nil {
			t.Fatal(err)
		}
		if err := worker.RegisterActivity(&registry, release, func(ctx context.Context, job sessionJob) (string, error) {
			if err := check(ctx, job); err != nil {
				return "", err
			}
			if err := worker.CloseWorkerSession(ctx); err != nil {
				return "", err
			}
			return workerName + " closed", nil
		}); err != nil {
			t.Fatal(err)
		}
		return &registry
	}

	// start runs a session-capable worker until the subtest ends and returns
	// its transport.
	start := func(t *testing.T, id, queue string, registry *worker.Registry, transport *sessionTransport) *sessionTransport {
		t.Helper()
		if transport == nil {
			transport = &sessionTransport{base: http.DefaultTransport}
		}
		config := worker.Config{
			Endpoint: server.Endpoint(), Token: server.Token(), TaskQueue: queue, WorkerID: id,
			WorkerSessions: true, SessionCapabilities: []string{"fs:documents"},
			MaxConcurrentActivityTasks: 1, HTTPClient: &http.Client{Transport: transport},
		}
		config.Logger = slog.New(&lostWorkerFilter{lost: transport.lost.Load, next: slog.Default().Handler()})
		w := worker.New(registry, config)
		workerCtx, stop := context.WithCancel(context.Background())
		stopped := make(chan error, 1)
		go func() { stopped <- w.Run(workerCtx) }()
		t.Cleanup(func() {
			stop()
			err := <-stopped
			// A lost worker cannot deregister.
			if err != nil && !errors.Is(err, context.Canceled) && !transport.lost.Load() {
				t.Errorf("worker %s: %v", id, err)
			}
		})
		return transport
	}
	begin := func(t *testing.T, queue string, job sessionJob) *client.Handle[string] {
		t.Helper()
		handle, err := client.Start(ctx, sdk, flow, client.StartOptions{WorkflowID: job.ID, TaskQueue: queue}, job)
		if err != nil {
			t.Fatal(err)
		}
		return handle
	}
	run := func(t *testing.T, queue string, job sessionJob) (*client.Handle[string], string, error) {
		t.Helper()
		handle := begin(t, queue, job)
		got, err := handle.Result(ctx)
		return handle, got, err
	}
	// whenLost waits until the holder is lost.
	whenLost := func(t *testing.T, lost <-chan struct{}) {
		t.Helper()
		select {
		case <-lost:
		case <-ctx.Done():
			t.Fatal("the first activity never ran")
		}
	}
	replay := func(t *testing.T, handle *client.Handle[string]) []string {
		t.Helper()
		export, err := server.ExportHistory(ctx, handle.WorkflowID, handle.RunID)
		if err != nil {
			t.Fatal(err)
		}
		if err := worker.ReplayExport(ctx, newWorkflows(), export); err != nil {
			t.Fatalf("replay %s: %v", handle.WorkflowID, err)
		}
		var exported struct {
			Events []struct {
				Type    string `json:"type"`
				Payload struct {
					Activity struct {
						WorkerSession *struct {
							ID string `json:"session_id"`
						} `json:"worker_session"`
					} `json:"activity"`
				} `json:"payload"`
			} `json:"history_events"`
		}
		if err := json.Unmarshal(export, &exported); err != nil {
			t.Fatal(err)
		}
		var types []string
		for _, event := range exported.Events {
			types = append(types, event.Type)
			if event.Type == "ActivityScheduled" {
				if recorded := event.Payload.Activity.WorkerSession; recorded == nil || recorded.ID != "documents:"+handle.WorkflowID {
					t.Errorf("ActivityScheduled records session %+v, want documents:%s", recorded, handle.WorkflowID)
				}
			}
		}
		return types
	}
	describe := func(t *testing.T, id string) sessionState {
		t.Helper()
		response := controlRequest(ctx, t, server, http.MethodGet, "/api/worker-sessions/"+url.PathEscape(id), nil)
		defer response.Body.Close()
		if response.StatusCode != http.StatusOK {
			t.Fatalf("worker session %s: HTTP %d", id, response.StatusCode)
		}
		var body struct {
			Session sessionState `json:"session"`
		}
		if err := json.NewDecoder(response.Body).Decode(&body); err != nil {
			t.Fatal(err)
		}
		return body.Session
	}
	workflows := func(t *testing.T, queue string) {
		t.Helper()
		start(t, queue+".workflows", queue, newWorkflows(), nil)
	}

	t.Run("several activities run on the holder while another worker polls", func(t *testing.T) {
		began := time.Now()
		queue := name + ".several"
		workflows(t, queue)
		a := start(t, queue+".a", queue, newActivities("a", nil), nil)
		b := start(t, queue+".b", queue, newActivities("b", nil), nil)
		handle, got, err := run(t, queue, sessionJob{ID: queue, Mode: "several"})
		if err != nil {
			t.Fatalf("result: %v", err)
		}
		parts := strings.Split(got, ",")
		holder := parts[0]
		if len(parts) != 3 || (holder != "a" && holder != "b") || parts[1] != holder || parts[2] != holder+" closed" {
			t.Fatalf("result = %q, want three activities on one worker", got)
		}
		other := b
		if holder == "b" {
			other = a
		}
		if other.polls.Load() == 0 {
			t.Fatal("the other worker never polled for activities")
		}
		if state := describe(t, sessionID(sessionJob{ID: queue})); state.Status != "closed" || state.LeaseOwner != queue+"."+holder {
			t.Fatalf("session = %+v, want closed by %s", state, holder)
		}
		types := replay(t, handle)
		if !containsInOrder(types, []string{"ActivityCompleted", "TimerFired", "ActivityCompleted", "ActivityCompleted", "WorkflowCompleted"}) {
			t.Fatalf("history %v", types)
		}
		t.Logf("holder %s, other worker polled %d times, %s", holder, other.polls.Load(), time.Since(began).Round(time.Millisecond))
	})

	t.Run("an activity closes its session", func(t *testing.T) {
		began := time.Now()
		queue := name + ".closed"
		workflows(t, queue)
		start(t, queue+".a", queue, newActivities("a", nil), nil)
		start(t, queue+".b", queue, newActivities("b", nil), nil)
		handle, got, err := run(t, queue, sessionJob{ID: queue, Mode: "closed"})
		if err != nil {
			t.Fatalf("result: %v", err)
		}
		if got != "a closed, then never started: schedule_to_start" && got != "b closed, then never started: schedule_to_start" {
			t.Fatalf("result = %q", got)
		}
		if state := describe(t, sessionID(sessionJob{ID: queue})); state.Status != "closed" {
			t.Fatalf("session = %+v, want closed", state)
		}
		types := replay(t, handle)
		if !containsInOrder(types, []string{"ActivityCompleted", "ActivityScheduled", "ActivityTimedOut", "WorkflowCompleted"}) ||
			countKinds(types)["ActivityStarted"] != 1 {
			t.Fatalf("history %v", types)
		}
		t.Logf("%s", time.Since(began).Round(time.Millisecond))
	})

	t.Run("a lost holder with NoReacquire leaves the session expired", func(t *testing.T) {
		began := time.Now()
		queue := name + ".lost"
		workflows(t, queue)
		holder := &sessionTransport{base: http.DefaultTransport}
		gone := make(chan struct{})
		start(t, queue+".a", queue, newActivities("a", func() {
			// The holder is lost once this activity reports its result.
			// The pause lets a poll already sent end first.
			holder.lost.Store(true)
			time.Sleep(1500 * time.Millisecond)
			close(gone)
		}), holder)
		handle := begin(t, queue, sessionJob{ID: queue, Mode: "lost"})
		whenLost(t, gone)
		other := start(t, queue+".b", queue, newActivities("b", nil), nil)
		got, err := handle.Result(ctx)
		if err != nil {
			t.Fatalf("result: %v", err)
		}
		if got != "a, then never started: schedule_to_start" {
			t.Fatalf("result = %q", got)
		}
		if other.polls.Load() == 0 {
			t.Fatal("the second worker never polled")
		}
		if state := describe(t, sessionID(sessionJob{ID: queue})); state.Status != "expired" || state.FailureReason != "lease_expired" {
			t.Fatalf("session = %+v, want expired with lease_expired", state)
		}
		types := replay(t, handle)
		if !containsInOrder(types, []string{"ActivityCompleted", "ActivityScheduled", "ActivityTimedOut", "WorkflowCompleted"}) ||
			countKinds(types)["ActivityStarted"] != 1 {
			t.Fatalf("history %v", types)
		}
		t.Logf("%s", time.Since(began).Round(time.Millisecond))
	})

	t.Run("another worker takes over a session whose holder was lost", func(t *testing.T) {
		began := time.Now()
		queue := name + ".taken-over"
		workflows(t, queue)
		holder := &sessionTransport{base: http.DefaultTransport}
		var lostAt atomic.Int64
		gone := make(chan struct{})
		start(t, queue+".a", queue, newActivities("a", func() {
			holder.lost.Store(true)
			lostAt.Store(time.Now().UnixNano())
			time.Sleep(1500 * time.Millisecond)
			close(gone)
		}), holder)
		handle := begin(t, queue, sessionJob{ID: queue, Mode: "taken-over"})
		whenLost(t, gone)
		var tookOver atomic.Int64
		start(t, queue+".b", queue, newActivities("b", func() { tookOver.Store(time.Now().UnixNano()) }), nil)
		got, err := handle.Result(ctx)
		if err != nil {
			t.Fatalf("result: %v", err)
		}
		if got != "a,b" {
			t.Fatalf("result = %q, want the second activity on the second worker", got)
		}
		if state := describe(t, sessionID(sessionJob{ID: queue})); state.Status != "active" || state.LeaseOwner != queue+".b" {
			t.Fatalf("session = %+v, want active and held by the second worker", state)
		}
		types := replay(t, handle)
		if !containsInOrder(types, []string{"ActivityCompleted", "ActivityScheduled", "ActivityStarted", "ActivityCompleted", "WorkflowCompleted"}) {
			t.Fatalf("history %v", types)
		}
		t.Logf("taken over %s after the holder was lost, %s in all",
			time.Duration(tookOver.Load()-lostAt.Load()).Round(time.Millisecond), time.Since(began).Round(time.Millisecond))
	})
}

// lostWorkerFilter drops a lost worker's log records, which only repeat
// that its requests fail.
type lostWorkerFilter struct {
	lost func() bool
	next slog.Handler
}

func (filter *lostWorkerFilter) Enabled(ctx context.Context, level slog.Level) bool {
	return !filter.lost() && filter.next.Enabled(ctx, level)
}

func (filter *lostWorkerFilter) Handle(ctx context.Context, record slog.Record) error {
	if filter.lost() {
		return nil
	}
	return filter.next.Handle(ctx, record)
}

func (filter *lostWorkerFilter) WithAttrs(attrs []slog.Attr) slog.Handler {
	return &lostWorkerFilter{lost: filter.lost, next: filter.next.WithAttrs(attrs)}
}

func (filter *lostWorkerFilter) WithGroup(name string) slog.Handler {
	return &lostWorkerFilter{lost: filter.lost, next: filter.next.WithGroup(name)}
}
