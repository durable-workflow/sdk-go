package worker

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/workflow"
)

// forgetfulRuntime hands out one activity and can lose its registrations.
type forgetfulRuntime struct {
	mu            sync.Mutex
	known         bool
	registrations int
	forgetAlways  bool
	refuse        bool
	offer         bool
	completions   int

	staleQueries    bool
	staleQueryPolls int
	polls           int
	arguments       any

	// superseded refuses heartbeats and hands out nothing, until the worker
	// registers again. The registration's activities can still report.
	superseded bool
	// replaced refuses what another process with the worker's ID makes the
	// Server refuse.
	replaced bool

	// forgetAt offers a workflow task, and forgets the worker at the request
	// for that task that ends so.
	forgetAt     string
	offered      bool
	taskRequests []string

	// slots are those that each heartbeat reported.
	slots        []workerTaskSlots
	deregistered bool
}

func (runtime *forgetfulRuntime) locked(change func()) {
	runtime.mu.Lock()
	defer runtime.mu.Unlock()
	change()
}

func (runtime *forgetfulRuntime) ServeHTTP(w http.ResponseWriter, request *http.Request) {
	body, _ := io.ReadAll(request.Body)
	path := strings.TrimPrefix(request.URL.Path, "/api")
	w.Header().Set("Content-Type", "application/json")
	answer := func(status int, body string) {
		w.WriteHeader(status)
		_, _ = io.WriteString(w, body)
	}
	if strings.HasSuffix(path, "/poll") {
		time.Sleep(10 * time.Millisecond)
	}
	runtime.mu.Lock()
	defer runtime.mu.Unlock()
	_, taskRequest, _ := strings.Cut(path, "/workflow-tasks/task-1/")
	if path == "/worker/heartbeat" {
		var report struct {
			Slots workerTaskSlots `json:"task_slots"`
		}
		_ = json.Unmarshal(body, &report)
		runtime.slots = append(runtime.slots, report.Slots)
	}
	switch {
	case taskRequest != "":
		runtime.taskRequests = append(runtime.taskRequests, taskRequest)
		if taskRequest == runtime.forgetAt {
			runtime.known = false
		}
		if runtime.known {
			answer(200, `{"recorded":true}`)
		} else {
			answer(409, `{"reason":"worker_not_registered","message":"worker_not_registered"}`)
		}
	case path == "/cluster/info":
		answer(200, clusterInfo)
	case path == "/worker/register" && runtime.refuse:
		answer(422, `{"reason":"invalid_registration","message":"refused"}`)
	case path == "/worker/register":
		runtime.registrations++
		runtime.known, runtime.superseded = !runtime.forgetAlways, false
		answer(200, `{"registered":true,"worker_id":"owner","task_queue":"queue","namespace":"default","runtime":"go","heartbeat_interval_seconds":1,"capabilities":["query_tasks"],"registration_token":"`+fixtureFence+`"}`)
	case strings.HasSuffix(path, "/deregister"):
		runtime.deregistered = true
		answer(200, `{"worker_id":"owner","outcome":"deregistered","recovered_workflow_task_count":0,"registration_token":"`+fixtureFence+`"}`)
	case path == "/worker/heartbeat" && runtime.superseded:
		answer(409, `{"reason":"worker_registration_superseded","error":"Worker registration was fenced after its leases were recovered."}`)
	case (path == "/worker/heartbeat" || strings.HasSuffix(path, "/deregister")) && runtime.replaced:
		answer(409, `{"reason":"lease_credential_mismatch","message":"lease_credential_mismatch"}`)
	case strings.HasSuffix(path, "/poll") && runtime.superseded:
		answer(200, `{"task":null,"poll_status":"stale_worker_registration"}`)
	case strings.HasSuffix(path, "/complete") && (runtime.superseded || runtime.replaced):
		runtime.completions++
		answer(200, `{"task_id":"task-1","activity_attempt_id":"attempt-1","attempt_id":"attempt-1","outcome":"completed","recorded":true}`)
	case path == "/worker/query-tasks/poll" && (runtime.staleQueries || !runtime.known):
		runtime.staleQueryPolls++
		answer(200, `{"task":null,"poll_status":"stale_worker_registration"}`) // A poll for queries says it this way.
	case strings.HasSuffix(path, "/poll") && !runtime.known:
		answer(409, `{"reason":"worker_not_registered","message":"worker_not_registered"}`)
	case strings.HasSuffix(path, "/poll") && runtime.offer:
		runtime.offer = false
		claim, _ := json.Marshal(map[string]any{"task": map[string]any{
			"task_id": "task-1", "activity_attempt_id": "attempt-1", "attempt_number": 1, "activity_type": "example.echo",
			"workflow_id": "order-1", "run_id": "run-1", "lease_owner": "owner", "lease_expires_at": time.Now().Add(time.Minute).UTC().Format(time.RFC3339Nano),
			"payload_codec": "avro", "arguments": runtime.arguments,
		}})
		answer(200, string(claim))
	case path == "/worker/workflow-tasks/poll" && runtime.forgetAt != "" && !runtime.offered:
		runtime.offered = true
		token, last := "", 2
		if runtime.forgetAt == "history" {
			token, last = "more", 3
		}
		claim, _ := json.Marshal(map[string]any{"server_time": time.Now(), "task": map[string]any{
			"task_id": "task-1", "task_kind": "workflow", "workflow_task_attempt": 1, "workflow_type": "order",
			"workflow_id": "order-1", "run_id": "run-1", "lease_owner": "owner", "lease_expires_at": time.Now().Add(time.Minute).UTC().Format(time.RFC3339Nano),
			"payload_codec": "avro", "arguments": runtime.arguments, "next_history_page_token": token,
			"last_history_sequence": last, "replay_clock": map[string]any{"schema": "durable-workflow.worker-replay-clock/v1", "source": "run_started_at", "workflow_run_id": "run-1", "started_at": "2026-12-02T12:00:00Z"},
			"history_events": []any{map[string]any{"sequence": 1, "event_type": "StartAccepted"}, map[string]any{"sequence": 2, "event_type": "WorkflowStarted"}},
		}})
		answer(200, string(claim))
	case strings.HasSuffix(path, "/poll"):
		runtime.polls++
		answer(200, `{"task":null}`)
	case strings.HasSuffix(path, "/status"):
		continueActivity(w, "task-1", "attempt-1")
	case strings.Contains(path, "/activity-tasks/"):
		runtime.completions++
		answer(404, `{"reason":"task_not_found","message":"Activity task not found."}`)
	default:
		answer(200, `{"worker_id":"owner","acknowledged":true}`)
	}
}

func startForgottenWorker(t *testing.T, runtime *forgetfulRuntime, slots int, logs io.Writer, run func(context.Context, input) (string, error)) (*Worker, <-chan error) {
	t.Helper()
	server := httptest.NewServer(runtime)
	t.Cleanup(server.Close)
	var registry Registry
	if err := RegisterActivity(&registry, durableworkflow.Activity[input, string]("example.echo"), run); err != nil {
		t.Fatal(err)
	}
	w := New(&registry, Config{
		Endpoint: server.URL, Token: "token", WorkerID: "owner", TaskQueue: "queue", MaxConcurrentActivityTasks: slots,
		ShutdownTimeout: time.Second, Logger: slog.New(slog.NewTextHandler(logs, nil)),
	})
	finished := make(chan error, 1)
	go func() { finished <- w.Run(t.Context()) }()
	return w, finished
}

func (runtime *forgetfulRuntime) await(t *testing.T, what string, reached func() bool) {
	t.Helper()
	awaitRefusedToken(t, what, func() (yes bool) {
		runtime.locked(func() { yes = reached() })
		return yes
	})
}

func TestAForgottenWorkerRegistersAgainAndItsActivityFinishes(t *testing.T) {
	runtime, logs := &forgetfulRuntime{offer: true, arguments: encodeHistoryValue(t, []any{input{}})}, &lockedBuffer{}
	running, finish := make(chan struct{}), make(chan struct{})
	w, finished := startForgottenWorker(t, runtime, 2, logs, func(ctx context.Context, _ input) (string, error) {
		close(running)
		select {
		case <-finish:
			return "done", nil
		case <-ctx.Done():
			return "", ctx.Err()
		}
	})
	<-running
	var before int
	runtime.locked(func() { runtime.known, before = false, runtime.polls })
	runtime.await(t, "polls of the new registration", func() bool { return runtime.registrations == 2 && runtime.polls > before+3 })
	// Longer than the shutdown timeout: losing the registration isn't a stop.
	time.Sleep(1200 * time.Millisecond)
	runtime.locked(func() {
		if runtime.completions != 0 {
			t.Error("the activity ended with its registration")
		}
	})
	close(finish)
	runtime.await(t, "the activity's result", func() bool { return runtime.completions == 1 })
	if err := w.Stop(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := awaitRunEnd(t, finished); err != nil {
		t.Fatal(err)
	}
	text := logs.String()
	if strings.Count(text, "registers again") != 1 || strings.Count(text, "took no result") != 1 {
		t.Fatal(text)
	}
}

// Registering again waits until the running tasks have reported.
func TestASupersededWorkerRegistersAgainAfterItsActivityHasFinished(t *testing.T) {
	runtime, logs := &forgetfulRuntime{offer: true, arguments: encodeHistoryValue(t, []any{input{}})}, &lockedBuffer{}
	running, finish := make(chan struct{}), make(chan struct{})
	w, finished := startForgottenWorker(t, runtime, 2, logs, func(ctx context.Context, _ input) (string, error) {
		close(running)
		select {
		case <-finish:
			return "done", nil
		case <-ctx.Done():
			return "", ctx.Err()
		}
	})
	<-running
	runtime.locked(func() { runtime.superseded = true })
	awaitRefusedToken(t, "the refused heartbeat", func() bool { return strings.Contains(logs.String(), "to another one") })
	// Longer than the shutdown timeout: losing the registration isn't a stop.
	time.Sleep(1200 * time.Millisecond)
	runtime.locked(func() {
		if runtime.registrations != 1 || runtime.completions != 0 {
			t.Errorf("%d registrations and %d results while the activity runs", runtime.registrations, runtime.completions)
		}
	})
	close(finish)
	var before int
	runtime.await(t, "the new registration", func() bool { before = runtime.polls; return runtime.registrations == 2 })
	runtime.await(t, "polls of the new registration", func() bool { return runtime.polls > before+3 && runtime.completions == 1 })
	if err := w.Stop(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := awaitRunEnd(t, finished); err != nil {
		t.Fatal(err)
	}
	if text := logs.String(); strings.Count(text, "registers again") != 1 {
		t.Fatal(text)
	}
}

// The Server gives the tasks of a worker that it doesn't hear from to another one.
func TestAStoppingWorkerReportsUntilItsLastTaskHasEnded(t *testing.T) {
	runtime := &forgetfulRuntime{offer: true, arguments: encodeHistoryValue(t, []any{input{}})}
	server := httptest.NewServer(runtime)
	t.Cleanup(server.Close)
	running, finish := make(chan struct{}), make(chan struct{})
	var registry Registry
	if err := RegisterActivity(&registry, durableworkflow.Activity[input, string]("example.echo"), func(ctx context.Context, _ input) (string, error) {
		close(running)
		select {
		case <-finish:
			return "done", nil
		case <-ctx.Done():
			return "", ctx.Err()
		}
	}); err != nil {
		t.Fatal(err)
	}
	w := New(&registry, Config{
		Endpoint: server.URL, Token: "token", WorkerID: "owner", TaskQueue: "queue", MaxConcurrentActivityTasks: 2,
		ShutdownTimeout: time.Minute, Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	finished := make(chan error, 1)
	go func() { finished <- w.Run(ctx) }()
	<-running
	runtime.await(t, "a free slot", func() bool { return len(runtime.slots) > 0 && runtime.slots[0].ActivityAvailable == 1 })
	var before int
	runtime.locked(func() { stop(); before = len(runtime.slots) })
	runtime.await(t, "heartbeats of the stopping worker", func() bool { return len(runtime.slots) > before+1 })
	runtime.locked(func() {
		last := runtime.slots[len(runtime.slots)-1]
		if last.ActivityAvailable != 0 || last.SessionAvailable == nil || *last.SessionAvailable != 0 {
			t.Errorf("a stopping worker offers %+v", last)
		}
		if runtime.deregistered {
			t.Error("the worker signed off while its activity runs")
		}
	})
	close(finish)
	if err := awaitRunEnd(t, finished); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	runtime.locked(func() {
		if runtime.completions != 1 || !runtime.deregistered {
			t.Errorf("%d results, signed off %t", runtime.completions, runtime.deregistered)
		}
	})
}

func TestAnIdleSupersededWorkerRegistersAgain(t *testing.T) {
	runtime, logs := &forgetfulRuntime{}, &lockedBuffer{}
	w, finished := startForgottenWorker(t, runtime, 2, logs, func(context.Context, input) (string, error) { return "", nil })
	runtime.await(t, "polls", func() bool { return runtime.polls > 3 })
	var before int
	runtime.locked(func() { runtime.superseded, before = true, runtime.polls })
	runtime.await(t, "polls of the new registration", func() bool { return runtime.registrations == 2 && runtime.polls > before+3 })
	if err := w.Stop(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := awaitRunEnd(t, finished); err != nil {
		t.Fatal(err)
	}
}

// If both processes registered again, they would take the ID from each other
// for good. If the replaced one went on, it would take tasks that it can't answer.
func TestAWorkerStopsWhenAnotherProcessRegistersItsID(t *testing.T) {
	runtime, logs := &forgetfulRuntime{offer: true, arguments: encodeHistoryValue(t, []any{input{}})}, &lockedBuffer{}
	running, finish := make(chan struct{}), make(chan struct{})
	_, finished := startForgottenWorker(t, runtime, 2, logs, func(ctx context.Context, _ input) (string, error) {
		close(running)
		select {
		case <-finish:
			return "done", nil
		case <-ctx.Done():
			return "", ctx.Err()
		}
	})
	<-running
	runtime.locked(func() { runtime.replaced = true })
	awaitRefusedToken(t, "the refused heartbeat", func() bool { return strings.Contains(logs.String(), "has registered its worker ID") })
	close(finish)
	err := awaitRunEnd(t, finished)
	var inUse *WorkerIDInUseError
	if !errors.As(err, &inUse) || inUse.WorkerID != "owner" ||
		err.Error() != `another process has registered the worker ID "owner", so this worker stops: give each worker process a WorkerID of its own` {
		t.Fatalf("Run returned %v", err)
	}
	runtime.locked(func() {
		if runtime.registrations != 1 || runtime.completions != 1 {
			t.Errorf("%d registrations and %d results, want one of each", runtime.registrations, runtime.completions)
		}
	})
	if text := logs.String(); strings.Count(text, "another process has registered its worker ID") != 1 {
		t.Fatal(text)
	}
}

func TestAQueryPollLeavesTheRegistrationToTheOtherPolls(t *testing.T) {
	runtime := &forgetfulRuntime{staleQueries: true}
	server := httptest.NewServer(runtime)
	t.Cleanup(server.Close)
	var registry Registry
	flow := durableworkflow.Workflow[durableworkflow.Unit, string]("idle")
	if err := RegisterWorkflow(&registry, flow, func(workflow.Context, durableworkflow.Unit) (string, error) { return "", nil }); err != nil {
		t.Fatal(err)
	}
	if err := RegisterQuery(&registry, flow, durableworkflow.Query[durableworkflow.Unit, string]("state"), func(workflow.ReadOnlyContext, durableworkflow.Unit) (string, error) { return "", nil }); err != nil {
		t.Fatal(err)
	}
	w := New(&registry, Config{
		Endpoint: server.URL, Token: "token", WorkerID: "owner", TaskQueue: "queue",
		ShutdownTimeout: time.Second, Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	finished := make(chan error, 1)
	go func() { finished <- w.Run(t.Context()) }()
	runtime.await(t, "a query poll", func() bool { return runtime.staleQueryPolls > 0 })
	time.Sleep(500 * time.Millisecond)
	runtime.locked(func() {
		if runtime.staleQueryPolls != 1 || runtime.registrations != 1 {
			t.Error(runtime.staleQueryPolls, runtime.registrations)
		}
	})
	if err := w.Stop(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := awaitRunEnd(t, finished); err != nil {
		t.Fatal(err)
	}
}

func TestAForgottenWorkerEndsIfItsNewRegistrationIsRefused(t *testing.T) {
	runtime := &forgetfulRuntime{}
	_, finished := startForgottenWorker(t, runtime, 1, io.Discard, func(context.Context, input) (string, error) { return "", nil })
	runtime.await(t, "a poll", func() bool { return runtime.polls > 0 })
	runtime.locked(func() { runtime.known, runtime.refuse = false, true })
	if err := awaitRunEnd(t, finished); err == nil || !strings.Contains(err.Error(), "invalid_registration") {
		t.Fatal(err)
	}
}

func TestAForgottenWorkerStopsWhileItWaits(t *testing.T) {
	runtime, logs := &forgetfulRuntime{forgetAlways: true}, &lockedBuffer{}
	w, finished := startForgottenWorker(t, runtime, 1, logs, func(context.Context, input) (string, error) { return "", nil })
	runtime.await(t, "a third registration", func() bool { return runtime.registrations == 3 })
	time.Sleep(200 * time.Millisecond) // It waits 2 s now.
	_ = w.Stop(t.Context())
	if err := awaitRunEnd(t, finished); err != nil {
		t.Fatal(err)
	}
	if count := strings.Count(logs.String(), "registers again"); count != 3 {
		t.Fatal(count, logs.String())
	}
}

func TestRegisterAgainDelay(t *testing.T) {
	for forgotten, seconds := range []int{0, 1, 2, 4, 8, 16, 32, 60, 60} {
		if delay := registerAgainDelay(forgotten); delay != time.Duration(seconds)*time.Second {
			t.Error(forgotten, delay)
		}
	}
}

func TestAWorkerThatIsForgottenDuringAWorkflowTaskDropsTheTask(t *testing.T) {
	for _, at := range []string{"complete", "fail", "history"} {
		t.Run(at, func(t *testing.T) {
			runtime, logs := &forgetfulRuntime{forgetAt: at, arguments: encodeHistoryValue(t, []any{input{}})}, &lockedBuffer{}
			server := httptest.NewServer(runtime)
			t.Cleanup(server.Close)
			var registry Registry
			flow := durableworkflow.Workflow[input, string]("order")
			if err := RegisterWorkflow(&registry, flow, func(workflow.Context, input) (string, error) {
				if at == "fail" {
					panic("a fault in the workflow's code")
				}
				return "done", nil
			}); err != nil {
				t.Fatal(err)
			}
			w := New(&registry, Config{
				Endpoint: server.URL, Token: "token", WorkerID: "owner", TaskQueue: "queue",
				ShutdownTimeout: time.Second, Logger: slog.New(slog.NewTextHandler(logs, nil)),
			})
			finished := make(chan error, 1)
			go func() { finished <- w.Run(t.Context()) }()
			t.Cleanup(func() {
				if t.Failed() {
					t.Log(logs.String())
				}
			})
			runtime.await(t, "polls of the new registration", func() bool { return runtime.registrations == 2 && runtime.polls > 3 })
			if err := w.Stop(t.Context()); err != nil {
				t.Fatal(err)
			}
			if err := awaitRunEnd(t, finished); err != nil {
				t.Fatal(err)
			}
			if requests := strings.Join(runtime.taskRequests, " "); requests != at {
				t.Error("requests for the task:", requests)
			}
			text := logs.String()
			if strings.Count(text, "registers again") != 1 || strings.Contains(text, "worker_not_registered") ||
				strings.Contains(text, "a fault in the workflow's code") != (at == "fail") {
				t.Error(text)
			}
		})
	}
}
