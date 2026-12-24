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
	"sync/atomic"
	"testing"
	"time"

	"go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/workflow"
)

func TestShutdownCompletesAnInFlightActivityBeforeDeregistering(t *testing.T) {
	t.Run("Stop", func(t *testing.T) { testGracefulActivityDrain(t, false) })
	t.Run("Run cancellation", func(t *testing.T) { testGracefulActivityDrain(t, true) })
}

func testGracefulActivityDrain(t *testing.T, cancelRun bool) {
	t.Helper()
	argument := encodeHistoryValue(t, []any{durableworkflow.Unit{}})
	var reports, deregistrations atomic.Int32
	var delivered atomic.Bool
	workflowPolling := make(chan struct{}, 1)
	activityCalled := make(chan struct{})
	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/cluster/info":
			_, _ = io.WriteString(w, clusterInfo)
		case "/api/worker/register":
			_, _ = io.WriteString(w, `{"registered":true,"worker_id":"owner","task_queue":"queue","namespace":"default","runtime":"go","registration_token":"`+fixtureFence+`"}`)
		case "/api/worker/workflow-tasks/poll":
			_, _ = io.Copy(io.Discard, r.Body)
			select {
			case workflowPolling <- struct{}{}:
			default:
			}
			<-r.Context().Done()
		case "/api/worker/activity-tasks/poll":
			// A leased task is delivered once; later polls wait like an empty
			// long poll, as the Server does. Redelivering it would run the
			// callback again in another of the worker's free slots.
			if !delivered.CompareAndSwap(false, true) {
				_, _ = io.Copy(io.Discard, r.Body)
				<-r.Context().Done()
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"task": map[string]any{
				"task_id": "task-1", "activity_attempt_id": "attempt-1", "lease_owner": "owner",
				"lease_expires_at": time.Now().Add(time.Minute), "activity_type": "fixture.activity",
				"payload_codec": "avro", "arguments": argument,
			}})
		case "/api/worker/activity-tasks/task-1/complete":
			var request struct {
				Result avroEnvelope `json:"result"`
			}
			if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
				t.Error(err)
			}
			got, err := avro.DecodeBlob(request.Result.Blob)
			if err != nil || !got.Equal(avro.String("terminal success")) || deregistrations.Load() != 0 {
				t.Error("activity result changed or was reported after deregistration")
			}
			reports.Add(1)
			_, _ = io.WriteString(w, `{"task_id":"task-1","activity_attempt_id":"attempt-1","recorded":true,"outcome":"completed"}`)
		case "/api/worker/registrations/owner/deregister":
			if reports.Load() != 1 {
				t.Error("worker deregistered before recording its activity")
			}
			deregistrations.Add(1)
			_, _ = io.WriteString(w, `{"worker_id":"owner","outcome":"deregistered","registration_token":"`+fixtureFence+`","recovered_workflow_task_count":0}`)
		case "/api/worker/activity-tasks/task-1/status":
			continueActivity(w, "task-1", "attempt-1")
		default:
			t.Errorf("unexpected worker request %s", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()

	var registry Registry
	activity := durableworkflow.Activity[durableworkflow.Unit, string]("fixture.activity")
	if err := RegisterActivity(&registry, activity, func(ctx context.Context, _ durableworkflow.Unit) (string, error) {
		close(activityCalled)
		select {
		case <-ctx.Done():
			t.Error("Stop cancelled a callback during its grace window")
			return "", ctx.Err()
		case <-release:
			return "terminal success", nil
		}
	}); err != nil {
		t.Fatal(err)
	}
	ref := durableworkflow.Workflow[durableworkflow.Unit, string]("fixture.workflow")
	if err := RegisterWorkflow(&registry, ref, func(workflow.Context, durableworkflow.Unit) (string, error) {
		return "", errors.New("no workflow should run in this fixture")
	}); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer func() {
		cancel()
		select {
		case <-release:
		default:
			close(release)
		}
	}()
	w := New(&registry, Config{
		Endpoint: server.URL, WorkerID: "owner", TaskQueue: "queue", ShutdownTimeout: time.Second,
	})
	runContext, stopRun := context.WithCancel(ctx)
	defer stopRun()
	done := make(chan error, 1)
	go func() { done <- w.Run(runContext) }()
	select {
	case <-activityCalled:
	case <-ctx.Done():
		t.Fatal("worker did not call its activity")
	}
	select {
	case <-workflowPolling:
	case <-ctx.Done():
		t.Fatal("workflow poll did not have an independent slot")
	}

	if cancelRun {
		stopRun()
	}
	short, stopShort := context.WithTimeout(ctx, 30*time.Millisecond)
	if err := w.Stop(short); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("Stop while activity is busy = %v", err)
	}
	stopShort()
	close(release)
	if err := w.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-done; cancelRun && !errors.Is(err, context.Canceled) || !cancelRun && err != nil {
		t.Fatalf("Run = %v", err)
	}
	if reports.Load() != 1 || deregistrations.Load() != 1 {
		t.Fatalf("reported %d activity outcomes and %d deregistrations", reports.Load(), deregistrations.Load())
	}
}

func TestManagedActivityDrainCancelsOnlyAtTheDeadline(t *testing.T) {
	for _, tc := range []struct {
		name      string
		cancelRun bool
		returns   bool
	}{
		{name: "Stop releases a stopped callback", returns: true},
		{name: "Run cancellation releases a stopped callback", cancelRun: true, returns: true},
		{name: "Run cancellation retires an uncooperative callback", cancelRun: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			argument := encodeHistoryValue(t, []any{durableworkflow.Unit{}})
			var failures, deregistrations atomic.Int32
			var delivered atomic.Bool
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/api/cluster/info":
					_, _ = io.WriteString(w, clusterInfo)
				case "/api/worker/register":
					receipt := workerReceipt()
					receipt["worker_id"] = "owner"
					_ = json.NewEncoder(w).Encode(receipt)
				case "/api/worker/activity-tasks/poll":
					// A leased task is delivered once; later polls wait like an empty
					// long poll, as the Server does. Redelivering it would run the
					// callback again in another of the worker's free slots.
					if !delivered.CompareAndSwap(false, true) {
						_, _ = io.Copy(io.Discard, r.Body)
						<-r.Context().Done()
						return
					}
					_ = json.NewEncoder(w).Encode(map[string]any{"task": map[string]any{
						"task_id": "task-1", "activity_attempt_id": "attempt-1", "lease_owner": "owner",
						"lease_expires_at": time.Now().Add(time.Minute), "activity_type": "fixture.activity",
						"payload_codec": "avro", "arguments": argument,
					}})
				case "/api/worker/activity-tasks/task-1/fail":
					failures.Add(1)
					var report struct {
						Attempt string `json:"activity_attempt_id"`
						Owner   string `json:"lease_owner"`
						Failure struct {
							Type string `json:"type"`
						} `json:"failure"`
					}
					if err := json.NewDecoder(r.Body).Decode(&report); err != nil ||
						report.Attempt != "attempt-1" || report.Owner != "owner" ||
						report.Failure.Type != "worker_lost" || deregistrations.Load() != 0 {
						t.Error("shutdown did not release the stopped callback under its original fence")
					}
					_, _ = io.WriteString(w, `{"task_id":"task-1","activity_attempt_id":"attempt-1","recorded":true,"outcome":"failed"}`)
				case "/api/worker/registrations/owner/deregister":
					deregistrations.Add(1)
					if failures.Load() != 1 {
						t.Error("deregistration preceded the stopped callback report")
					}
					_, _ = io.WriteString(w, `{"worker_id":"owner","outcome":"deregistered","registration_token":"`+fixtureFence+`","recovered_workflow_task_count":0}`)
				case "/api/worker/activity-tasks/task-1/status":
					continueActivity(w, "task-1", "attempt-1")
				default:
					t.Errorf("unexpected worker request %s", r.URL.Path)
					w.WriteHeader(http.StatusNotFound)
				}
			}))
			defer server.Close()

			call := make(chan context.Context, 1)
			release := make(chan struct{})
			exited := make(chan struct{})
			defer func() {
				select {
				case <-release:
				default:
					close(release)
				}
			}()
			var registry Registry
			ref := durableworkflow.Activity[durableworkflow.Unit, string]("fixture.activity")
			if err := RegisterActivity(&registry, ref, func(ctx context.Context, _ durableworkflow.Unit) (string, error) {
				defer close(exited)
				call <- ctx
				if tc.returns {
					<-ctx.Done()
					return "", ctx.Err()
				}
				<-release
				return "late result", nil
			}); err != nil {
				t.Fatal(err)
			}
			const grace = 80 * time.Millisecond
			logs := make(watchMessages, 8)
			w := New(&registry, Config{
				Endpoint: server.URL, WorkerID: "owner", TaskQueue: "queue", ShutdownTimeout: grace,
				Logger: slog.New(slog.NewTextHandler(logs, nil)),
			})
			testContext, stop := context.WithTimeout(t.Context(), 3*time.Second)
			defer stop()
			runContext, cancelRun := context.WithCancel(testContext)
			defer cancelRun()
			running := make(chan error, 1)
			go func() { running <- w.Run(runContext) }()
			var activityContext context.Context
			select {
			case activityContext = <-call:
			case <-testContext.Done():
				t.Fatal("activity callback did not start")
			}

			stopping := make(chan error, 1)
			shutdownStarted := time.Now()
			if tc.cancelRun {
				cancelRun()
			} else {
				go func() { stopping <- w.Stop(testContext) }()
			}
			select {
			case <-activityContext.Done():
				if time.Since(shutdownStarted) < grace || !errors.Is(context.Cause(activityContext), ErrWorkerShutdown) {
					t.Errorf("activity cancelled outside its grace policy: %v", context.Cause(activityContext))
				}
			case <-testContext.Done():
				t.Fatal("activity never received cancellation")
			}

			var runError error
			select {
			case runError = <-running:
			case <-testContext.Done():
				t.Fatal("Run did not finish within the bounded drain")
			}
			if tc.returns {
				if tc.cancelRun && !errors.Is(runError, context.Canceled) || !tc.cancelRun && runError != nil {
					t.Fatalf("Run = %v", runError)
				}
				if !tc.cancelRun {
					if err := <-stopping; err != nil {
						t.Fatal(err)
					}
				}
				if failures.Load() != 1 || deregistrations.Load() != 1 {
					t.Fatalf("reports = %d, deregistrations = %d", failures.Load(), deregistrations.Load())
				}
			} else {
				if !errors.Is(runError, errActivitySlotRetired) ||
					!errors.Is(w.Stop(testContext), errActivitySlotRetired) ||
					failures.Load() != 0 || deregistrations.Load() != 0 {
					t.Fatalf("retirement Run = %v, reports = %d, deregistrations = %d", runError, failures.Load(), deregistrations.Load())
				}
				found := false
				for range len(logs) {
					found = found || strings.Contains(<-logs, "retired_activity_slots=1")
				}
				if !found {
					t.Fatal("missing stranded activity diagnostic")
				}
				select {
				case <-exited:
					t.Fatal("the fixture callback returned before its release")
				default:
				}
				close(release)
				select {
				case <-exited:
				case <-testContext.Done():
					t.Fatal("the retired callback did not exit after release")
				}
			}
		})
	}
}

func TestManagedShutdownBoundsAnUncooperativeWorkflow(t *testing.T) {
	claim := newWorkflowClaimFixture(t)
	claim.LeaseExpires = time.Now().Add(time.Minute)
	var polls, deregistrations atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/cluster/info":
			_, _ = io.WriteString(w, clusterInfo)
		case "/api/worker/register":
			receipt := workerReceipt()
			receipt["worker_id"] = "owner"
			_ = json.NewEncoder(w).Encode(receipt)
		case "/api/worker/workflow-tasks/poll":
			polls.Add(1)
			writeWorkflowClaimFixture(w, claim)
		case "/api/worker/registrations/owner/deregister":
			deregistrations.Add(1)
			_, _ = io.WriteString(w, `{"worker_id":"owner","outcome":"deregistered","registration_token":"`+fixtureFence+`","recovered_workflow_task_count":1}`)
		default:
			t.Errorf("unexpected workflow request %s", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()

	entered, release, exited := make(chan struct{}), make(chan struct{}), make(chan struct{})
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
	}()
	var registry Registry
	ref := durableworkflow.Workflow[durableworkflow.Unit, string]("fixture.workflow")
	if err := RegisterWorkflow(&registry, ref, func(workflow.Context, durableworkflow.Unit) (string, error) {
		defer close(exited)
		close(entered)
		<-release
		return "late result", nil
	}); err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithTimeout(t.Context(), 3*time.Second)
	defer stop()
	w := New(&registry, Config{
		Endpoint: server.URL, WorkerID: "owner", TaskQueue: "queue", ShutdownTimeout: 40 * time.Millisecond,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)), MaxConcurrentWorkflowTasks: 1,
	})
	running := make(chan error, 1)
	go func() { running <- w.Run(ctx) }()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("workflow callback did not start")
	}
	if err := w.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-running; err != nil || deregistrations.Load() != 1 || polls.Load() != 1 {
		t.Fatalf("Run = %v, deregistrations = %d, polls = %d", err, deregistrations.Load(), polls.Load())
	}
	close(release)
	select {
	case <-exited:
	case <-ctx.Done():
		t.Fatal("retired workflow callback did not exit after its release")
	}
}
