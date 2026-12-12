package worker

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/workflow"
)

func TestManagedWorkerReportsIdleAndOccupiedSlots(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 9*time.Second)
	defer cancel()
	activityPoll := make(chan struct{})
	workflowPoll := make(chan struct{}, 1)
	allowClaim := make(chan struct{})
	releaseCallback := make(chan struct{})
	activityStarted := make(chan struct{})
	received := make(chan workerTaskSlots, 4)
	argument := encodeHistoryValue(t, []any{dw.Unit{}})
	var activityPolls atomic.Int32
	var reports atomic.Int32
	var deregistered atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		switch request.URL.Path {
		case "/api/cluster/info":
			_, _ = io.WriteString(w, `{"worker_protocol":{"version":"1.20","server_capabilities":{"worker_deregistration_fencing":{"supported":true}}}}`)
		case "/api/worker/register":
			_, _ = io.WriteString(w, `{"registered":true,"worker_id":"owner","task_queue":"queue","namespace":"default","runtime":"go","heartbeat_interval_seconds":1,"registration_token":"`+fixtureFence+`"}`)
		case "/api/worker/workflow-tasks/poll":
			_, _ = io.Copy(io.Discard, request.Body)
			select {
			case workflowPoll <- struct{}{}:
			default:
			}
			<-request.Context().Done()
		case "/api/worker/activity-tasks/poll":
			_, _ = io.Copy(io.Discard, request.Body)
			if activityPolls.Add(1) != 1 {
				<-request.Context().Done()
				return
			}
			close(activityPoll)
			select {
			case <-allowClaim:
			case <-request.Context().Done():
				return
			}
			claim := activityClaimFixture(t, time.Now().Add(time.Minute))
			claim["activity_type"] = "fixture.activity"
			claim["arguments"] = avroEnvelope{Codec: "avro", Blob: argument}
			_ = json.NewEncoder(w).Encode(map[string]any{"task": claim})
		case workerHeartbeatPath:
			var report struct {
				WorkerID string          `json:"worker_id"`
				Slots    workerTaskSlots `json:"task_slots"`
			}
			if err := json.NewDecoder(request.Body).Decode(&report); err != nil || report.WorkerID != "owner" ||
				request.Header.Get(protocolHeader) != protocolVersion || deregistered.Load() {
				t.Errorf("invalid worker heartbeat %+v (%v)", report, err)
			}
			_, _ = io.WriteString(w, `{"worker_id":"owner","acknowledged":true}`)
			select {
			case received <- report.Slots:
			case <-request.Context().Done():
			}
		case "/api/worker/activity-tasks/task-1/complete":
			reports.Add(1)
			_, _ = io.WriteString(w, `{"task_id":"task-1","activity_attempt_id":"attempt-1","recorded":true,"outcome":"completed"}`)
		case "/api/worker/registrations/owner/deregister":
			deregistered.Store(true)
			_, _ = io.WriteString(w, `{"worker_id":"owner","outcome":"deregistered","registration_token":"`+fixtureFence+`","recovered_workflow_task_count":0}`)
		default:
			t.Errorf("unexpected worker request %s", request.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer func() {
		cancel()
		server.Close()
	}()

	var registry Registry
	if err := RegisterActivity(&registry, dw.Activity[dw.Unit, string]("fixture.activity"), func(ctx context.Context, _ dw.Unit) (string, error) {
		close(activityStarted)
		select {
		case <-releaseCallback:
			return "finished", nil
		case <-ctx.Done():
			return "", ctx.Err()
		}
	}); err != nil {
		t.Fatal(err)
	}
	if err := RegisterWorkflow(&registry, dw.Workflow[dw.Unit, string]("fixture.workflow"), func(workflow.Context, dw.Unit) (string, error) {
		return "", errors.New("no workflow should be delivered")
	}); err != nil {
		t.Fatal(err)
	}
	managed := New(&registry, Config{
		Endpoint: server.URL, TaskQueue: "queue", WorkerID: "owner", ShutdownTimeout: time.Second,
		MaxConcurrentWorkflowTasks: 1, MaxConcurrentActivityTasks: 2,
	})
	done := make(chan error, 1)
	go func() { done <- managed.Run(ctx) }()

	await := func(ch <-chan struct{}, description string) {
		t.Helper()
		select {
		case <-ch:
		case <-ctx.Done():
			t.Fatal(description)
		}
	}
	expect := func(want workerTaskSlots) {
		t.Helper()
		select {
		case got := <-received:
			if got != want {
				t.Fatalf("reported slots = %+v, want %+v", got, want)
			}
		case <-ctx.Done():
			t.Fatal("no worker slot report")
		}
	}

	await(activityPoll, "activity long poll did not start")
	await(workflowPoll, "workflow long poll did not start")
	expect(workerTaskSlots{WorkflowAvailable: 1, ActivityAvailable: 2})
	close(allowClaim)
	await(activityStarted, "activity did not start")
	expect(workerTaskSlots{WorkflowAvailable: 1, ActivityAvailable: 1})
	if activityPolls.Load() < 2 {
		t.Fatal("the free activity slot did not poll while the claimed task ran")
	}
	close(releaseCallback)
	expect(workerTaskSlots{WorkflowAvailable: 1, ActivityAvailable: 2})

	if err := managed.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil || reports.Load() != 1 || !deregistered.Load() {
		t.Fatalf("worker exit = %v, activity reports = %d, deregistered = %t", err, reports.Load(), deregistered.Load())
	}
}

func TestQuerySlotReportingRequiresDiscoveryAndRegistration(t *testing.T) {
	for _, test := range []struct {
		name      string
		discovery bool
		receipt   bool
	}{
		{name: "older server", receipt: true},
		{name: "unconfirmed offer", discovery: true},
		{name: "confirmed", discovery: true, receipt: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			reports := make(chan workerTaskSlots, 1)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
				switch request.URL.Path {
				case "/api/cluster/info":
					_ = json.NewEncoder(w).Encode(map[string]any{"worker_protocol": map[string]any{
						"version": protocolVersion, "server_capabilities": map[string]any{
							"query_tasks": true, "query_task_slot_reporting": test.discovery,
							"worker_deregistration_fencing": map[string]bool{"supported": true},
						},
					}})
				case "/api/worker/register":
					var payload struct {
						QuerySlots *int `json:"max_concurrent_query_tasks"`
					}
					if err := json.NewDecoder(request.Body).Decode(&payload); err != nil {
						t.Error(err)
					} else if (payload.QuerySlots != nil) != test.discovery ||
						(payload.QuerySlots != nil && *payload.QuerySlots != 1) {
						t.Errorf("query slot offer = %v with discovery %t", payload.QuerySlots, test.discovery)
					}
					receipt := workerReceipt()
					receipt["server_capabilities"] = map[string]bool{"query_task_slot_reporting": test.receipt}
					_ = json.NewEncoder(w).Encode(receipt)
				case workerHeartbeatPath:
					var report struct {
						Slots workerTaskSlots `json:"task_slots"`
					}
					if err := json.NewDecoder(request.Body).Decode(&report); err != nil {
						t.Error(err)
					}
					reports <- report.Slots
					_, _ = io.WriteString(w, `{"worker_id":"fixture-worker","acknowledged":true}`)
				default:
					t.Errorf("unexpected worker request %s", request.URL.Path)
					w.WriteHeader(http.StatusNotFound)
				}
			}))
			defer server.Close()
			var registry Registry
			ref := dw.Workflow[dw.Unit, dw.Unit]("fixture.workflow")
			if err := RegisterWorkflow(&registry, ref, func(workflow.Context, dw.Unit) (dw.Unit, error) {
				return dw.Unit{}, nil
			}); err != nil {
				t.Fatal(err)
			}
			if err := RegisterQuery(&registry, ref, dw.Query[dw.Unit, string]("state"), func(workflow.ReadOnlyContext, dw.Unit) (string, error) {
				return "idle", nil
			}); err != nil {
				t.Fatal(err)
			}
			registration, err := Register(t.Context(), &registry, Config{
				Endpoint: server.URL, TaskQueue: "queue", WorkerID: "fixture-worker",
			})
			if err != nil {
				t.Fatal(err)
			}
			expect := func(want int) {
				t.Helper()
				if err := registration.reportWorkerSlots(t.Context()); err != nil {
					t.Fatal(err)
				}
				got := (<-reports).QueryAvailable
				if test.discovery && test.receipt {
					if got == nil || *got != want {
						t.Fatalf("query availability = %v, want %d", got, want)
					}
				} else if got != nil {
					t.Fatal("heartbeat reported an unconfirmed query slot")
				}
			}
			registration.querySlot <- struct{}{}
			expect(1)
			registration.queryBusy.Store(true)
			expect(0)
			<-registration.querySlot
			registration.queryBusy.Store(false)
			expect(1)
		})
	}
}
