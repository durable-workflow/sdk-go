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

	"github.com/durable-workflow/sdk-go"
	"github.com/durable-workflow/sdk-go/avro"
	"github.com/durable-workflow/sdk-go/workflow"
)

func TestStopCompletesAnInFlightActivityBeforeDeregistering(t *testing.T) {
	argument := encodeHistoryValue(t, []any{durableworkflow.Unit{}})
	var reports, deregistrations atomic.Int32
	workflowPolling := make(chan struct{}, 1)
	activityCalled := make(chan struct{})
	shutdownCause := make(chan error, 1)
	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/cluster/info":
			_, _ = io.WriteString(w, `{"worker_protocol":{"version":"1.20","server_capabilities":{"worker_deregistration_fencing":{"supported":true}}}}`)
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
		<-ctx.Done()
		shutdownCause <- context.Cause(ctx)
		<-release
		return "terminal success", nil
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
	w := New(&registry, RegistrationConfig{Endpoint: server.URL, WorkerID: "owner", TaskQueue: "queue"})
	done := make(chan error, 1)
	go func() { done <- w.Run(ctx) }()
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

	short, stopShort := context.WithTimeout(ctx, 30*time.Millisecond)
	if err := w.Stop(short); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("Stop while activity is busy = %v", err)
	}
	stopShort()
	select {
	case cause := <-shutdownCause:
		if !errors.Is(cause, ErrWorkerShutdown) {
			t.Errorf("activity cancellation cause = %v", cause)
		}
	case <-ctx.Done():
		t.Fatal("worker did not signal its in-flight activity")
	}
	close(release)
	if err := w.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if reports.Load() != 1 || deregistrations.Load() != 1 {
		t.Fatalf("reported %d activity outcomes and %d deregistrations", reports.Load(), deregistrations.Load())
	}
}
