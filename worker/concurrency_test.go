package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/internal/transport"
	"go.durable-workflow.com/sdk/workflow"
)

func TestActivitySlotsRunConcurrentlyBehindOnePoll(t *testing.T) {
	const slots = 3
	ctx, cancel := context.WithTimeout(t.Context(), 9*time.Second)
	defer cancel()
	argument := encodeHistoryValue(t, []any{dw.Unit{}})
	var claimed, openPolls, maxOpenPolls atomic.Int32
	var completed sync.Map
	var mu sync.Mutex
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		switch path := request.URL.Path; {
		case path == "/api/cluster/info":
			_, _ = io.WriteString(w, `{"worker_protocol":{"version":"1.20","server_capabilities":{"worker_deregistration_fencing":{"supported":true}}}}`)
		case path == "/api/worker/register":
			var declaration struct {
				Slots int `json:"max_concurrent_activity_tasks"`
			}
			if err := json.NewDecoder(request.Body).Decode(&declaration); err != nil || declaration.Slots != slots {
				t.Errorf("registration declared %d activity slots (%v), want %d", declaration.Slots, err, slots)
			}
			_, _ = io.WriteString(w, `{"registered":true,"worker_id":"owner","task_queue":"queue","namespace":"default","runtime":"go","registration_token":"`+fixtureFence+`"}`)
		case path == "/api/worker/activity-tasks/poll":
			_, _ = io.Copy(io.Discard, request.Body)
			open := openPolls.Add(1)
			defer openPolls.Add(-1)
			mu.Lock()
			if open > maxOpenPolls.Load() {
				maxOpenPolls.Store(open)
			}
			mu.Unlock()
			if n := claimed.Add(1); n <= slots {
				claim := activityClaimFixture(t, time.Now().Add(time.Minute))
				claim["task_id"], claim["activity_attempt_id"] = fmt.Sprintf("task-%d", n), fmt.Sprintf("attempt-%d", n)
				claim["activity_type"] = "fixture.activity"
				claim["arguments"] = avroEnvelope{Codec: "avro", Blob: argument}
				_ = json.NewEncoder(w).Encode(map[string]any{"task": claim})
				return
			}
			<-request.Context().Done()
		case strings.HasPrefix(path, "/api/worker/activity-tasks/") && strings.HasSuffix(path, "/complete"):
			id := strings.TrimSuffix(strings.TrimPrefix(path, "/api/worker/activity-tasks/"), "/complete")
			completed.Store(id, true)
			_, _ = fmt.Fprintf(w, `{"task_id":%q,"activity_attempt_id":%q,"recorded":true,"outcome":"completed"}`,
				id, strings.Replace(id, "task", "attempt", 1))
		case path == "/api/worker/registrations/owner/deregister":
			_, _ = io.WriteString(w, `{"worker_id":"owner","outcome":"deregistered","registration_token":"`+fixtureFence+`","recovered_workflow_task_count":0}`)
		default:
			t.Errorf("unexpected worker request %s", path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()

	// Each callback waits until every slot holds a task, which only
	// completes when the worker runs them at the same time.
	var running sync.WaitGroup
	running.Add(slots)
	allRunning := make(chan struct{})
	go func() {
		running.Wait()
		close(allRunning)
	}()
	var registry Registry
	if err := RegisterActivity(&registry, dw.Activity[dw.Unit, string]("fixture.activity"), func(ctx context.Context, _ dw.Unit) (string, error) {
		running.Done()
		select {
		case <-allRunning:
			return "done", nil
		case <-ctx.Done():
			return "", ctx.Err()
		}
	}); err != nil {
		t.Fatal(err)
	}
	managed := New(&registry, Config{
		Endpoint: server.URL, TaskQueue: "queue", WorkerID: "owner", MaxConcurrentActivityTasks: slots,
	})
	done := make(chan error, 1)
	go func() { done <- managed.Run(ctx) }()
	select {
	case <-allRunning:
	case <-ctx.Done():
		t.Fatal("activity slots did not run their tasks concurrently")
	}
	deadline := time.Now().Add(5 * time.Second)
	for count := 0; count < slots && time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		count = 0
		completed.Range(func(any, any) bool { count++; return true })
	}
	if err := managed.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	for n := 1; n <= slots; n++ {
		if _, ok := completed.Load(fmt.Sprintf("task-%d", n)); !ok {
			t.Errorf("task-%d was not reported", n)
		}
	}
	if maxOpenPolls.Load() != 1 {
		t.Fatalf("activity family kept %d polls open at once, want 1", maxOpenPolls.Load())
	}
}

func TestRegistrationRefusesNegativeConcurrency(t *testing.T) {
	for _, config := range []Config{{MaxConcurrentWorkflowTasks: -1}, {MaxConcurrentActivityTasks: -1}} {
		config.WorkerID, config.TaskQueue = "fixture-worker", "queue"
		if _, err := Register(t.Context(), &Registry{}, config); err == nil || !strings.Contains(err.Error(), "concurrency cannot be negative") {
			t.Errorf("register with %+v = %v", config, err)
		}
	}
}

func TestRetiredWorkflowSlotsLeaveTheOthersRunning(t *testing.T) {
	r := &Registration{
		workflowSlot: make(chan struct{}, 2), workflowPoll: make(chan struct{}, 1),
		workflows: map[string]registeredHandler[workflow.Context]{"fixture.workflow": {}},
	}
	r.workflowBusy.Store(1)
	r.workflowRetired.Store(1)
	if got := r.availableTaskSlots().WorkflowAvailable; got != 1 {
		t.Fatalf("one retired slot of two reported %d available", got)
	}
	r.workflowRetired.Store(2)
	r.workflowBusy.Store(2)
	r.http = &transport.HTTP{}
	if worked, err := r.runOneWorkflow(t.Context(), t.Context(), nil); worked || !errors.Is(err, errWorkflowSlotRetired) {
		t.Fatalf("all slots retired: worked = %t, err = %v", worked, err)
	}
	if got := r.availableTaskSlots().WorkflowAvailable; got != 0 {
		t.Fatalf("two retired slots reported %d available", got)
	}
}
