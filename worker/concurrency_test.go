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

// concurrentActivityServer hands out one activity claim per slot, holds
// later polls open, and records completions and the most polls open at once.
type concurrentActivityServer struct {
	t                                *testing.T
	slots                            int32
	argument                         string
	claimed, openPolls, maxOpenPolls atomic.Int32
	completed                        sync.Map
	mu                               sync.Mutex
}

func (s *concurrentActivityServer) ServeHTTP(w http.ResponseWriter, request *http.Request) {
	switch path := request.URL.Path; {
	case path == "/api/cluster/info":
		_, _ = io.WriteString(w, clusterInfo)
	case path == "/api/worker/register":
		var declaration struct {
			Slots int32 `json:"max_concurrent_activity_tasks"`
		}
		if err := json.NewDecoder(request.Body).Decode(&declaration); err != nil || declaration.Slots != s.slots {
			s.t.Errorf("registration declared %d activity slots (%v), want %d", declaration.Slots, err, s.slots)
		}
		_, _ = io.WriteString(w, `{"registered":true,"worker_id":"owner","task_queue":"queue","namespace":"default","runtime":"go","registration_token":"`+fixtureFence+`"}`)
	case path == "/api/worker/activity-tasks/poll":
		s.poll(w, request)
	case strings.HasPrefix(path, "/api/worker/activity-tasks/") && strings.HasSuffix(path, "/complete"):
		id := strings.TrimSuffix(strings.TrimPrefix(path, "/api/worker/activity-tasks/"), "/complete")
		s.completed.Store(id, true)
		_, _ = fmt.Fprintf(w, `{"task_id":%q,"activity_attempt_id":%q,"recorded":true,"outcome":"completed"}`,
			id, strings.Replace(id, "task", "attempt", 1))
	case strings.HasPrefix(path, "/api/worker/activity-tasks/") && strings.HasSuffix(path, "/status"):
		id := strings.TrimSuffix(strings.TrimPrefix(path, "/api/worker/activity-tasks/"), "/status")
		continueActivity(w, id, strings.Replace(id, "task", "attempt", 1))
	case path == "/api/worker/registrations/owner/deregister":
		_, _ = io.WriteString(w, `{"worker_id":"owner","outcome":"deregistered","registration_token":"`+fixtureFence+`","recovered_workflow_task_count":0}`)
	default:
		s.t.Errorf("unexpected worker request %s", path)
		w.WriteHeader(http.StatusNotFound)
	}
}

func (s *concurrentActivityServer) poll(w http.ResponseWriter, request *http.Request) {
	_, _ = io.Copy(io.Discard, request.Body)
	open := s.openPolls.Add(1)
	defer s.openPolls.Add(-1)
	s.mu.Lock()
	if open > s.maxOpenPolls.Load() {
		s.maxOpenPolls.Store(open)
	}
	s.mu.Unlock()
	n := s.claimed.Add(1)
	if n > s.slots {
		<-request.Context().Done()
		return
	}
	claim := activityClaimFixture(s.t, time.Now().Add(time.Minute))
	claim["task_id"], claim["activity_attempt_id"] = fmt.Sprintf("task-%d", n), fmt.Sprintf("attempt-%d", n)
	claim["activity_type"] = "fixture.activity"
	claim["arguments"] = avroEnvelope{Codec: "avro", Blob: s.argument}
	_ = json.NewEncoder(w).Encode(map[string]any{"task": claim})
}

func (s *concurrentActivityServer) reported() int {
	count := 0
	s.completed.Range(func(any, any) bool { count++; return true })
	return count
}

func TestActivitySlotsRunConcurrentlyBehindOnePoll(t *testing.T) {
	const slots = 3
	ctx, cancel := context.WithTimeout(t.Context(), 9*time.Second)
	defer cancel()
	fixture := &concurrentActivityServer{t: t, slots: slots, argument: encodeHistoryValue(t, []any{dw.Unit{}})}
	server := httptest.NewServer(fixture)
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
	for deadline := time.Now().Add(5 * time.Second); fixture.reported() < slots && time.Now().Before(deadline); {
		time.Sleep(10 * time.Millisecond)
	}
	if err := managed.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil || fixture.reported() != slots {
		t.Fatalf("worker exit = %v with %d of %d tasks reported", err, fixture.reported(), slots)
	}
	if fixture.maxOpenPolls.Load() != 1 {
		t.Fatalf("activity family kept %d polls open at once, want 1", fixture.maxOpenPolls.Load())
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
