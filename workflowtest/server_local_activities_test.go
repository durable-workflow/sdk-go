package workflowtest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/client"
	"go.durable-workflow.com/sdk/worker"
	"go.durable-workflow.com/sdk/workflow"
)

// The pinned dev server records local activities a Go worker ran inline
// (Native local_activities, record_local_activity), and the worker replays
// them from history on its next task.
func TestPublishedDevServerRecordsLocalActivities(t *testing.T) {
	if os.Getenv("DW_TEST_DEV_SERVER") != "1" {
		t.Skip("set DW_TEST_DEV_SERVER=1 to run the pinned native dev server")
	}
	server := StartDevServer(t)
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()

	const queue = "fixture.dev-server-local"
	type order struct {
		ID string `json:"id"`
	}
	flow := dw.Workflow[order, string](queue)
	reserve := dw.Activity[order, string](queue + ".reserve")
	charge := dw.Activity[order, string](queue + ".charge")
	var reserveCalls, chargeCalls atomic.Int32
	var registry worker.Registry
	if err := worker.RegisterActivity(&registry, reserve, func(ctx context.Context, in order) (string, error) {
		if err := worker.RecordActivityHeartbeat(ctx, worker.ActivityProgress{Message: "reserving"}); err != nil {
			return "", err
		}
		if reserveCalls.Add(1) == 1 {
			return "", &dw.ApplicationError{Type: "inventory.busy", Message: "inventory is busy"}
		}
		return "reserved " + in.ID, nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := worker.RegisterActivity(&registry, charge, func(context.Context, order) (string, error) {
		chargeCalls.Add(1)
		return "", &dw.ApplicationError{Type: "card.declined", Message: "card declined", NonRetryable: true, Details: "insufficient funds"}
	}); err != nil {
		t.Fatal(err)
	}
	if err := worker.RegisterWorkflow(&registry, flow, func(ctx workflow.Context, in order) (string, error) {
		reserved, err := workflow.CallLocalActivityWithOptions(ctx, reserve, in, workflow.LocalActivityOptions{
			StartToCloseTimeout: 30 * time.Second,
			RetryPolicy:         &workflow.ActivityRetryPolicy{MaxAttempts: 3, Backoff: []time.Duration{0}},
		})
		if err != nil {
			return "", err
		}
		_, err = workflow.CallLocalActivity(ctx, charge, in)
		var application *dw.ApplicationError
		if !errors.As(err, &application) || application.Type != "card.declined" || application.Details != "insufficient funds" {
			return "", fmt.Errorf("charge returned %v", err)
		}
		// A timer ends the task, so the next task replays both local
		// activities from history.
		if err := workflow.Sleep(ctx, time.Second); err != nil {
			return "", err
		}
		return reserved + ", " + application.Type, nil
	}); err != nil {
		t.Fatal(err)
	}
	running := worker.New(&registry, worker.Config{
		Endpoint: server.Endpoint(), Token: server.Token(), TaskQueue: queue, WorkerID: queue, LocalActivities: true,
	})
	stopped := make(chan error, 1)
	workerCtx, stopWorker := context.WithCancel(context.Background())
	go func() { stopped <- running.Run(workerCtx) }()
	t.Cleanup(func() {
		stopWorker()
		if err := <-stopped; err != nil && !errors.Is(err, context.Canceled) {
			t.Errorf("worker: %v", err)
		}
	})
	sdk, err := client.New(client.Config{Endpoint: server.Endpoint(), Token: server.Token()})
	if err != nil {
		t.Fatal(err)
	}
	handle, err := client.Start(ctx, sdk, flow, client.StartOptions{WorkflowID: queue + "-1", TaskQueue: queue}, order{ID: "A-1"})
	if err != nil {
		t.Fatal(err)
	}
	got, err := handle.Result(ctx)
	if err != nil || got != "reserved A-1, card.declined" {
		t.Fatalf("result = %q, %v", got, err)
	}
	if reserveCalls.Load() != 2 || chargeCalls.Load() != 1 {
		t.Errorf("ran reserve %d and charge %d times; replay must not run them again", reserveCalls.Load(), chargeCalls.Load())
	}
	bundle, err := server.ExportHistory(ctx, handle.WorkflowID, handle.RunID)
	if err != nil {
		t.Fatal(err)
	}
	var exported struct {
		Events []struct {
			Type    string          `json:"type"`
			Payload json.RawMessage `json:"payload"`
		} `json:"history_events"`
	}
	if err := json.Unmarshal(bundle, &exported); err != nil {
		t.Fatalf("history bundle: %v", err)
	}
	counts := map[string]int{}
	for _, event := range exported.Events {
		if strings.HasPrefix(event.Type, "Activity") {
			if !strings.Contains(string(event.Payload), `"local_activity":true`) {
				t.Errorf("%s is not marked local: %s", event.Type, event.Payload)
			}
			counts[event.Type]++
		}
	}
	for kind, want := range map[string]int{
		"ActivityScheduled": 2, "ActivityStarted": 3, "ActivityRetryScheduled": 1, "ActivityHeartbeatRecorded": 2,
		"ActivityCompleted": 1, "ActivityFailed": 1,
	} {
		if counts[kind] != want {
			t.Errorf("history has %d %s, want %d (all: %v)", counts[kind], kind, want, counts)
		}
	}
}
