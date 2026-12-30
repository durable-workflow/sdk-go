package worker_test

import (
	"context"
	"fmt"
	"os"
	"slices"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/client"
	"go.durable-workflow.com/sdk/worker"
	"go.durable-workflow.com/sdk/workflow"
)

// Exercises the Discover -> Run -> Diagnose -> Repair loop against a real
// Native Server when DW_TEST_SERVER_URL is set (sdk-go#454).
func TestPublishedServerAnswersDiscoveryHistoryAndRepair(t *testing.T) {
	endpoint := os.Getenv("DW_TEST_SERVER_URL")
	if endpoint == "" {
		t.Skip("DW_TEST_SERVER_URL is not set")
	}
	token := os.Getenv("DW_TEST_SERVER_TOKEN")
	if token == "" {
		token = "local-it-token"
	}

	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	sdk, err := client.New(client.Config{Endpoint: endpoint, Token: token})
	if err != nil {
		t.Fatal(err)
	}

	info, err := sdk.ClusterInfo(ctx)
	if err != nil {
		t.Fatalf("ClusterInfo: %v", err)
	}
	if info.Version == "" || info.Implementation != "rust" || info.ControlPlaneVersion != "2" || info.WorkerProtocolVersion == "" {
		t.Fatalf("unexpected cluster info: %+v", info)
	}
	if !info.HasCapability("workflow_tasks") || !info.HasCapability("targeted_workflow_retry_repair") {
		t.Fatalf("expected core capabilities, got %+v", info.Capabilities)
	}
	if len(info.WorkerCapabilities) == 0 || len(info.Raw) == 0 {
		t.Fatalf("expected worker capabilities and raw discovery JSON")
	}

	type liveInput struct {
		Tag string `json:"tag"`
	}

	queue := fmt.Sprintf("go.live.hist-disc.%d", time.Now().UnixNano())
	flow := dw.Workflow[liveInput, string](queue)
	step := dw.Activity[liveInput, string](queue + ".step")
	release := dw.Signal[liveInput](queue + ".release")

	var registry worker.Registry
	if err := worker.RegisterWorkflow(&registry, flow, func(ctx workflow.Context, in liveInput) (string, error) {
		first, err := workflow.CallActivity(ctx, step, liveInput{Tag: in.Tag + "-1"})
		if err != nil {
			return "", err
		}
		gate, err := workflow.AwaitSignal(ctx, release)
		if err != nil {
			return "", err
		}
		return workflow.CallActivity(ctx, step, liveInput{Tag: first + ":" + gate.Tag})
	}); err != nil {
		t.Fatal(err)
	}
	if err := worker.RegisterSignal(&registry, flow, release, func(workflow.Context, liveInput) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if err := worker.RegisterActivity(&registry, step, func(_ context.Context, in liveInput) (string, error) {
		return "ok(" + in.Tag + ")", nil
	}); err != nil {
		t.Fatal(err)
	}

	workerCtx, stopWorker := context.WithCancel(ctx)
	ready := make(chan struct{})
	workerDone := make(chan error, 1)
	running := worker.New(&registry, worker.Config{
		Endpoint:  endpoint,
		Token:     token,
		WorkerID:  queue + "-w1",
		TaskQueue: queue,
		OnRegistered: func(worker.HandlerTypes) {
			select {
			case <-ready:
			default:
				close(ready)
			}
		},
	})
	go func() {
		workerDone <- running.Run(workerCtx)
	}()
	defer func() {
		stopWorker()
		<-workerDone
	}()
	select {
	case <-ready:
	case err := <-workerDone:
		t.Fatalf("worker exited early: %v", err)
	case <-ctx.Done():
		t.Fatal("timed out waiting for worker registration")
	}

	handle, err := client.Start(ctx, sdk, flow, client.StartOptions{WorkflowID: queue + "-wf", TaskQueue: queue}, liveInput{Tag: "alpha"})
	if err != nil {
		t.Fatal(err)
	}

	var opened bool
	for range 50 {
		for event, err := range handle.HistoryEvents(ctx, client.HistoryOptions{PageSize: 2}) {
			if err != nil {
				t.Fatalf("HistoryEvents: %v", err)
			}
			if event.EventType == "SignalWaitOpened" {
				opened = true
				break
			}
		}
		if opened {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if !opened {
		t.Fatal("SignalWaitOpened never appeared in history")
	}

	receipt, err := handle.Repair(ctx)
	if err != nil {
		t.Fatalf("Repair: %v", err)
	}
	if receipt.CommandID == "" || (receipt.Outcome != client.RepairDispatched && receipt.Outcome != client.RepairNotNeeded) {
		t.Fatalf("unexpected repair receipt: %+v", receipt)
	}

	if err := client.Signal(ctx, handle, release, liveInput{Tag: "go"}); err != nil {
		t.Fatalf("Signal: %v", err)
	}
	result, err := handle.Result(ctx)
	if err != nil || result != "ok(ok(alpha-1):go)" {
		t.Fatalf("result = %q, %v", result, err)
	}

	var paged []client.HistoryEvent
	tokenCursor := ""
	pages := 0
	for {
		page, err := handle.History(ctx, client.HistoryOptions{PageSize: 2, NextPageToken: tokenCursor})
		if err != nil {
			t.Fatalf("History page %d: %v", pages+1, err)
		}
		if !page.Complete || page.WorkflowID != handle.WorkflowID || page.RunID != handle.RunID {
			t.Fatalf("unexpected page metadata: %+v", page)
		}
		paged = append(paged, page.Events...)
		pages++
		if page.NextPageToken == "" {
			break
		}
		tokenCursor = page.NextPageToken
	}
	if pages < 2 {
		t.Fatalf("expected multiple history pages with PageSize=2, got %d (%d events)", pages, len(paged))
	}

	var all []client.HistoryEvent
	for event, err := range handle.HistoryEvents(ctx, client.HistoryOptions{PageSize: 2}) {
		if err != nil {
			t.Fatalf("HistoryEvents: %v", err)
		}
		all = append(all, event)
	}
	if len(all) != len(paged) {
		t.Fatalf("HistoryEvents returned %d events vs History pages %d", len(all), len(paged))
	}
	for i, event := range all {
		if event.Sequence != int64(i+1) {
			t.Fatalf("event %d has sequence %d", i, event.Sequence)
		}
	}
	for _, want := range []string{"WorkflowStarted", "ActivityScheduled", "ActivityCompleted", "SignalWaitOpened", "RepairRequested", "WorkflowCompleted"} {
		if !slices.ContainsFunc(all, func(e client.HistoryEvent) bool { return e.EventType == want }) {
			t.Fatalf("missing expected event type %q in %d events", want, len(all))
		}
	}
}
