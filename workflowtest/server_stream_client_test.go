package workflowtest

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/client"
	"go.durable-workflow.com/sdk/worker"
	"go.durable-workflow.com/sdk/workflow"
)

// The pinned dev server serves a run's streams to the Go client: appends
// with idempotency keys, long-poll reads, close, error and list (Native
// workflow_streams, contract version 1).
func TestPublishedDevServerServesWorkflowStreamsToTheClient(t *testing.T) {
	if os.Getenv("DW_TEST_DEV_SERVER") != "1" {
		t.Skip("set DW_TEST_DEV_SERVER=1 to run the pinned native dev server")
	}
	server := StartDevServer(t)
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()

	const queue = "fixture.dev-server-stream-client"
	type token struct {
		Text  string `json:"text"`
		Index int    `json:"index"`
	}
	type request struct {
		Prompt string `json:"prompt"`
	}
	flow := dw.Workflow[request, string](queue)
	finish := dw.Signal[request](queue + ".finish")
	var registry worker.Registry
	if err := worker.RegisterWorkflow(&registry, flow, func(ctx workflow.Context, in request) (string, error) {
		done, err := workflow.AwaitSignal(ctx, finish)
		return in.Prompt + done.Prompt, err
	}); err != nil {
		t.Fatal(err)
	}
	if err := worker.RegisterSignal(&registry, flow, finish, func(workflow.Context, request) error { return nil }); err != nil {
		t.Fatal(err)
	}
	runWorker(t, server, &registry, queue)
	sdk, err := client.New(client.Config{Endpoint: server.Endpoint(), Token: server.Token()})
	if err != nil {
		t.Fatal(err)
	}
	handle, err := client.Start(ctx, sdk, flow, client.StartOptions{WorkflowID: queue + "-1", TaskQueue: queue}, request{Prompt: "a"})
	if err != nil {
		t.Fatal(err)
	}
	tokens, err := sdk.WorkflowStream(handle.WorkflowID, handle.RunID, "tokens")
	if err != nil {
		t.Fatal(err)
	}
	var refusal *client.Error
	if _, err := tokens.Read(ctx, 0, client.WorkflowStreamReadOptions{}); !errors.As(err, &refusal) || refusal.Code != "stream_not_found" {
		t.Fatalf("read before the first append = %v", err)
	}
	appended, err := tokens.Append(ctx, client.WorkflowStreamAppendOptions{MaxPendingItems: 100},
		client.WorkflowStreamAppendItem{Payload: token{Text: "hello"}, ItemType: "token", ContentType: "application/json", IdempotencyKey: "t-0"},
		client.WorkflowStreamAppendItem{Payload: token{Text: "world", Index: 1}, ItemType: "token", IdempotencyKey: "t-1"},
	)
	if err != nil || appended.Accepted != 2 || appended.Deduped != 0 || len(appended.AcceptedOffsets) != 2 ||
		appended.AcceptedOffsets[0] != 0 || appended.AcceptedOffsets[1] != 1 || appended.Stream.LastOffset != 1 {
		t.Fatalf("append = %+v, %v", appended, err)
	}
	retried, err := tokens.Append(ctx, client.WorkflowStreamAppendOptions{},
		client.WorkflowStreamAppendItem{Payload: token{Text: "world", Index: 1}, IdempotencyKey: "t-1"})
	if err != nil || retried.Deduped != 1 || len(retried.AcceptedOffsets) != 1 || retried.AcceptedOffsets[0] != 1 {
		t.Fatalf("retried append = %+v, %v", retried, err)
	}
	page, err := tokens.Read(ctx, 0, client.WorkflowStreamReadOptions{MaxItems: 1})
	if err != nil || len(page.Items) != 1 || page.NextOffset != 1 || page.Terminal {
		t.Fatalf("first page = %+v, %v", page, err)
	}
	var first token
	item := page.Items[0]
	if err := item.Decode(&first); err != nil || first.Text != "hello" || item.Offset != 0 || item.ItemType != "token" ||
		item.ContentType != "application/json" || item.IdempotencyKey != "t-0" || !item.HasPayload() || item.EmittedAt.IsZero() {
		t.Fatalf("first item = %+v, %+v, %v", item, first, err)
	}
	// A long-poll read past the end waits for the next append.
	go func() {
		time.Sleep(500 * time.Millisecond)
		_, _ = tokens.Append(context.Background(), client.WorkflowStreamAppendOptions{},
			client.WorkflowStreamAppendItem{Payload: token{Text: "!", Index: 2}, IdempotencyKey: "t-2"})
	}()
	started := time.Now()
	waited, err := tokens.Read(ctx, 2, client.WorkflowStreamReadOptions{Wait: 10 * time.Second})
	if err != nil || len(waited.Items) != 1 || waited.Items[0].Offset != 2 || time.Since(started) > 9*time.Second {
		t.Fatalf("long-poll read = %+v after %s, %v", waited, time.Since(started), err)
	}
	closed, err := tokens.Close(ctx, 2*time.Hour)
	if err != nil || closed.Status != client.WorkflowStreamClosed || closed.Retention != 2*time.Hour || closed.ClosedAt.IsZero() || !closed.Terminal() {
		t.Fatalf("close = %+v, %v", closed, err)
	}
	end, err := tokens.Read(ctx, 3, client.WorkflowStreamReadOptions{})
	if err != nil || len(end.Items) != 0 || !end.Terminal || end.NextOffset != 3 {
		t.Fatalf("read at the end = %+v, %v", end, err)
	}
	if _, err := tokens.Append(ctx, client.WorkflowStreamAppendOptions{}, client.WorkflowStreamAppendItem{Payload: "late"}); !errors.As(err, &refusal) || refusal.Code != "stream_closed" {
		t.Fatalf("append after close = %v", err)
	}
	progress, err := sdk.WorkflowStream(handle.WorkflowID, handle.RunID, "progress")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := progress.Append(ctx, client.WorkflowStreamAppendOptions{}, client.WorkflowStreamAppendItem{Payload: map[string]any{"percent": int64(50)}, ItemType: "progress"}); err != nil {
		t.Fatal(err)
	}
	failed, err := progress.Fail(ctx, "model stopped", 0)
	if err != nil || failed.Status != client.WorkflowStreamErrored || failed.ErrorReason != "model stopped" {
		t.Fatalf("fail = %+v, %v", failed, err)
	}
	if _, err := progress.Append(ctx, client.WorkflowStreamAppendOptions{}, client.WorkflowStreamAppendItem{Payload: "late"}); !errors.As(err, &refusal) || refusal.Code != "stream_errored" {
		t.Fatalf("append after error = %v", err)
	}
	progressed, err := progress.Read(ctx, 0, client.WorkflowStreamReadOptions{})
	if err != nil || len(progressed.Items) != 1 || !progressed.Terminal ||
		progressed.Items[0].Payload().(map[string]any)["percent"] != int64(50) {
		t.Fatalf("progress items = %+v, %v", progressed, err)
	}
	streams, err := sdk.ListWorkflowStreams(ctx, handle.WorkflowID, handle.RunID)
	if err != nil || len(streams) != 2 {
		t.Fatalf("streams = %+v, %v", streams, err)
	}
	described, err := tokens.Describe(ctx)
	if err != nil || described.TotalItems != 3 || described.LastOffset != 2 || described.Status != client.WorkflowStreamClosed {
		t.Fatalf("describe = %+v, %v", described, err)
	}
	if err := client.Signal(ctx, handle, finish, request{Prompt: "b"}); err != nil {
		t.Fatal(err)
	}
	if got, err := handle.Result(ctx); err != nil || got != "ab" {
		t.Fatalf("result = %q, %v", got, err)
	}
}
