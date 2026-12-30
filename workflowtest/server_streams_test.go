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

// The pinned dev server records a Go workflow's stream emits once, across
// replays, and serves them to a client reader alongside client appends
// (Native workflow_streams, contract version 1).
func TestPublishedDevServerRunsWorkflowStreams(t *testing.T) {
	if os.Getenv("DW_TEST_DEV_SERVER") != "1" {
		t.Skip("set DW_TEST_DEV_SERVER=1 to run the pinned native dev server")
	}
	server := StartDevServer(t)
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()

	const queue = "fixture.dev-server-streams"
	type token struct {
		Text  string `json:"text"`
		Index int    `json:"index"`
	}
	type request struct {
		Prompt string `json:"prompt"`
	}
	flow := dw.Workflow[request, int](queue)
	proceed := dw.Signal[request](queue + ".proceed")
	var registry worker.Registry
	if err := worker.RegisterWorkflow(&registry, flow, func(ctx workflow.Context, in request) (int, error) {
		if err := workflow.AppendStream(ctx, "tokens",
			workflow.StreamItem{Payload: token{Text: in.Prompt, Index: 0}, ItemType: "token"},
			workflow.StreamItem{Payload: token{Text: "world", Index: 1}, ItemType: "token"},
		); err != nil {
			return 0, err
		}
		if err := workflow.AppendStream(ctx, "progress", workflow.StreamItem{Payload: "halfway"}); err != nil {
			return 0, err
		}
		// The signal wait ends the task; the next task replays both appends.
		if _, err := workflow.AwaitSignal(ctx, proceed); err != nil {
			return 0, err
		}
		if err := workflow.AppendStream(ctx, "tokens", workflow.StreamItem{Payload: token{Text: "!", Index: 2}, ItemType: "token"}); err != nil {
			return 0, err
		}
		if err := workflow.CloseStream(ctx, "tokens", 2*time.Hour); err != nil {
			return 0, err
		}
		if err := workflow.FailStream(ctx, "progress", "model stopped", 0); err != nil {
			return 0, err
		}
		return 3, nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := worker.RegisterSignal(&registry, flow, proceed, func(workflow.Context, request) error { return nil }); err != nil {
		t.Fatal(err)
	}
	runWorker(t, server, &registry, queue)
	sdk, err := client.New(client.Config{Endpoint: server.Endpoint(), Token: server.Token()})
	if err != nil {
		t.Fatal(err)
	}
	handle, err := client.Start(ctx, sdk, flow, client.StartOptions{WorkflowID: queue + "-1", TaskQueue: queue}, request{Prompt: "hello"})
	if err != nil {
		t.Fatal(err)
	}
	tokens, err := sdk.WorkflowStream(handle.WorkflowID, handle.RunID, "tokens")
	if err != nil {
		t.Fatal(err)
	}
	// The stream reads as not found until the run's first task opens it.
	var page client.WorkflowStreamPage
	for {
		page, err = tokens.Read(ctx, 0, client.WorkflowStreamReadOptions{MaxItems: 10, Wait: 5 * time.Second})
		var missing *client.Error
		if !errors.As(err, &missing) || missing.Code != "stream_not_found" {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(100 * time.Millisecond):
		}
	}
	if err != nil {
		t.Fatal(err)
	}
	if len(page.Items) != 2 || page.NextOffset != 2 || page.Terminal || page.Stream.Status != client.WorkflowStreamOpen {
		t.Fatalf("first page = %+v", page)
	}
	var first token
	if err := page.Items[0].Decode(&first); err != nil || first != (token{Text: "hello"}) || page.Items[0].ItemType != "token" ||
		page.Items[0].Origin != "workflow_command" || page.Items[0].IdempotencyKey == "" {
		t.Fatalf("first item = %+v, %+v, %v", page.Items[0], first, err)
	}
	// An external producer appends between the run's emits; a retry with the
	// same key keeps its first offset.
	appended, err := tokens.Append(ctx, client.WorkflowStreamAppendOptions{MaxPendingItems: 100},
		client.WorkflowStreamAppendItem{Payload: token{Text: "external", Index: 9}, IdempotencyKey: "external-1"})
	if err != nil || appended.Accepted != 1 || len(appended.AcceptedOffsets) != 1 || appended.AcceptedOffsets[0] != 2 {
		t.Fatalf("append = %+v, %v", appended, err)
	}
	again, err := tokens.Append(ctx, client.WorkflowStreamAppendOptions{},
		client.WorkflowStreamAppendItem{Payload: token{Text: "external", Index: 9}, IdempotencyKey: "external-1"})
	if err != nil || again.Deduped != 1 || len(again.AcceptedOffsets) != 1 || again.AcceptedOffsets[0] != 2 {
		t.Fatalf("retried append = %+v, %v", again, err)
	}
	if err := client.Signal(ctx, handle, proceed, request{Prompt: "go"}); err != nil {
		t.Fatal(err)
	}
	if got, err := handle.Result(ctx); err != nil || got != 3 {
		t.Fatalf("result = %d, %v", got, err)
	}
	rest, err := tokens.Read(ctx, page.NextOffset, client.WorkflowStreamReadOptions{})
	if err != nil {
		t.Fatal(err)
	}
	var last token
	if len(rest.Items) != 2 || !rest.Terminal || rest.NextOffset != 4 || rest.Stream.Status != client.WorkflowStreamClosed ||
		rest.Stream.Retention != 2*time.Hour || rest.Items[0].IdempotencyKey != "external-1" || rest.Items[1].Decode(&last) != nil || last.Text != "!" {
		t.Fatalf("rest = %+v", rest)
	}
	streams, err := sdk.ListWorkflowStreams(ctx, handle.WorkflowID, handle.RunID)
	if err != nil || len(streams) != 2 {
		t.Fatalf("streams = %+v, %v", streams, err)
	}
	progress, err := sdk.WorkflowStream(handle.WorkflowID, handle.RunID, "progress")
	if err != nil {
		t.Fatal(err)
	}
	described, err := progress.Describe(ctx)
	if err != nil || described.Status != client.WorkflowStreamErrored || described.ErrorReason != "model stopped" ||
		described.TotalItems != 1 || described.LastOffset != 0 {
		t.Fatalf("progress = %+v, %v", described, err)
	}
	_, err = progress.Append(ctx, client.WorkflowStreamAppendOptions{}, client.WorkflowStreamAppendItem{Payload: "late"})
	var refusal *client.Error
	if !errors.As(err, &refusal) || refusal.Code != "stream_errored" {
		t.Fatalf("append to an errored stream = %v", err)
	}
}
