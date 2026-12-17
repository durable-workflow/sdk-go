package client_test

import (
	"strings"
	"testing"
	"time"

	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/client"
)

const streamJSON = `{"stream_name":"tokens","status":"open","last_offset":1,"total_items":2,"pending_items":2,` +
	`"opened_at":"2026-12-17T12:00:00.000000Z","last_appended_at":"2026-12-17T12:00:01.000000Z","closed_at":null,` +
	`"error_reason":null,"retention_seconds":null}`

func TestWorkflowStreamClientUsesTheContractRoutes(t *testing.T) {
	blob, err := avro.EncodeBlob(avro.String("hello"))
	if err != nil {
		t.Fatal(err)
	}
	base := "/api/workflows/order%2F1/runs/run-1/streams"
	sdk, requests := scheduleServer(t, map[string]string{
		"GET " + base:             `{"streams":[` + streamJSON + `]}`,
		"GET " + base + "/tokens": `{"stream":` + streamJSON + `}`,
		"GET " + base + "/tokens/items": `{"stream":` + streamJSON + `,"items":[` +
			`{"offset":0,"payload":{"codec":"avro","blob":"` + blob + `"},"payload_codec":"avro","idempotency_key":"k-0",` +
			`"item_type":"token","content_type":"text/plain","origin":"external","origin_reference":null,"emitted_at":"2026-12-17T12:00:00.000000Z"},` +
			`{"offset":1,"payload":null,"payload_reference":"s3://bucket/1","payload_codec":null,"idempotency_key":null,` +
			`"item_type":null,"content_type":null,"origin":"external","origin_reference":null,"emitted_at":"2026-12-17T12:00:01.000000Z"}],` +
			`"next_offset":2,"terminal":false}`,
		"POST " + base + "/tokens/items": `{"stream":` + streamJSON + `,"accepted_offsets":[0,1],"accepted":1,"deduped":1}`,
		"POST " + base + "/tokens/close": `{"stream":` + strings.Replace(strings.Replace(streamJSON, `"open"`, `"errored"`, 1),
			`"error_reason":null,"retention_seconds":null`, `"error_reason":"stopped","retention_seconds":7200`, 1) + `}`,
	})
	ctx := t.Context()
	streams, err := sdk.ListWorkflowStreams(ctx, "order/1", "run-1")
	if err != nil || len(streams) != 1 || streams[0].Name != "tokens" || streams[0].LastOffset != 1 ||
		!streams[0].ClosedAt.IsZero() || streams[0].Retention != 0 || streams[0].Terminal() {
		t.Fatalf("list = %+v, %v", streams, err)
	}
	tokens, err := sdk.WorkflowStream("order/1", "run-1", "tokens")
	if err != nil {
		t.Fatal(err)
	}
	described, err := tokens.Describe(ctx)
	if err != nil || described.OpenedAt != time.Date(2026, 12, 17, 12, 0, 0, 0, time.UTC) || described.PendingItems != 2 {
		t.Fatalf("describe = %+v, %v", described, err)
	}
	page, err := tokens.Read(ctx, 0, client.WorkflowStreamReadOptions{MaxItems: 900, Wait: 90 * time.Second})
	if err != nil || len(page.Items) != 2 || page.NextOffset != 2 || page.Terminal {
		t.Fatalf("read = %+v, %v", page, err)
	}
	var text string
	first, second := page.Items[0], page.Items[1]
	if first.Decode(&text) != nil || text != "hello" || first.Payload() != "hello" || first.IdempotencyKey != "k-0" ||
		first.ItemType != "token" || first.ContentType != "text/plain" || first.Origin != "external" || first.EmittedAt.IsZero() {
		t.Errorf("first item = %+v", first)
	}
	if second.HasPayload() || second.Payload() != nil || second.Decode(&text) == nil || second.PayloadReference != "s3://bucket/1" {
		t.Errorf("second item = %+v", second)
	}
	appended, err := tokens.Append(ctx, client.WorkflowStreamAppendOptions{MaxPendingItems: 20},
		client.WorkflowStreamAppendItem{Payload: "hello", ItemType: "token", IdempotencyKey: "k-0"},
		client.WorkflowStreamAppendItem{PayloadReference: "s3://bucket/1"},
	)
	if err != nil || appended.Accepted != 1 || appended.Deduped != 1 || len(appended.AcceptedOffsets) != 2 {
		t.Fatalf("append = %+v, %v", appended, err)
	}
	failed, err := tokens.Fail(ctx, "stopped", 2*time.Hour)
	if err != nil || failed.Status != client.WorkflowStreamErrored || failed.ErrorReason != "stopped" || failed.Retention != 2*time.Hour {
		t.Fatalf("fail = %+v, %v", failed, err)
	}
	seen := requests()
	if len(seen) != 5 {
		t.Fatalf("requests = %+v", seen)
	}
	if seen[2].query != "from=0&max_items=500&wait_seconds=60" {
		t.Errorf("read query = %q", seen[2].query)
	}
	if got := mustJSON(t, seen[3].body); got != `{"items":[{"idempotency_key":"k-0","item_type":"token","payload":{"blob":"`+blob+
		`","codec":"avro"},"payload_codec":"avro"},{"payload_reference":"s3://bucket/1"}],"max_pending_items":20}` {
		t.Errorf("append body = %s", got)
	}
	if got := mustJSON(t, seen[4].body); got != `{"error_reason":"stopped","retention_seconds":7200}` {
		t.Errorf("close body = %s", got)
	}
}

func TestWorkflowStreamClientRefusesInputTheServerWould(t *testing.T) {
	sdk, requests := scheduleServer(t, nil)
	for _, name := range []string{"", "-tokens", "a b", strings.Repeat("x", 192)} {
		if _, err := sdk.WorkflowStream("order", "run", name); err == nil {
			t.Errorf("accepted stream name %q", name)
		}
	}
	if _, err := sdk.WorkflowStream("", "run", "tokens"); err == nil {
		t.Error("accepted a stream without a workflow ID")
	}
	tokens, err := sdk.WorkflowStream("order", "run", "a.b:c-d_1")
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	for name, call := range map[string]func() error{
		"negative offset": func() error { _, err := tokens.Read(ctx, -1, client.WorkflowStreamReadOptions{}); return err },
		"fractional wait": func() error {
			_, err := tokens.Read(ctx, 0, client.WorkflowStreamReadOptions{Wait: 1500 * time.Millisecond})
			return err
		},
		"no items": func() error { _, err := tokens.Append(ctx, client.WorkflowStreamAppendOptions{}); return err },
		"501 items": func() error {
			_, err := tokens.Append(ctx, client.WorkflowStreamAppendOptions{}, make([]client.WorkflowStreamAppendItem, 501)...)
			return err
		},
		"pending limit": func() error {
			_, err := tokens.Append(ctx, client.WorkflowStreamAppendOptions{MaxPendingItems: 10001}, client.WorkflowStreamAppendItem{Payload: 1})
			return err
		},
		"payload and reference": func() error {
			_, err := tokens.Append(ctx, client.WorkflowStreamAppendOptions{}, client.WorkflowStreamAppendItem{Payload: 1, PayloadReference: "r"})
			return err
		},
		"short retention": func() error { _, err := tokens.Close(ctx, 500*time.Millisecond); return err },
		"long retention":  func() error { _, err := tokens.Close(ctx, client.MaxWorkflowStreamRetention+time.Second); return err },
		"empty reason":    func() error { _, err := tokens.Fail(ctx, "", 0); return err },
		"long reason":     func() error { _, err := tokens.Fail(ctx, strings.Repeat("x", 192), 0); return err },
	} {
		if call() == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	if seen := requests(); len(seen) != 0 {
		t.Errorf("sent refused input: %+v", seen)
	}
}
