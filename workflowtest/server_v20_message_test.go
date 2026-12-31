package workflowtest

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/client"
	"go.durable-workflow.com/sdk/worker"
	"go.durable-workflow.com/sdk/workflow"
)

type streamOrder struct {
	Item string `json:"item"`
}

var streamOrders = dw.MessageStream[streamOrder]("orders")

func describeMessages(messages []workflow.Message[streamOrder]) string {
	parts := make([]string, len(messages))
	for i, message := range messages {
		parts[i] = fmt.Sprintf("%s@%d:%s", message.MessageID, message.Position, message.Input.Item)
	}
	return strings.Join(parts, ",")
}

// receiveCount receives until it holds count messages, in batches of at
// most batch.
func receiveCount(ctx workflow.Context, count, batch int) ([]workflow.Message[streamOrder], error) {
	var received []workflow.Message[streamOrder]
	for len(received) < count {
		messages, err := workflow.ReceiveMessages(ctx, streamOrders, min(batch, count-len(received)))
		if err != nil {
			return nil, err
		}
		if len(messages) == 0 || len(messages) > batch {
			return nil, fmt.Errorf("a receive returned %d messages", len(messages))
		}
		received = append(received, messages...)
	}
	return received, nil
}

func messageStreamRegistry(t *testing.T, flow dw.WorkflowRef[note, string]) *worker.Registry {
	t.Helper()
	var registry worker.Registry
	if err := worker.RegisterWorkflow(&registry, flow, func(ctx workflow.Context, mode note) (string, error) {
		switch {
		case mode.Text == "ordered":
			received, err := receiveCount(ctx, 5, 2)
			return describeMessages(received), err
		case mode.Text == "duplicate" || mode.Text == "replace" || mode.Text == "restart":
			first, err := workflow.ReceiveMessage(ctx, streamOrders)
			if err != nil {
				return "", err
			}
			rest, err := receiveCount(ctx, 2, 10)
			return describeMessages(append([]workflow.Message[streamOrder]{first}, rest...)), err
		case mode.Text == "batch":
			// Messages delivered while the workflow sleeps arrive as one batch.
			if err := workflow.Sleep(ctx, 2*time.Second); err != nil {
				return "", err
			}
			received, err := workflow.ReceiveMessages(ctx, streamOrders, 10)
			return describeMessages(received), err
		case mode.Text == "continue":
			first, err := workflow.ReceiveMessages(ctx, streamOrders, 1)
			if err != nil {
				return "", err
			}
			return "", workflow.ContinueAsNew(ctx, note{Text: "successor:" + describeMessages(first)})
		case strings.HasPrefix(mode.Text, "successor:"):
			received, err := receiveCount(ctx, 3, 10)
			return mode.Text + "|" + describeMessages(received), err
		}
		return "", errors.New("unknown mode " + mode.Text)
	}); err != nil {
		t.Fatal(err)
	}
	return &registry
}

func appendOrder(ctx context.Context, t *testing.T, handle *client.Handle[string], id, item string) client.MessageAppend {
	t.Helper()
	appended, err := client.AppendMessage(ctx, handle, streamOrders, id, streamOrder{Item: item})
	if err != nil {
		t.Fatalf("append %s: %v", id, err)
	}
	return appended
}

// waitForStreamWait waits until the run has received the stream through
// position and reported a wait after it.
func waitForStreamWait(ctx context.Context, t *testing.T, server *DevServer, workflowID string, position int64) {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	for {
		var state struct {
			Stream struct {
				Cursor int64 `json:"cursor_position"`
				Wait   *struct {
					After int64 `json:"after_position"`
				} `json:"pending_wait"`
			} `json:"stream"`
		}
		response := controlRequest(ctx, t, server, http.MethodGet, "/api/workflows/"+workflowID+"/message-streams/orders", nil)
		if response.StatusCode == http.StatusOK {
			decodeJSON(t, response, &state)
			if state.Stream.Cursor == position && state.Stream.Wait != nil && state.Stream.Wait.After == position {
				return
			}
		} else {
			response.Body.Close()
		}
		select {
		case <-ctx.Done():
			t.Fatalf("%s did not wait after position %d: %+v", workflowID, position, state.Stream)
		case <-time.After(50 * time.Millisecond):
		}
	}
}

// restartDevServer restarts the dev server in place.
var restartDevServer = func(t *testing.T, server *DevServer) {
	t.Helper()
	if server.process == nil {
		t.Skip("restarting needs a dev server that StartDevServer started")
	}
	server.Restart(t)
}

func keepStreamRun(ctx context.Context, t *testing.T, server *DevServer, handle *client.Handle[string], name string) {
	t.Helper()
	export := exportRun(ctx, t, server, handle.WorkflowID, handle.RunID)
	keepExport(t, name, export)
	if err := worker.ReplayExport(ctx, messageStreamRegistry(t, dw.Workflow[note, string]("fixture.dev-server-message-stream")), export); err != nil {
		t.Fatalf("replay %s: %v", name, err)
	}
}

// Workflow code receives an inbound message stream on the pinned dev
// server, in the message stream conformance scenarios (sdk-go#451).
func TestPublishedDevServerReceivesMessageStreams(t *testing.T) {
	server, sdk, ctx := requireDevServer(t)
	const queue = "fixture.dev-server-message-stream"
	flow := dw.Workflow[note, string](queue)
	runRegisteredWorker(t, server, messageStreamRegistry(t, flow), queue)
	start := func(id, mode string) *client.Handle[string] {
		t.Helper()
		handle, err := client.Start(ctx, sdk, flow, client.StartOptions{WorkflowID: id, TaskQueue: queue}, note{Text: mode})
		if err != nil {
			t.Fatal(err)
		}
		return handle
	}
	result := func(t *testing.T, handle *client.Handle[string]) string {
		t.Helper()
		waitCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
		value, err := handle.Result(waitCtx)
		if err != nil {
			t.Fatalf("%s: %v", handle.WorkflowID, err)
		}
		return value
	}

	t.Run("repeated_messages_are_observed_in_position_order_exactly_once", func(t *testing.T) {
		handle := start("message-stream-ordered", "ordered")
		waitForStreamWait(ctx, t, server, handle.WorkflowID, 0)
		for i := 1; i <= 3; i++ {
			if appended := appendOrder(ctx, t, handle, fmt.Sprintf("m%d", i), fmt.Sprintf("item-%d", i)); appended.Position != int64(i) || appended.Duplicate {
				t.Fatalf("append m%d = %+v", i, appended)
			}
		}
		appendOrder(ctx, t, handle, "m4", "item-4")
		appendOrder(ctx, t, handle, "m5", "item-5")
		if got, want := result(t, handle), "m1@1:item-1,m2@2:item-2,m3@3:item-3,m4@4:item-4,m5@5:item-5"; got != want {
			t.Fatalf("result = %q, want %q", got, want)
		}
		keepStreamRun(ctx, t, server, handle, "native-3.71.0-message-stream-ordered")
	})

	t.Run("delivered_messages_arrive_as_one_batch", func(t *testing.T) {
		handle := start("message-stream-batch", "batch")
		appendOrder(ctx, t, handle, "b1", "one")
		appendOrder(ctx, t, handle, "b2", "two")
		appendOrder(ctx, t, handle, "b3", "three")
		if got, want := result(t, handle), "b1@1:one,b2@2:two,b3@3:three"; got != want {
			t.Fatalf("result = %q, want %q", got, want)
		}
		keepStreamRun(ctx, t, server, handle, "native-3.71.0-message-stream-batch")
	})

	t.Run("duplicate_delivery_preserves_one_logical_message", func(t *testing.T) {
		handle := start("message-stream-duplicate", "duplicate")
		first := appendOrder(ctx, t, handle, "order-1", "book")
		if again := appendOrder(ctx, t, handle, "order-1", "book"); !again.Duplicate || again.Position != first.Position || again.RunID != "" {
			t.Fatalf("repeated append = %+v, first %+v", again, first)
		}
		var refused *client.Error
		if _, err := client.AppendMessage(ctx, handle, streamOrders, "order-1", streamOrder{Item: "pen"}); !errors.As(err, &refused) ||
			refused.Code != "message_identity_conflict" {
			t.Fatalf("conflicting append = %v, want message_identity_conflict", err)
		}
		waitForStreamWait(ctx, t, server, handle.WorkflowID, 1)
		appendOrder(ctx, t, handle, "order-1", "book")
		appendOrder(ctx, t, handle, "order-2", "lamp")
		appendOrder(ctx, t, handle, "order-3", "desk")
		if got, want := result(t, handle), "order-1@1:book,order-2@2:lamp,order-3@3:desk"; got != want {
			t.Fatalf("result = %q, want %q", got, want)
		}
		if _, err := client.AppendMessage(ctx, handle, streamOrders, "order-4", streamOrder{Item: "late"}); !errors.As(err, &refused) ||
			refused.Code != "run_not_active" {
			t.Fatalf("append to a closed run = %v, want run_not_active", err)
		}
		keepStreamRun(ctx, t, server, handle, "native-3.71.0-message-stream-duplicate")
	})

	t.Run("continue_as_new_retains_cursor_and_pending_messages", func(t *testing.T) {
		handle := start("message-stream-continue", "continue")
		waitForStreamWait(ctx, t, server, handle.WorkflowID, 0)
		appendOrder(ctx, t, handle, "c1", "one")
		appendOrder(ctx, t, handle, "c2", "two")
		appendOrder(ctx, t, handle, "c3", "three")
		waitCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
		successor := currentRun(waitCtx, t, sdk, handle.WorkflowID, handle.RunID)
		appended := appendOrder(ctx, t, handle, "c4", "four")
		if appended.Position != 4 || appended.RunID != successor.RunID {
			t.Fatalf("append after continue-as-new = %+v", appended)
		}
		if got, want := result(t, successor), "successor:c1@1:one|c2@2:two,c3@3:three,c4@4:four"; got != want {
			t.Fatalf("result = %q, want %q", got, want)
		}
		original := exportRun(ctx, t, server, handle.WorkflowID, handle.RunID)
		keepExport(t, "native-3.71.0-message-stream-continue", original)
		keepStreamRun(ctx, t, server, successor, "native-3.71.0-message-stream-continue-successor")
		if err := worker.ReplayContinuation(ctx, messageStreamRegistry(t, flow), original, exportRun(ctx, t, server, successor.WorkflowID, successor.RunID)); err != nil {
			t.Fatalf("replay the continuation: %v", err)
		}
	})

	t.Run("worker_is_replaced_mid_stream", func(t *testing.T) {
		const replaced = queue + ".replaced"
		replacedFlow := dw.Workflow[note, string](replaced)
		stop := startStoppableWorker(t, server, messageStreamRegistry(t, replacedFlow), replaced, "message-stream-worker-a")
		handle, err := client.Start(ctx, sdk, replacedFlow, client.StartOptions{WorkflowID: "message-stream-replaced", TaskQueue: replaced}, note{Text: "replace"})
		if err != nil {
			t.Fatal(err)
		}
		appendOrder(ctx, t, handle, "w1", "one")
		waitForStreamWait(ctx, t, server, handle.WorkflowID, 1)
		stop()
		appendOrder(ctx, t, handle, "w2", "two")
		appendOrder(ctx, t, handle, "w3", "three")
		startStoppableWorker(t, server, messageStreamRegistry(t, replacedFlow), replaced, "message-stream-worker-b")
		if got, want := result(t, handle), "w1@1:one,w2@2:two,w3@3:three"; got != want {
			t.Fatalf("result = %q, want %q", got, want)
		}
		export := exportRun(ctx, t, server, handle.WorkflowID, handle.RunID)
		keepExport(t, "native-3.71.0-message-stream-replaced", export)
		if err := worker.ReplayExport(ctx, messageStreamRegistry(t, replacedFlow), export); err != nil {
			t.Fatalf("replay: %v", err)
		}
	})

	t.Run("server_restart_retains_cursor_wait_and_order", func(t *testing.T) {
		handle := start("message-stream-restart", "restart")
		appendOrder(ctx, t, handle, "r1", "one")
		waitForStreamWait(ctx, t, server, handle.WorkflowID, 1)
		restarted := time.Now()
		restartDevServer(t, server)
		t.Logf("restarted in %s", time.Since(restarted))
		waitForStreamWait(ctx, t, server, handle.WorkflowID, 1)
		if appended := appendOrder(ctx, t, handle, "r2", "two"); appended.Position != 2 {
			t.Fatalf("append after the restart = %+v", appended)
		}
		appendOrder(ctx, t, handle, "r3", "three")
		if got, want := result(t, handle), "r1@1:one,r2@2:two,r3@3:three"; got != want {
			t.Fatalf("result = %q, want %q", got, want)
		}
		keepStreamRun(ctx, t, server, handle, "native-3.71.0-message-stream-restart")
	})
}
