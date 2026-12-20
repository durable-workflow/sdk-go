package workflow

import (
	"strings"
	"testing"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/internal/workflowcontext"
)

type streamOrder struct {
	Item string `json:"item"`
}

// messageContext answers each receive with messages, checking each input
// first as the worker does.
func messageContext(t *testing.T, calls *int, messages ...workflowcontext.Message) Context {
	t.Helper()
	return Context(workflowcontext.WithMessageRuntime(workflowcontext.Context{},
		func(stream string, maxItems int, check func(*avro.Value) error, _ workflowcontext.Source) ([]workflowcontext.Message, error) {
			*calls++
			if stream != "orders" || maxItems < 1 {
				t.Errorf("receive %q, %d", stream, maxItems)
			}
			for _, message := range messages {
				if err := check(message.Input); err != nil {
					return nil, err
				}
			}
			return messages, nil
		}))
}

func TestReceiveMessagesDecodesEachInput(t *testing.T) {
	lamp, err := avro.ValueOf(streamOrder{Item: "lamp"})
	if err != nil {
		t.Fatal(err)
	}
	var calls int
	ctx := messageContext(t, &calls,
		workflowcontext.Message{StreamName: "orders", MessageID: "m-1", Position: 1, Input: &lamp},
		workflowcontext.Message{StreamName: "orders", MessageID: "m-2", Position: 2})
	messages, err := ReceiveMessages(ctx, dw.MessageStream[streamOrder]("orders"), 2)
	if err != nil || len(messages) != 2 || messages[0] != (Message[streamOrder]{StreamName: "orders", MessageID: "m-1", Position: 1, Input: streamOrder{Item: "lamp"}}) ||
		messages[1] != (Message[streamOrder]{StreamName: "orders", MessageID: "m-2", Position: 2}) {
		t.Fatalf("messages = %+v, %v", messages, err)
	}
	wrong := avro.String("lamp")
	ctx = messageContext(t, &calls, workflowcontext.Message{StreamName: "orders", MessageID: "m-3", Position: 3, Input: &wrong})
	if _, err := ReceiveMessage(ctx, dw.MessageStream[streamOrder]("orders")); err == nil {
		t.Fatal("received an input of another type")
	}
}

func TestReceiveMessagesRefusesInvalidArguments(t *testing.T) {
	var calls int
	ctx := messageContext(t, &calls)
	for name, receive := range map[string]func() error{
		"empty name": func() error { _, err := ReceiveMessages(ctx, dw.MessageStream[streamOrder](""), 1); return err },
		"long name": func() error {
			_, err := ReceiveMessages(ctx, dw.MessageStream[streamOrder](strings.Repeat("s", 129)), 1)
			return err
		},
		"spaced name": func() error {
			_, err := ReceiveMessages(ctx, dw.MessageStream[streamOrder]("my orders"), 1)
			return err
		},
		"no items":     func() error { _, err := ReceiveMessages(ctx, dw.MessageStream[streamOrder]("orders"), 0); return err },
		"too many":     func() error { _, err := ReceiveMessages(ctx, dw.MessageStream[streamOrder]("orders"), 101); return err },
		"not a struct": func() error { _, err := ReceiveMessages(ctx, dw.MessageStream[string]("orders"), 1); return err },
	} {
		if err := receive(); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	if calls != 0 {
		t.Fatal("an invalid receive reached the worker")
	}
	if _, err := ReceiveMessages(Context{}, dw.MessageStream[streamOrder]("orders"), 1); err == nil {
		t.Fatal("received outside a workflow")
	}
}

func TestSignalsRefuseTheMessageStreamSignal(t *testing.T) {
	reserved := dw.Signal[streamOrder]("__durable_workflow_message_stream")
	if _, err := AwaitSignal(Context{}, reserved); err == nil || !strings.Contains(err.Error(), "reserved") {
		t.Fatalf("await = %v", err)
	}
	if _, err := PrepareSignal(reserved); err == nil || !strings.Contains(err.Error(), "reserved") {
		t.Fatalf("prepare = %v", err)
	}
	err := SignalExternalWorkflow(Context{}, "order-7", "", reserved, streamOrder{})
	if err == nil || !strings.Contains(err.Error(), "reserved") {
		t.Fatalf("external = %v", err)
	}
}
