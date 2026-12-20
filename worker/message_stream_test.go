package worker

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/payload"
	"go.durable-workflow.com/sdk/workflow"
)

type streamMode struct {
	Text string `json:"text"`
}

type streamOrder struct {
	Item string `json:"item"`
}

var streamOrders = dw.MessageStream[streamOrder]("orders")

// messageStreamWorkflow is the workflow that recorded the Native message
// stream exports (workflowtest's message stream conformance test). batch
// is the largest batch of the batch mode, which recorded 10.
func messageStreamWorkflow(batch int) func(workflow.Context, streamMode) (string, error) {
	describe := func(messages []workflow.Message[streamOrder]) string {
		parts := make([]string, len(messages))
		for i, message := range messages {
			parts[i] = fmt.Sprintf("%s@%d:%s", message.MessageID, message.Position, message.Input.Item)
		}
		return strings.Join(parts, ",")
	}
	receive := func(ctx workflow.Context, count, batch int) ([]workflow.Message[streamOrder], error) {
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
	return func(ctx workflow.Context, mode streamMode) (string, error) {
		switch {
		case mode.Text == "ordered":
			received, err := receive(ctx, 5, 2)
			return describe(received), err
		case mode.Text == "batch":
			if err := workflow.Sleep(ctx, 2*time.Second); err != nil {
				return "", err
			}
			received, err := workflow.ReceiveMessages(ctx, streamOrders, batch)
			return describe(received), err
		case mode.Text == "duplicate" || mode.Text == "replace" || mode.Text == "restart":
			first, err := workflow.ReceiveMessage(ctx, streamOrders)
			if err != nil {
				return "", err
			}
			rest, err := receive(ctx, 2, 10)
			return describe(append([]workflow.Message[streamOrder]{first}, rest...)), err
		case mode.Text == "continue":
			first, err := workflow.ReceiveMessages(ctx, streamOrders, 1)
			if err != nil {
				return "", err
			}
			return "", workflow.ContinueAsNew(ctx, streamMode{Text: "successor:" + describe(first)})
		case strings.HasPrefix(mode.Text, "successor:"):
			received, err := receive(ctx, 3, 10)
			return mode.Text + "|" + describe(received), err
		}
		return "", errors.New("unknown mode " + mode.Text)
	}
}

func messageStreamRegistry(t *testing.T, queue string, batch int) *Registry {
	t.Helper()
	var registry Registry
	if err := RegisterWorkflow(&registry, dw.Workflow[streamMode, string](queue), messageStreamWorkflow(batch)); err != nil {
		t.Fatal(err)
	}
	return &registry
}

func readStreamFixture(t *testing.T, name string) []byte {
	t.Helper()
	export, err := os.ReadFile("testdata/native-3.71.0-message-stream-" + name + "-export.json")
	if err != nil {
		t.Fatal(err)
	}
	return export
}

// Native 3.71.0 exports of the message stream conformance scenarios replay
// (sdk-go#451), and a workflow that receives smaller batches no longer
// reproduces the recorded result.
func TestReplayPublishedNativeMessageStreams(t *testing.T) {
	const queue = "fixture.dev-server-message-stream"
	for _, name := range []string{"ordered", "batch", "duplicate", "continue-successor", "restart"} {
		for _, suffix := range []string{"", "-turns"} {
			t.Run(name+suffix, func(t *testing.T) {
				if err := ReplayExport(t.Context(), messageStreamRegistry(t, queue, 10), readStreamFixture(t, name+suffix)); err != nil {
					t.Fatalf("replay: %v", err)
				}
			})
		}
	}
	for _, suffix := range []string{"", "-turns"} {
		t.Run("replaced"+suffix, func(t *testing.T) {
			if err := ReplayExport(t.Context(), messageStreamRegistry(t, queue+".replaced", 10), readStreamFixture(t, "replaced"+suffix)); err != nil {
				t.Fatalf("replay: %v", err)
			}
		})
	}
	t.Run("continuation", func(t *testing.T) {
		if err := ReplayContinuation(t.Context(), messageStreamRegistry(t, queue, 10),
			readStreamFixture(t, "continue-turns"), readStreamFixture(t, "continue-successor-turns")); err != nil {
			t.Fatalf("replay: %v", err)
		}
	})
	t.Run("smaller batches", func(t *testing.T) {
		export := readStreamFixture(t, "batch")
		if !strings.Contains(string(export), `"new_position":3`) {
			t.Fatal("fixture does not receive three messages at once")
		}
		if err := ReplayExport(t.Context(), messageStreamRegistry(t, queue, 1), export); err == nil {
			t.Fatal("replay with batches of one reproduced a batch of three")
		}
	})
}

func exportedStreamHistory(t *testing.T, export []byte, through int) ([]historyEvent, time.Time) {
	t.Helper()
	var bundle exportedHistoryBundle
	if err := json.Unmarshal(export, &bundle); err != nil {
		t.Fatal(err)
	}
	var history []historyEvent
	for _, event := range bundle.Events[:through] {
		event.Kind = event.Type
		event.TaskID = event.WorkflowTaskID
		history = append(history, event.historyEvent)
	}
	return history, history[0].Recorded
}

// A replay at the frontier reports each stream's received position and an
// open receive's wait for the workflow task completion.
func TestReplayReportsMessageStreamCursorsAndWaits(t *testing.T) {
	export := readStreamFixture(t, "ordered")
	input, err := avro.Marshal(streamMode{Text: "ordered"})
	if err != nil {
		t.Fatal(err)
	}
	handler := bindHandler(RegistrationSite{}, messageStreamWorkflow(10))
	for name, test := range map[string]struct {
		through int
		want    messageStreamCompletion
	}{
		// The first receive waits after position 0.
		"first wait": {through: 3, want: messageStreamCompletion{Waits: []messageStreamWait{{Stream: "orders"}}}},
		// The first message is received and the next receive waits after it.
		"second wait": {through: 9, want: messageStreamCompletion{
			Cursors: []messageStreamCursor{{Stream: "orders", Through: 1}},
			Waits:   []messageStreamWait{{Stream: "orders", After: 1}},
		}},
	} {
		t.Run(name, func(t *testing.T) {
			history, start := exportedStreamHistory(t, export, test.through)
			result, _ := runWorkflowReplay(t.Context(), history, start, input, handler, replayOptions{messageStreams: true})
			if result.err != nil {
				t.Fatal(result.err)
			}
			if !reflect.DeepEqual(result.messages, test.want) {
				t.Fatalf("message streams = %+v, want %+v", result.messages, test.want)
			}
			wire, err := json.Marshal(result.messages)
			if err != nil || !strings.Contains(string(wire), `"message_stream_waits":[{"stream_name":"orders","after_position":`) {
				t.Fatalf("completion fields %s, %v", wire, err)
			}
		})
	}
	t.Run("not negotiated", func(t *testing.T) {
		history, start := exportedStreamHistory(t, export, 2)
		result, _ := runWorkflowReplay(t.Context(), history, start, input, handler, replayOptions{})
		if result.err == nil || !strings.Contains(result.err.Error(), "message_streams_unavailable") || result.command != nil {
			t.Fatalf("result = %+v", result)
		}
	})
}

func streamArgument(t *testing.T, fields map[string]any) avro.Value {
	t.Helper()
	value, err := avro.ValueOf(fields)
	if err != nil {
		t.Fatal(err)
	}
	return value
}

func streamDeliveryValue(t *testing.T, id string, position int64, item string) avro.Value {
	t.Helper()
	arguments, err := avro.ValueOf([]any{streamOrder{Item: item}})
	if err != nil {
		t.Fatal(err)
	}
	blob, err := avro.EncodeBlob(arguments)
	if err != nil {
		t.Fatal(err)
	}
	return streamArgument(t, map[string]any{
		"schema": messageStreamSchema, "stream_name": "orders", "message_id": id, "position": position,
		"payload_envelope": map[string]any{"codec": "avro", "blob": blob},
	})
}

// The inbox orders messages by position, drops repeated deliveries and
// messages a cursor checkpoint covers, and ignores arguments that are not
// deliveries, as the PHP, Python and Rust SDKs do.
func TestStreamInboxOrdersAndDeduplicatesDeliveries(t *testing.T) {
	inbox := newStreamInbox()
	for i, argument := range []avro.Value{
		streamDeliveryValue(t, "m3", 3, "three"),
		streamDeliveryValue(t, "m1", 1, "one"),
		streamDeliveryValue(t, "m2", 2, "two"),
		streamDeliveryValue(t, "m2", 2, "two"),
		streamDeliveryValue(t, "m2", 9, "two again"),
		streamArgument(t, map[string]any{"schema": messageStreamCursorSchema, "stream_name": "orders", "through_position": int64(1)}),
		streamDeliveryValue(t, "m1", 1, "one"),
		streamArgument(t, map[string]any{"schema": "durable-workflow.v2.other", "stream_name": "orders"}),
		streamArgument(t, map[string]any{"schema": messageStreamSchema, "stream_name": "bad name", "message_id": "x", "position": int64(5)}),
		avro.String("forged"),
	} {
		if err := inbox.accept(t.Context(), replayPayloadReader{}, argument, i+1); err != nil {
			t.Fatalf("argument %d: %v", i, err)
		}
	}
	var ids []string
	for _, message := range inbox.pending["orders"] {
		ids = append(ids, fmt.Sprintf("%s@%d#%d", message.MessageID, message.Position, message.sequence))
	}
	if got := strings.Join(ids, ","); got != "m2@2#3,m3@3#1" {
		t.Fatalf("pending = %s", got)
	}
	inbox.waits["returns"] = 0
	completion := inbox.completion()
	if !reflect.DeepEqual(completion, messageStreamCompletion{
		Cursors: []messageStreamCursor{{Stream: "orders", Through: 1}},
		Waits:   []messageStreamWait{{Stream: "returns"}},
	}) {
		t.Fatalf("completion = %+v", completion)
	}
	extra := streamArgument(t, map[string]any{
		"schema": messageStreamSchema, "stream_name": "orders", "message_id": "m4", "position": int64(4),
		"payload_envelope": map[string]any{"codec": "avro", "blob": "not avro"},
	})
	var decode *workflowHistoryDecodeError
	if err := inbox.accept(t.Context(), replayPayloadReader{}, extra, 12); !errors.As(err, &decode) ||
		decode.reason != "payload_type_mismatch" || decode.sequence != 12 {
		t.Fatalf("undecodable input = %v", err)
	}
}

// Native closes a run's completion with its stream cursor advances and the
// rejections of receipts no wait took. Replay ends at the outcome; an open
// run keeps them.
func TestClosingStreamCursorsAreDropped(t *testing.T) {
	kinds := func(events ...string) []string { return events }
	identity := func(kind string) string { return kind }
	closed := kinds("WorkflowStarted", "SignalApplied", "WorkflowCompleted", "SignalRejected", "MessageCursorAdvanced", "ParentClosePolicyApplied")
	if got := withoutParentCloseRecords(closed, identity); !slices.Equal(got, closed[:3]) {
		t.Fatalf("closed run = %v", got)
	}
	open := kinds("WorkflowStarted", "SignalWaitOpened", "MessageCursorAdvanced")
	if got := withoutParentCloseRecords(open, identity); !slices.Equal(got, open) {
		t.Fatalf("open run = %v", got)
	}
}

// A workflow worker offers message_streams where the Server advertises
// them, and not with a payload Protector.
func TestWorkflowWorkerRegistersMessageStreams(t *testing.T) {
	for name, test := range map[string]struct {
		advertised string
		protected  bool
		want       bool
	}{
		"advertised":     {advertised: `{"supported":true,"version":1}`, want: true},
		"protected":      {advertised: `{"supported":true,"version":1}`, protected: true},
		"not advertised": {advertised: `null`},
	} {
		t.Run(name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/api/cluster/info":
					_, _ = io.WriteString(w, `{"worker_protocol":{"version":"1.20","server_capabilities":{
						"worker_deregistration_fencing":{"supported":true},"protected_signal_validation_v1":true,
						"update_validation_tasks":true,"message_streams":`+test.advertised+`}}}`)
				case "/api/worker/register":
					var request struct {
						Capabilities []string `json:"capabilities"`
					}
					if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
						t.Error(err)
					}
					if slices.Contains(request.Capabilities, messageStreamsCapability) != test.want {
						t.Errorf("registration offered %v", request.Capabilities)
					}
					w.WriteHeader(http.StatusCreated)
					_ = json.NewEncoder(w).Encode(workerReceipt())
				default:
					t.Errorf("unexpected request %s", r.URL.Path)
					w.WriteHeader(http.StatusNotFound)
				}
			}))
			defer server.Close()
			config := Config{Endpoint: server.URL, WorkerID: "fixture-worker", TaskQueue: "queue", Namespace: "default"}
			if test.protected {
				config.PayloadCodec = payload.Codec{Protector: avroJSONProtector{}}
			}
			registration, err := Register(t.Context(), messageStreamRegistry(t, "fixture.flow", 10), config)
			if err != nil {
				t.Fatal(err)
			}
			if registration.messageStreams != test.want {
				t.Fatalf("message streams = %v", registration.messageStreams)
			}
		})
	}
}

// The runtime signal that delivers messages can't be declared as a signal.
func TestMessageStreamSignalIsReserved(t *testing.T) {
	var registry Registry
	flow := dw.Workflow[streamMode, string]("fixture.flow")
	if err := RegisterWorkflow(&registry, flow, messageStreamWorkflow(10)); err != nil {
		t.Fatal(err)
	}
	err := RegisterSignal(&registry, flow, dw.Signal[streamOrder](messageStreamSignal), func(workflow.Context, streamOrder) error { return nil })
	if err == nil || !strings.Contains(err.Error(), "reserved by the workflow runtime") {
		t.Fatalf("register = %v", err)
	}
}
