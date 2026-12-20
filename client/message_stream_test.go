package client

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/payload"
)

type streamOrder struct {
	Item string `json:"item"`
}

var streamOrders = dw.MessageStream[streamOrder]("orders")

// messageStreamServer answers discovery with advertised, and each append
// with status and response.
func messageStreamServer(t *testing.T, advertised bool, status int, response string, check func(map[string]any)) (*Handle[string], *atomic.Int32) {
	t.Helper()
	var discoveries atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch request.URL.Path {
		case "/api/cluster/info":
			discoveries.Add(1)
			_ = json.NewEncoder(w).Encode(map[string]any{"capabilities": map[string]any{"message_streams": advertised}})
		case "/api/workflows/order-7/message-streams/orders/messages":
			var body map[string]any
			if request.Method != http.MethodPost || request.Header.Get("X-Durable-Workflow-Control-Plane-Version") != "2" ||
				json.NewDecoder(request.Body).Decode(&body) != nil {
				t.Errorf("append request %s lost its method, version or body", request.Method)
			}
			if check != nil {
				check(body)
			}
			w.WriteHeader(status)
			_, _ = io.WriteString(w, response)
		default:
			t.Errorf("unexpected request %s", request.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(server.Close)
	sdk, err := New(Config{Endpoint: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	return &Handle[string]{WorkflowID: "order-7", RunID: "run-1", client: sdk}, &discoveries
}

func TestAppendMessageSendsTheMessageIDAndAvroInput(t *testing.T) {
	handle, discoveries := messageStreamServer(t, true, http.StatusAccepted,
		`{"accepted":true,"duplicate":false,"workflow_id":"order-7","run_id":"run-2","stream_name":"orders",`+
			`"message_id":"m-1","position":3,"cursor_position":1,"outcome":"accepted","reason":null}`,
		func(body map[string]any) {
			input, _ := body["input"].(map[string]any)
			if body["message_id"] != "m-1" || input["codec"] != "avro" || len(body) != 2 {
				t.Errorf("append body = %v", body)
			}
			blob, _ := input["blob"].(string)
			value, err := avro.DecodeBlob(blob)
			var arguments []streamOrder
			if err != nil || value.Decode(&arguments) != nil || len(arguments) != 1 || arguments[0].Item != "lamp" {
				t.Errorf("append input = %v, %v", arguments, err)
			}
		})
	for range 2 {
		appended, err := AppendMessage(t.Context(), handle, streamOrders, "m-1", streamOrder{Item: "lamp"})
		if err != nil || appended != (MessageAppend{RunID: "run-2", Position: 3, CursorPosition: 1}) {
			t.Fatalf("append = %+v, %v", appended, err)
		}
	}
	if discoveries.Load() != 1 {
		t.Fatalf("discovery read %d times", discoveries.Load())
	}
}

func TestAppendMessageReportsADuplicate(t *testing.T) {
	handle, _ := messageStreamServer(t, true, http.StatusOK,
		`{"accepted":true,"duplicate":true,"workflow_id":"order-7","stream_name":"orders","message_id":"m-1",`+
			`"position":2,"cursor_position":2,"outcome":"duplicate","reason":null}`, nil)
	appended, err := AppendMessage(t.Context(), handle, streamOrders, "m-1", streamOrder{Item: "lamp"})
	if err != nil || appended != (MessageAppend{Position: 2, CursorPosition: 2, Duplicate: true}) {
		t.Fatalf("append = %+v, %v", appended, err)
	}
}

func TestAppendMessageReportsRefusals(t *testing.T) {
	for _, test := range []struct {
		name, response string
		status         int
		code           string
	}{
		{"identity conflict", `{"accepted":false,"duplicate":false,"workflow_id":"order-7","stream_name":"orders","message_id":"m-1",` +
			`"position":2,"outcome":"rejected","reason":"message_identity_conflict"}`, http.StatusConflict, "message_identity_conflict"},
		{"closed run", `{"accepted":false,"duplicate":false,"workflow_id":"order-7","stream_name":"orders","message_id":"m-1",` +
			`"position":null,"outcome":"rejected","reason":"run_not_active"}`, http.StatusConflict, "run_not_active"},
		{"another stream", `{"accepted":true,"duplicate":false,"workflow_id":"order-7","run_id":"run-2","stream_name":"returns",` +
			`"message_id":"m-1","position":3,"cursor_position":1}`, http.StatusAccepted, "invalid_message_receipt"},
		{"no run", `{"accepted":true,"duplicate":false,"workflow_id":"order-7","stream_name":"orders",` +
			`"message_id":"m-1","position":3,"cursor_position":1}`, http.StatusAccepted, "invalid_message_receipt"},
	} {
		t.Run(test.name, func(t *testing.T) {
			handle, _ := messageStreamServer(t, true, test.status, test.response, nil)
			var refused *Error
			if _, err := AppendMessage(t.Context(), handle, streamOrders, "m-1", streamOrder{Item: "lamp"}); !errors.As(err, &refused) ||
				refused.Code != test.code {
				t.Fatalf("append = %v, want %s", err, test.code)
			}
		})
	}
}

func TestAppendMessageChecksItsInputBeforeSending(t *testing.T) {
	handle, discoveries := messageStreamServer(t, false, http.StatusAccepted, `{}`, func(map[string]any) {
		t.Error("an invalid append reached the Server")
	})
	for name, append := range map[string]func() error{
		"stream name": func() error {
			_, err := AppendMessage(t.Context(), handle, dw.MessageStream[streamOrder]("bad name"), "m-1", streamOrder{})
			return err
		},
		"message ID": func() error {
			_, err := AppendMessage(t.Context(), handle, streamOrders, "m/1", streamOrder{})
			return err
		},
		"input": func() error {
			_, err := AppendMessage(t.Context(), handle, dw.MessageStream[string]("orders"), "m-1", "lamp")
			return err
		},
		"handle": func() error {
			_, err := AppendMessage(t.Context(), (*Handle[string])(nil), streamOrders, "m-1", streamOrder{})
			return err
		},
	} {
		if err := append(); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	if discoveries.Load() != 0 {
		t.Fatal("an invalid append read discovery")
	}
	var refused *Error
	if _, err := AppendMessage(t.Context(), handle, streamOrders, "m-1", streamOrder{}); !errors.As(err, &refused) ||
		refused.Code != "message_streams_unavailable" {
		t.Fatalf("append without the capability = %v", err)
	}
	protected := *handle
	sdk := *handle.client
	sdk.payloadCodec = payload.Codec{Protector: testPayloadProtector{}}
	protected.client = &sdk
	if _, err := AppendMessage(t.Context(), &protected, streamOrders, "m-1", streamOrder{}); !errors.As(err, &refused) ||
		refused.Code != "message_stream_payload_unprotected" {
		t.Fatalf("protected append = %v", err)
	}
}

func TestSignalRefusesTheMessageStreamSignal(t *testing.T) {
	handle, _ := messageStreamServer(t, true, http.StatusAccepted, `{}`, nil)
	err := Signal(t.Context(), handle, dw.Signal[streamOrder]("__durable_workflow_message_stream"), streamOrder{})
	if err == nil || !strings.Contains(err.Error(), "reserved by the workflow runtime") {
		t.Fatalf("signal = %v", err)
	}
}
