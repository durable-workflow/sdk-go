package client

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/payload"
)

type avroJSONApproval struct {
	Decision string `json:"decision"`
}

// avroJSONControlServer advertises every client-input member and records the
// input codec of each signal and update.
func avroJSONControlServer(t *testing.T, refuse bool) (*httptest.Server, func() []string) {
	t.Helper()
	var mu sync.Mutex
	var codecs []string
	refused := false
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/cluster/info" {
			advertised := map[string]any{"supported": true, "version": 1}
			_ = json.NewEncoder(w).Encode(map[string]any{"capabilities": map[string]any{
				"command_request_keys":                   true,
				"avro_json_signal_input_v1":              advertised,
				"avro_json_selected_run_signal_input_v1": advertised,
				"avro_json_update_input_v1":              advertised,
				"avro_json_signal_with_start_input_v1":   advertised,
				"signal_with_start":                      true,
			}})
			return
		}
		var body struct {
			RequestID   string          `json:"request_id"`
			Input       json.RawMessage `json:"input"`
			SignalInput json.RawMessage `json:"signal_input"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Error(err)
		}
		var envelope struct {
			Codec string `json:"codec"`
		}
		_ = json.Unmarshal(body.Input, &envelope)
		mu.Lock()
		codecs = append(codecs, envelope.Codec)
		if body.SignalInput != nil {
			// Signal-with-start: the start input, then the signal input.
			var signal struct {
				Codec string `json:"codec"`
			}
			_ = json.Unmarshal(body.SignalInput, &signal)
			codecs = append(codecs, signal.Codec)
		}
		refuseNow := refuse && !refused && envelope.Codec == "avro-json"
		refused = refused || refuseNow
		mu.Unlock()
		if refuseNow {
			w.WriteHeader(http.StatusUnprocessableEntity)
			_, _ = io.WriteString(w, `{"reason":"validation_failed","message":"unsupported_payload_codec: input"}`)
			return
		}
		switch {
		case strings.Contains(r.URL.Path, "/signal-with-start/"):
			_ = json.NewEncoder(w).Encode(map[string]any{
				"command_id": "signal-command", "workflow_id": "order-42", "run_id": "run-1", "signal_name": "order.approve",
				"request_id": body.RequestID, "intent_verified": true, "start_outcome": "started_new",
			})
		case strings.Contains(r.URL.Path, "/signal/"):
			w.WriteHeader(http.StatusAccepted)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"command_id": "signal-command", "workflow_id": "order-42", "run_id": "run-1", "signal_name": "order.approve",
				"request_id": body.RequestID, "intent_verified": body.RequestID != "",
			})
		case strings.Contains(r.URL.Path, "/update/"):
			_ = json.NewEncoder(w).Encode(map[string]any{
				"workflow_id": "order-42", "run_id": "run-1", "update_id": "update-1", "update_name": "order.change",
				"update_status": "accepted", "request_id": body.RequestID,
			})
		default:
			t.Errorf("unexpected route %s", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(server.Close)
	return server, func() []string {
		mu.Lock()
		defer mu.Unlock()
		return append([]string(nil), codecs...)
	}
}

func sendAvroJSONCommands(t *testing.T, sdk *Client) {
	t.Helper()
	handle := &Handle[string]{WorkflowID: "order-42", RunID: "run-1", client: sdk}
	signal := dw.Signal[avroJSONApproval]("order.approve")
	if err := Signal(t.Context(), handle, signal, avroJSONApproval{Decision: "yes"}); err != nil {
		t.Fatal(err)
	}
	if _, err := SignalWithRequestID(t.Context(), handle, signal, avroJSONApproval{Decision: "yes"}, "signal-key"); err != nil {
		t.Fatal(err)
	}
	prepared, err := PrepareSignal(handle, signal, avroJSONApproval{Decision: "yes"}, "prepared-key")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := prepared.Submit(t.Context(), sdk); err != nil {
		t.Fatal(err)
	}
	update := dw.Update[avroJSONApproval, dw.Unit]("order.change")
	if _, err := StartUpdate(t.Context(), handle, update, avroJSONApproval{Decision: "yes"}, UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	workflowRef := dw.Workflow[avroJSONApproval, string]("order.workflow")
	options := SignalWithStartOptions{StartOptions: StartOptions{WorkflowID: "order-42", TaskQueue: "orders"}}
	if _, _, err := SignalWithStart(t.Context(), sdk, workflowRef, options, avroJSONApproval{Decision: "start"},
		signal, avroJSONApproval{Decision: "yes"}); err != nil {
		t.Fatal(err)
	}
}

func TestAvroJSONClientSendsKeyedSignalsAndUpdates(t *testing.T) {
	server, codecs := avroJSONControlServer(t, false)
	sdk, err := New(Config{Endpoint: server.URL, AvroJSON: true})
	if err != nil {
		t.Fatal(err)
	}
	sendAvroJSONCommands(t, sdk)
	// The unkeyed signal and the start input stay binary; keyed signals,
	// updates and the signal input of signal-with-start use Avro JSON.
	if got := strings.Join(codecs(), ","); got != "avro,avro-json,avro-json,avro-json,avro,avro-json" {
		t.Fatalf("input codecs = %s", got)
	}
}

func TestAvroJSONClientDefaultsToBinary(t *testing.T) {
	server, codecs := avroJSONControlServer(t, false)
	sdk, err := New(Config{Endpoint: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	sendAvroJSONCommands(t, sdk)
	if got := strings.Join(codecs(), ","); got != "avro,avro,avro,avro,avro,avro" {
		t.Fatalf("input codecs = %s", got)
	}
}

func TestAvroJSONClientResendsARefusedSignalAsBinary(t *testing.T) {
	server, codecs := avroJSONControlServer(t, true)
	sdk, err := New(Config{Endpoint: server.URL, AvroJSON: true})
	if err != nil {
		t.Fatal(err)
	}
	handle := &Handle[string]{WorkflowID: "order-42", RunID: "run-1", client: sdk}
	signal := dw.Signal[avroJSONApproval]("order.approve")
	receipt, err := SignalWithRequestID(t.Context(), handle, signal, avroJSONApproval{Decision: "yes"}, "signal-key")
	if err != nil || receipt.CommandID != "signal-command" {
		t.Fatalf("receipt = %+v, %v", receipt, err)
	}
	// The member stays binary until discovery is read again; the update
	// member is unaffected.
	if _, err := SignalWithRequestID(t.Context(), handle, signal, avroJSONApproval{Decision: "yes"}, "signal-key-2"); err != nil {
		t.Fatal(err)
	}
	update := dw.Update[avroJSONApproval, dw.Unit]("order.change")
	if _, err := StartUpdate(t.Context(), handle, update, avroJSONApproval{Decision: "yes"}, UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(codecs(), ","); got != "avro-json,avro,avro,avro-json" {
		t.Fatalf("input codecs = %s", got)
	}
}

type avroJSONTestProtector struct{}

func (avroJSONTestProtector) Seal(payload.Context, []byte) (avro.ProtectedValue, error) {
	return avro.ProtectedValue{}, nil
}

func (avroJSONTestProtector) Open(payload.Context, avro.ProtectedValue) ([]byte, error) {
	return nil, nil
}

func TestAvroJSONClientIsOffWithPayloadProtection(t *testing.T) {
	sdk, err := New(Config{Endpoint: "http://localhost", AvroJSON: true, PayloadCodec: payload.Codec{Protector: avroJSONTestProtector{}}})
	if err != nil {
		t.Fatal(err)
	}
	if sdk.http.AvroJSON() {
		t.Fatal("a protected client opted in to Avro JSON")
	}
}
