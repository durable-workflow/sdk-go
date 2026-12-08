package client

import (
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/payload"
)

type testPayloadProtector struct{}

func (testPayloadProtector) Seal(ctx payload.Context, frame []byte) (avro.ProtectedValue, error) {
	if ctx.Namespace != "Fixture.Namespace" {
		return avro.ProtectedValue{}, payload.ErrInvalidContext
	}
	return avro.ProtectedValue{
		KeyID: string(ctx.Boundary), Nonce: make([]byte, 24),
		Ciphertext: append(make([]byte, 16), frame...),
	}, nil
}

func (testPayloadProtector) Open(ctx payload.Context, frame avro.ProtectedValue) ([]byte, error) {
	if ctx.Namespace != "Fixture.Namespace" || string(ctx.Boundary) != frame.KeyID {
		return nil, payload.ErrAuthenticationFailed
	}
	return frame.Ciphertext[16:], nil
}

func TestClientRoutesUseTypedPayloadBoundaries(t *testing.T) {
	codec := payload.Codec{Protector: testPayloadProtector{}}
	resultFrame := func(boundary payload.Boundary, result int64) payloadEnvelope {
		t.Helper()
		blob, err := codec.Encode(payload.Context{Namespace: "Fixture.Namespace", Boundary: boundary}, avro.Long(result))
		if err != nil {
			t.Fatal(err)
		}
		return payloadEnvelope{Codec: "avro", Blob: blob}
	}
	const runPath = "/api/workflows/workflow/runs/run"
	routes := map[string]struct {
		input payload.Boundary
		reply map[string]any
	}{
		"POST /api/workflows": {payload.WorkflowInput, map[string]any{"workflow_id": "workflow", "run_id": "run"}},
		"GET " + runPath: {"", map[string]any{
			"status": "completed", "output_envelope": resultFrame(payload.WorkflowResult, 10),
		}},
		"POST " + runPath + "/signal/notify": {payload.SignalInput, map[string]any{
			"workflow_id": "workflow", "run_id": "run", "command_id": "signal-1", "signal_name": "notify",
		}},
		"POST " + runPath + "/query/state": {payload.QueryInput, map[string]any{
			"workflow_id": "workflow", "run_id": "run", "query_name": "state", "result_envelope": resultFrame(payload.QueryResult, 20),
		}},
		"POST " + runPath + "/update/apply": {payload.UpdateInput, map[string]any{
			"workflow_id": "workflow", "run_id": "run", "update_id": "update-1", "update_name": "apply",
			"update_status": "completed", "result_envelope": resultFrame(payload.UpdateResult, 30),
		}},
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		route, found := routes[r.Method+" "+r.URL.Path]
		if !found || r.Header.Get("X-Namespace") != "Fixture.Namespace" {
			t.Errorf("unexpected request %s %s in namespace %s", r.Method, r.URL.Path, r.Header.Get("X-Namespace"))
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if route.input != "" {
			var request struct {
				Input payloadEnvelope `json:"input"`
			}
			if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
				t.Errorf("read request input: %v", err)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			raw, err := base64.StdEncoding.DecodeString(request.Input.Blob)
			frame, frameErr := avro.DecodeProtectedValue(raw)
			if request.Input.Codec != "avro" || err != nil || frameErr != nil || frame.KeyID != string(route.input) {
				t.Errorf("request %s sent the wrong frame for %s: %v, %v", r.URL.Path, route.input, err, frameErr)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
		}
		_ = json.NewEncoder(w).Encode(route.reply)
	}))
	defer server.Close()
	c, err := New(Config{Endpoint: server.URL, Namespace: "Fixture.Namespace"})
	if err != nil {
		t.Fatal(err)
	}
	c.payloadCodec = codec
	run, err := Start(t.Context(), c, durableworkflow.Workflow[durableworkflow.Unit, int64]("example"),
		StartOptions{WorkflowID: "workflow", TaskQueue: "queue"}, durableworkflow.Unit{})
	if err != nil {
		t.Fatal(err)
	}
	if got, err := run.Result(t.Context()); err != nil || got != 10 {
		t.Fatalf("workflow result = %d, %v", got, err)
	}
	if err := Signal(t.Context(), run, durableworkflow.Signal[durableworkflow.Unit]("notify"), durableworkflow.Unit{}); err != nil {
		t.Fatal(err)
	}
	if got, err := Query(t.Context(), run, durableworkflow.Query[durableworkflow.Unit, int64]("state"), durableworkflow.Unit{}); err != nil || got != 20 {
		t.Fatalf("query result = %d, %v", got, err)
	}
	prepared, err := PrepareUpdate(run, durableworkflow.Update[int64, int64]("apply"), 3, UpdateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	update, err := prepared.Submit(t.Context(), c)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := update.Result(t.Context()); err != nil || got != 30 {
		t.Fatalf("update result = %d, %v", got, err)
	}
}
