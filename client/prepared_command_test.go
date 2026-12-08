package client

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/payload"
)

type countingPreparedProtector struct {
	testPayloadProtector
	seals atomic.Int32
}

func (p *countingPreparedProtector) Seal(ctx payload.Context, frame []byte) (avro.ProtectedValue, error) {
	sealed, err := p.testPayloadProtector.Seal(ctx, frame)
	if err == nil {
		sealed.Nonce[0] = byte(p.seals.Add(1))
	}
	return sealed, err
}

func TestPreparedCommandsReuseTheOriginalFrameAfterLostResponses(t *testing.T) {
	const namespace = "Fixture.Namespace"
	const signalID = "prepared-signal-1"
	workflowResult, err := (payload.Codec{Protector: testPayloadProtector{}}).Encode(
		payload.Context{Namespace: namespace, Boundary: payload.UpdateResult}, avro.Long(42))
	if err != nil {
		t.Fatal(err)
	}
	type received struct {
		RequestID string          `json:"request_id"`
		Input     json.RawMessage `json:"input"`
	}
	var lock sync.Mutex
	accepted := make(map[string]received)
	var posts atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Namespace") != namespace {
			t.Error("request used a different namespace")
		}
		if r.Method == http.MethodGet && r.URL.Path == "/api/cluster/info" {
			_, _ = io.WriteString(w, `{"capabilities":{"command_request_keys":true}}`)
			return
		}
		var operation string
		switch r.Method + " " + r.URL.EscapedPath() {
		case "POST /api/workflows/workflow/runs/run%2F1/signal/notify":
			operation = "signal"
		case "POST /api/workflows/workflow/runs/run%2F1/update/apply":
			operation = "update"
		default:
			t.Errorf("unexpected request %s %s", r.Method, r.URL.EscapedPath())
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		posts.Add(1)
		var got received
		if err := json.NewDecoder(r.Body).Decode(&got); err != nil {
			t.Errorf("read prepared request: %v", err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		lock.Lock()
		prior, retained := accepted[operation]
		if !retained {
			accepted[operation] = got
		}
		lock.Unlock()
		if !retained {
			if r.Header.Get("Authorization") != "Bearer first-token" {
				t.Error("initial submit omitted its authentication")
			}
			conn, _, err := http.NewResponseController(w).Hijack()
			if err != nil {
				t.Errorf("discard accepted response: %v", err)
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			_ = conn.Close()
			return
		}
		if prior.RequestID != got.RequestID || !bytes.Equal(prior.Input, got.Input) ||
			r.Header.Get("Authorization") != "Bearer replacement-token" {
			t.Error("retry changed the accepted key or frame, or reused old authentication")
			w.WriteHeader(http.StatusConflict)
			return
		}
		if operation == "signal" {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"workflow_id": "workflow", "run_id": "run/1", "signal_name": "notify",
				"command_id": "signal-1", "request_id": got.RequestID, "intent_verified": true, "retained": true,
			})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"workflow_id": "workflow", "run_id": "successor", "requested_run_id": "run/1",
			"update_name": "apply", "update_id": "update-1", "request_id": got.RequestID, "retained": true,
			"update_status": "completed", "result_envelope": payloadEnvelope{Codec: "avro", Blob: workflowResult},
		})
	}))
	defer server.Close()
	first, err := New(Config{Endpoint: server.URL, Namespace: namespace, Token: "first-token"})
	if err != nil {
		t.Fatal(err)
	}
	sealer := &countingPreparedProtector{}
	first.payloadCodec = payload.Codec{Protector: sealer}
	run, err := SelectRun[dw.Unit](first, "workflow", "run/1")
	if err != nil {
		t.Fatal(err)
	}
	signalRef := dw.Signal[dw.Unit]("notify")
	updateRef := dw.Update[dw.Unit, int64]("apply")
	if _, err := SignalWithRequestID(t.Context(), run, signalRef, dw.Unit{}, signalID); !errors.Is(err, ErrPreparedCommandRequired) {
		t.Fatalf("protected keyed signal accepted direct submission: %v", err)
	}
	if _, err := StartUpdate(t.Context(), run, updateRef, dw.Unit{}, UpdateOptions{}); !errors.Is(err, ErrPreparedCommandRequired) {
		t.Fatalf("protected keyed update accepted direct submission: %v", err)
	}
	signal, err := PrepareSignal(run, signalRef, dw.Unit{}, signalID)
	if err != nil {
		t.Fatal(err)
	}
	update, err := PrepareUpdate(run, updateRef, dw.Unit{}, UpdateOptions{})
	if err != nil || update.RequestID() == "" || signal.RequestID() != signalID {
		t.Fatalf("prepare lost a command identity: %v", err)
	}
	savedSignal, err := json.Marshal(signal)
	if err != nil {
		t.Fatal(err)
	}
	savedUpdate, err := json.Marshal(update)
	if err != nil {
		t.Fatal(err)
	}
	for _, document := range [][]byte{savedSignal, savedUpdate} {
		if bytes.Contains(document, []byte("first-token")) || bytes.Contains(document, []byte(server.URL)) {
			t.Fatal("prepared JSON persisted connection credentials or a raw endpoint")
		}
	}
	if _, err := signal.Submit(t.Context(), first); err == nil {
		t.Fatal("expected the first signal response to be lost")
	}
	var failedUpdate *UpdateRequestError
	if _, err := update.Submit(t.Context(), first); !errors.As(err, &failedUpdate) || failedUpdate.RequestID != update.RequestID() {
		t.Fatalf("lost update response did not retain the request ID: %v", err)
	}
	var restoredSignal PreparedSignal
	var restoredUpdate PreparedUpdate[int64]
	if err := json.Unmarshal(savedSignal, &restoredSignal); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(savedUpdate, &restoredUpdate); err != nil {
		t.Fatal(err)
	}
	var mismatched PreparedUpdate[int64]
	if err := json.Unmarshal(savedSignal, &mismatched); err == nil {
		t.Fatal("saved signal restored as an update")
	}
	for _, config := range []Config{
		{Endpoint: server.URL, Namespace: strings.ToLower(namespace)},
		{Endpoint: server.URL + "/different", Namespace: namespace},
		{Endpoint: server.URL, Namespace: namespace},
	} {
		other, err := New(config)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := restoredSignal.Submit(t.Context(), other); err == nil {
			t.Fatal("a different destination or a client without a protector sent the prepared command")
		}
	}
	replacement, err := New(Config{Endpoint: server.URL + "/", Namespace: namespace, Token: "replacement-token"})
	if err != nil {
		t.Fatal(err)
	}
	fresh := &countingPreparedProtector{}
	replacement.payloadCodec = payload.Codec{Protector: fresh}
	receipt, err := restoredSignal.Submit(t.Context(), replacement)
	if err != nil || !receipt.Retained || receipt.CommandID != "signal-1" {
		t.Fatalf("unexpected retained signal: %+v, %v", receipt, err)
	}
	handle, err := restoredUpdate.Submit(t.Context(), replacement)
	if err != nil || !handle.Retained || handle.RunID != "successor" || handle.RequestID != update.RequestID() {
		t.Fatalf("unexpected retained update: %+v, %v", handle, err)
	}
	if result, err := handle.Result(t.Context()); err != nil || result != 42 {
		t.Fatalf("wrong retained result: %d, %v", result, err)
	}
	if got := posts.Load(); got != 4 || sealer.seals.Load() != 2 || fresh.seals.Load() != 0 {
		t.Fatalf("submit re-encoded a prepared payload or sent an extra command, posts=%d originalSeals=%d retrySeals=%d",
			got, sealer.seals.Load(), fresh.seals.Load())
	}
}

func TestPreparedSignalVerifiesAndReusesAnExternalReference(t *testing.T) {
	const namespace = "Fixture.Namespace"
	const refID = "ep_01M6AMBC6WGHS4SECC1QCWFC39"
	codec := payload.Codec{Protector: testPayloadProtector{}}
	blob, err := codec.Encode(payload.Context{Namespace: namespace, Boundary: payload.SignalInput}, avro.Array(avro.Map(nil)))
	if err != nil {
		t.Fatal(err)
	}
	digest := fmt.Sprintf("%x", sha256.Sum256([]byte(blob)))
	reference := json.RawMessage(fmt.Sprintf(`{"schema":"durable-workflow.v2.runtime-external-payload-reference.v1",
		"reference_id":%q,"codec":"avro","size_bytes":%d,"sha256":%q}`, refID, len(blob), digest))
	var posts atomic.Int32
	var corrupt atomic.Bool
	var disabled atomic.Bool
	var uploads atomic.Int32
	disabled.Store(true)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method + " " + r.URL.Path {
		case "GET /api/cluster/info":
			const transport = `{
					"schema":"durable-workflow.v2.runtime-external-payload-transport.v1",
					"version":1,
					"reference_schema":"durable-workflow.v2.runtime-external-payload-reference.v1",
					"upload":{"method":"POST","path":"/api/external-payloads/v1","content_type":"application/octet-stream"},
					"fetch":{"method":"GET","path_template":"/api/external-payloads/v1/{referenceId}","content_type":"application/octet-stream"},
					"limits":{"max_payload_bytes":1024,"request_timeout_seconds":5}}`
			_, _ = fmt.Fprintf(w, `{"capabilities":{"command_request_keys":true},
				"namespace":{"name":"fixture.namespace","exists":true,"external_payload_storage":{
					"schema":"durable-workflow.v2.runtime-external-payload-reference.v1","version":1,
					"configured":true,"enabled":%t,"status":"available","transport":%s}},
				"worker_protocol":{"server_capabilities":{"runtime_external_payload_transport":%s}}}`, !disabled.Load(), transport, transport)
		case "POST /api/external-payloads/v1":
			uploads.Add(1)
			body, err := io.ReadAll(r.Body)
			if err != nil || string(body) != blob || r.Header.Get("X-Namespace") != namespace ||
				r.Header.Get("Authorization") != "Bearer upload-token" || r.Header.Get("Content-Type") != "application/octet-stream" ||
				r.Header.Get("X-Durable-Workflow-Payload-Codec") != "avro" ||
				r.Header.Get("X-Durable-Workflow-Payload-Size") != fmt.Sprint(len(blob)) ||
				r.Header.Get("X-Durable-Workflow-Payload-SHA256") != digest {
				t.Errorf("upload changed the prepared frame or omitted request metadata: %v", err)
			}
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusCreated)
			_, _ = fmt.Fprintf(w, `{"schema":"durable-workflow.v2.runtime-external-payload-upload.v1","transport_version":1,"reference":%s}`, reference)
		case "GET /api/external-payloads/v1/" + refID:
			w.Header().Set("Content-Type", "application/octet-stream")
			w.Header().Set("X-Durable-Workflow-Payload-Codec", "avro")
			w.Header().Set("X-Durable-Workflow-Payload-Size", fmt.Sprint(len(blob)))
			w.Header().Set("X-Durable-Workflow-Payload-SHA256", digest)
			body := []byte(blob)
			if corrupt.Load() {
				body[0] ^= 1
			}
			_, _ = w.Write(body)
		case "POST /api/workflows/workflow/runs/run-1/signal/notify":
			posts.Add(1)
			var body struct {
				RequestID string          `json:"request_id"`
				Input     payloadEnvelope `json:"input"`
			}
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.RequestID != "offloaded-key" ||
				body.Input.Blob != "" || body.Input.referenceError != nil || body.Input.reference.ID != refID ||
				body.Input.reference.Digest != digest || body.Input.reference.Size != int64(len(blob)) {
				t.Errorf("submit changed the external reference: %v", err)
				w.WriteHeader(http.StatusConflict)
				return
			}
			_, _ = io.WriteString(w, `{"workflow_id":"workflow","run_id":"run-1","signal_name":"notify","command_id":"signal-1",
				"request_id":"offloaded-key","intent_verified":true}`)
		default:
			t.Errorf("unexpected request: %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()
	client, err := New(Config{Endpoint: server.URL, Namespace: namespace, Token: "upload-token"})
	if err != nil {
		t.Fatal(err)
	}
	client.payloadCodec = codec
	document := PreparedSignal{command: newPreparedCommand(client, "signal", payload.SignalInput,
		"workflow", "run-1", "notify", "offloaded-key", payloadEnvelope{Codec: "avro", Blob: blob})}
	var refusal *Error
	if _, err := document.Offload(t.Context(), client); !errors.As(err, &refusal) || refusal.Code != "external_payload_unavailable" || uploads.Load() != 0 {
		t.Fatalf("disabled storage accepted offload: %v", err)
	}
	disabled.Store(false)
	offloaded, err := document.Offload(t.Context(), client)
	if err != nil || offloaded.RequestID() != document.RequestID() || document.command.Input.Blob != blob || offloaded.command.Input.Blob != "" {
		t.Fatalf("offload changed the original preparation or lost its key: %v", err)
	}
	saved, err := json.Marshal(offloaded)
	if err != nil {
		t.Fatal(err)
	}
	var restored PreparedSignal
	if err := json.Unmarshal(saved, &restored); err != nil {
		t.Fatal(err)
	}
	if _, err := restored.Submit(t.Context(), client); err != nil {
		t.Fatal(err)
	}
	if _, err := restored.Offload(t.Context(), client); err != nil || uploads.Load() != 1 {
		t.Fatalf("restored preparation uploaded again: %v", err)
	}
	corrupt.Store(true)
	if _, err := restored.Submit(t.Context(), client); !errors.As(err, &refusal) || refusal.Code != "external_payload_integrity_mismatch" {
		t.Fatalf("unexpected corrupt external object result: %v", err)
	}
	if count := posts.Load(); count != 1 {
		t.Fatalf("an unverified object reached command submission, posts=%d", count)
	}
}

func TestRestoringPreparedCommandChecksTheInlineFrame(t *testing.T) {
	client, err := New(Config{Endpoint: "https://example.test", Namespace: "Fixture.Namespace"})
	if err != nil {
		t.Fatal(err)
	}
	run, err := SelectRun[dw.Unit](client, "workflow", "run-1")
	if err != nil {
		t.Fatal(err)
	}
	p, err := PrepareSignal(run, dw.Signal[dw.Unit]("notify"), dw.Unit{}, "restore-key")
	if err != nil {
		t.Fatal(err)
	}
	plain, err := base64.StdEncoding.DecodeString(p.command.Input.Blob)
	if err != nil {
		t.Fatal(err)
	}
	p.command.Input.Blob = base64.StdEncoding.EncodeToString(append(plain, 0))
	saved, err := json.Marshal(p)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(saved, &p); err == nil {
		t.Fatal("restored an inline frame with trailing bytes")
	}
}
