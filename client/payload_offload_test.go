package client

import (
	"crypto/sha256"
	"encoding/hex"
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
	"time"

	"go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/payload"
)

type offloadInput struct{ Text string }

// offloadServer is a Native stand-in with a namespace storage policy. It
// stores uploads by content and records each command's request body.
type offloadServer struct {
	t            *testing.T
	threshold    int64
	maxBytes     int64
	requestBytes int64
	configured   bool
	status       string
	uploadReason string

	mu         sync.Mutex
	objects    map[string]string
	bodies     map[string]json.RawMessage
	discovered atomic.Int32
	uploads    atomic.Int32
	queryRef   json.RawMessage
}

func newOffloadServer(t *testing.T) *offloadServer {
	return &offloadServer{
		t: t, threshold: 64, maxBytes: 4096, requestBytes: 2048, configured: true, status: "available",
		objects: map[string]string{}, bodies: map[string]json.RawMessage{},
	}
}

func (s *offloadServer) reference(blob string) (string, json.RawMessage) {
	digest := sha256.Sum256([]byte(blob))
	id := "ep_" + strings.ToUpper(hex.EncodeToString(digest[:13]))[:26]
	id = strings.NewReplacer("I", "J", "L", "K", "O", "P", "U", "V").Replace(id)
	return id, json.RawMessage(fmt.Sprintf(`{"schema":"durable-workflow.v2.runtime-external-payload-reference.v1",`+
		`"reference_id":%q,"codec":"avro","size_bytes":%d,"sha256":%q}`, id, len(blob), hex.EncodeToString(digest[:])))
}

func (s *offloadServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	transport := fmt.Sprintf(`{"schema":"durable-workflow.v2.runtime-external-payload-transport.v1","version":1,
		"reference_schema":"durable-workflow.v2.runtime-external-payload-reference.v1",
		"upload":{"method":"POST","path":"/api/external-payloads/v1","content_type":"application/octet-stream"},
		"fetch":{"method":"GET","path_template":"/api/external-payloads/v1/{referenceId}","content_type":"application/octet-stream"},
		"limits":{"max_payload_bytes":%d,"request_timeout_seconds":5}}`, s.maxBytes)
	body, _ := io.ReadAll(r.Body)
	route := r.Method + " " + r.URL.Path
	switch {
	case route == "GET /api/cluster/info":
		s.discovered.Add(1)
		_, _ = fmt.Fprintf(w, `{"capabilities":{"command_request_keys":true,"signal_with_start":true},
			"limits":{"max_payload_bytes":%d},
			"namespace":{"name":"default","exists":true,"external_payload_storage":{
				"schema":"durable-workflow.v2.runtime-external-payload-reference.v1","version":1,
				"configured":%t,"enabled":true,"status":%q,"threshold_bytes":%d,"transport":%s}},
			"worker_protocol":{"server_capabilities":{"runtime_external_payload_transport":%s}}}`,
			s.requestBytes, s.configured, s.status, s.threshold, transport, transport)
	case route == "POST /api/external-payloads/v1":
		s.uploads.Add(1)
		if s.uploadReason != "" {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = fmt.Fprintf(w, `{"reason":%q,"retryable":true}`, s.uploadReason)
			return
		}
		if r.Header.Get("X-Durable-Workflow-Payload-Size") != fmt.Sprint(len(body)) {
			s.t.Errorf("upload declared %s bytes for %d", r.Header.Get("X-Durable-Workflow-Payload-Size"), len(body))
		}
		id, reference := s.reference(string(body))
		s.mu.Lock()
		s.objects[id] = string(body)
		s.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		_, _ = fmt.Fprintf(w, `{"schema":"durable-workflow.v2.runtime-external-payload-upload.v1","transport_version":1,"reference":%s}`, reference)
	case strings.HasPrefix(route, "GET /api/external-payloads/v1/"):
		s.mu.Lock()
		blob, found := s.objects[strings.TrimPrefix(r.URL.Path, "/api/external-payloads/v1/")]
		s.mu.Unlock()
		if !found {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		digest := sha256.Sum256([]byte(blob))
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("X-Durable-Workflow-Payload-Codec", "avro")
		w.Header().Set("X-Durable-Workflow-Payload-Size", fmt.Sprint(len(blob)))
		w.Header().Set("X-Durable-Workflow-Payload-SHA256", hex.EncodeToString(digest[:]))
		_, _ = io.WriteString(w, blob)
	default:
		s.mu.Lock()
		s.bodies[route] = body
		s.mu.Unlock()
		switch {
		case route == "POST /api/workflows":
			_, _ = io.WriteString(w, `{"workflow_id":"wf","run_id":"run-1"}`)
		case strings.HasSuffix(route, "/signal-with-start/notify"):
			var request struct {
				RequestID string `json:"request_id"`
			}
			_ = json.Unmarshal(body, &request)
			_, _ = fmt.Fprintf(w, `{"workflow_id":"wf","run_id":"run-1","signal_name":"notify","command_id":"c-1",
				"request_id":%q,"intent_verified":true,"start_outcome":"started_new"}`, request.RequestID)
		case strings.HasSuffix(route, "/signal/notify"):
			var request struct {
				RequestID string `json:"request_id"`
			}
			_ = json.Unmarshal(body, &request)
			_, _ = fmt.Fprintf(w, `{"command_id":"c-1","workflow_id":"wf","run_id":"run-1","signal_name":"notify",
				"request_id":%q,"intent_verified":true}`, request.RequestID)
		case strings.HasSuffix(route, "/query/look"):
			result := `{"codec":"avro","blob":"` + mustBlob(s.t, offloadInput{Text: "small"}) + `"}`
			if s.queryRef != nil {
				result = `{"codec":"avro","external_payload":` + string(s.queryRef) + `}`
			}
			_, _ = fmt.Fprintf(w, `{"workflow_id":"wf","run_id":"run-1","query_name":"look","result_envelope":%s}`, result)
		case strings.HasSuffix(route, "/update/change"):
			_, _ = io.WriteString(w, `{"workflow_id":"wf","run_id":"run-1","update_id":"u-1","update_name":"change","update_status":"accepted"}`)
		default:
			s.t.Errorf("unexpected request %s", route)
			w.WriteHeader(http.StatusNotFound)
		}
	}
}

func mustBlob(t *testing.T, value any) string {
	t.Helper()
	encoded, err := avro.ValueOf(value)
	if err != nil {
		t.Fatal(err)
	}
	blob, err := (payload.Codec{}).Encode(payload.Context{}, encoded)
	if err != nil {
		t.Fatal(err)
	}
	return blob
}

// envelopes reads the payload envelopes of a recorded command body.
func (s *offloadServer) envelopes(route string, fields ...string) []map[string]json.RawMessage {
	s.t.Helper()
	s.mu.Lock()
	body := s.bodies[route]
	s.mu.Unlock()
	if body == nil {
		s.t.Fatalf("no %s request was sent", route)
	}
	var decoded map[string]json.RawMessage
	if err := json.Unmarshal(body, &decoded); err != nil {
		s.t.Fatal(err)
	}
	var out []map[string]json.RawMessage
	for _, field := range fields {
		var envelope map[string]json.RawMessage
		if err := json.Unmarshal(decoded[field], &envelope); err != nil {
			s.t.Fatal(err)
		}
		out = append(out, envelope)
	}
	return out
}

func (s *offloadServer) client(t *testing.T) (*Client, *httptest.Server) {
	t.Helper()
	server := httptest.NewServer(s)
	t.Cleanup(server.Close)
	c, err := New(Config{Endpoint: server.URL, Token: "token"})
	if err != nil {
		t.Fatal(err)
	}
	return c, server
}

var (
	offloadWorkflow = durableworkflow.Workflow[offloadInput, string]("fixture.offload")
	offloadSignal   = durableworkflow.Signal[offloadInput]("notify")
	offloadQuery    = durableworkflow.Query[offloadInput, offloadInput]("look")
	offloadUpdate   = durableworkflow.Update[offloadInput, string]("change")
)

func large(n int) offloadInput { return offloadInput{Text: strings.Repeat("x", n)} }

func TestOffloadStoresInputsAboveTheThreshold(t *testing.T) {
	server := newOffloadServer(t)
	c, _ := server.client(t)
	big := large(500)
	if _, err := Start(t.Context(), c, offloadWorkflow, StartOptions{WorkflowID: "wf", TaskQueue: "q"}, big); err != nil {
		t.Fatal(err)
	}
	input := server.envelopes("POST /api/workflows", "input")[0]
	if len(input) != 2 || string(input["codec"]) != `"avro"` || input["blob"] != nil {
		t.Fatalf("start input = %s, want a two-field reference envelope", input)
	}
	want := mustBlob(t, []any{big})
	_, reference := server.reference(want)
	if string(input["external_payload"]) != string(reference) {
		t.Fatalf("start reference = %s, want %s", input["external_payload"], reference)
	}

	// An input exactly at the threshold stays inline.
	exact := large(0)
	for len(mustBlob(t, []any{exact})) < int(server.threshold) {
		exact.Text += "x"
	}
	if got := len(mustBlob(t, []any{exact})); got != int(server.threshold) {
		t.Fatalf("fixture blob is %d bytes, want %d", got, server.threshold)
	}
	if _, err := Start(t.Context(), c, offloadWorkflow, StartOptions{WorkflowID: "wf", TaskQueue: "q"}, exact); err != nil {
		t.Fatal(err)
	}
	if input := server.envelopes("POST /api/workflows", "input")[0]; input["blob"] == nil || server.uploads.Load() != 1 {
		t.Fatalf("an input at the threshold was offloaded: %s", input)
	}
	if server.discovered.Load() != 1 {
		t.Fatalf("the policy was read %d times within a minute", server.discovered.Load())
	}
}

func TestOffloadCoversEveryClientInput(t *testing.T) {
	server := newOffloadServer(t)
	c, _ := server.client(t)
	handle, err := SelectRun[string](c, "wf", "run-1")
	if err != nil {
		t.Fatal(err)
	}
	big := large(300)
	if err := Signal(t.Context(), handle, offloadSignal, big); err != nil {
		t.Fatal(err)
	}
	if _, err := SignalWithRequestID(t.Context(), handle, offloadSignal, big, "keyed-1"); err != nil {
		t.Fatal(err)
	}
	if _, err := Query(t.Context(), handle, offloadQuery, big); err != nil {
		t.Fatal(err)
	}
	if _, err := StartUpdate(t.Context(), handle, offloadUpdate, big, UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := SignalWithStart(t.Context(), c, offloadWorkflow, SignalWithStartOptions{
		StartOptions: StartOptions{WorkflowID: "wf", TaskQueue: "q"},
	}, large(310), offloadSignal, big); err != nil {
		t.Fatal(err)
	}
	for route, fields := range map[string][]string{
		"POST /api/workflows/wf/runs/run-1/signal/notify": {"input"},
		"POST /api/workflows/wf/runs/run-1/query/look":    {"input"},
		"POST /api/workflows/wf/runs/run-1/update/change": {"input"},
		"POST /api/workflows/wf/signal-with-start/notify": {"input", "signal_input"},
	} {
		for index, envelope := range server.envelopes(route, fields...) {
			if envelope["external_payload"] == nil || envelope["blob"] != nil {
				t.Errorf("%s %s = %s, want a reference", route, fields[index], envelope)
			}
		}
	}
	// The signal input is the same bytes each time; content addressing
	// gives it one object.
	if got := len(server.objects); got != 2 {
		t.Fatalf("stored %d objects, want the signal input and the start input", got)
	}
}

func TestOffloadMovesTheLargestInputsUntilTheBodyFits(t *testing.T) {
	server := newOffloadServer(t)
	server.threshold, server.requestBytes = 4000, 1500
	c, _ := server.client(t)
	// Each input is under the threshold, but together they exceed the
	// request limit. Only the larger one needs to move.
	if _, _, err := SignalWithStart(t.Context(), c, offloadWorkflow, SignalWithStartOptions{
		StartOptions: StartOptions{WorkflowID: "wf", TaskQueue: "q"},
	}, large(700), offloadSignal, large(600)); err != nil {
		t.Fatal(err)
	}
	envelopes := server.envelopes("POST /api/workflows/wf/signal-with-start/notify", "input", "signal_input")
	if envelopes[0]["external_payload"] == nil || envelopes[1]["blob"] == nil || server.uploads.Load() != 1 {
		t.Fatalf("aggregate plan = start %s, signal %s", envelopes[0], envelopes[1])
	}
}

func TestOffloadRefusesWithoutSendingTheCommand(t *testing.T) {
	for name, test := range map[string]struct {
		setup func(*offloadServer)
		input offloadInput
		code  string
	}{
		"an input above the storage maximum": {func(s *offloadServer) { s.maxBytes = 256 }, large(500), "external_payload_oversized"},
		"a body that cannot fit":             {func(s *offloadServer) { s.requestBytes = 32 }, large(10), "payload_too_large"},
		"configured storage that is unavailable": {func(s *offloadServer) { s.status = "driver_unavailable" },
			large(500), "external_payload_unavailable"},
		"unconfigured storage and a body over the limit": {func(s *offloadServer) { s.configured, s.status = false, "unconfigured" },
			large(3000), "external_payload_unavailable"},
		"an upload refusal": {func(s *offloadServer) { s.uploadReason = "external_payload_namespace_bytes_exhausted" },
			large(500), "external_payload_namespace_bytes_exhausted"},
	} {
		t.Run(name, func(t *testing.T) {
			server := newOffloadServer(t)
			test.setup(server)
			c, _ := server.client(t)
			_, err := Start(t.Context(), c, offloadWorkflow, StartOptions{WorkflowID: "wf", TaskQueue: "q"}, test.input)
			var refusal *Error
			if !errors.As(err, &refusal) || refusal.Code != test.code {
				t.Fatalf("start = %v, want %s", err, test.code)
			}
			server.mu.Lock()
			defer server.mu.Unlock()
			if len(server.bodies) != 0 {
				t.Fatal("the command was sent")
			}
		})
	}
}

func TestOffloadKeepsAFittingBodyInlineWithoutConfiguredStorage(t *testing.T) {
	server := newOffloadServer(t)
	server.configured, server.status = false, "unconfigured"
	c, _ := server.client(t)
	if _, err := Start(t.Context(), c, offloadWorkflow, StartOptions{WorkflowID: "wf", TaskQueue: "q"}, large(500)); err != nil {
		t.Fatal(err)
	}
	if input := server.envelopes("POST /api/workflows", "input")[0]; input["blob"] == nil || server.uploads.Load() != 0 {
		t.Fatalf("unconfigured storage offloaded: %s", input)
	}
}

// A start doesn't depend on the answer about the storage, unless its input is
// too large for an ordinary request.
func TestAnUnreadablePolicyKeepsAFittingBodyInline(t *testing.T) {
	var starts atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/cluster/info" {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		starts.Add(1)
		_, _ = io.WriteString(w, `{"workflow_id":"wf","run_id":"run-1"}`)
	}))
	defer server.Close()
	c, err := New(Config{Endpoint: server.URL, Token: "token"})
	if err != nil {
		t.Fatal(err)
	}
	options := StartOptions{WorkflowID: "wf", TaskQueue: "q"}
	if _, err := Start(t.Context(), c, offloadWorkflow, options, large(500)); err != nil || starts.Load() != 1 {
		t.Fatalf("start = %v after %d requests", err, starts.Load())
	}
	var refusal *Error
	if _, err := Start(t.Context(), c, offloadWorkflow, options, large(3<<20)); !errors.As(err, &refusal) || refusal.StatusCode != http.StatusForbidden || starts.Load() != 1 {
		t.Fatalf("start above the limit = %v after %d requests", err, starts.Load())
	}
}

func TestOffloadRereadsThePolicyAfterAMinute(t *testing.T) {
	server := newOffloadServer(t)
	c, _ := server.client(t)
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	c.payloadPolicies.now = func() time.Time { return now }
	start := func() {
		if _, err := Start(t.Context(), c, offloadWorkflow, StartOptions{WorkflowID: "wf", TaskQueue: "q"}, large(500)); err != nil {
			t.Fatal(err)
		}
	}
	start()
	now = now.Add(59 * time.Second)
	start()
	if server.discovered.Load() != 1 {
		t.Fatalf("policy read %d times within a minute", server.discovered.Load())
	}
	now = now.Add(2 * time.Second)
	start()
	if server.discovered.Load() != 2 {
		t.Fatalf("policy read %d times after a minute, want 2", server.discovered.Load())
	}
}

func TestQueryReadsAReferencedResult(t *testing.T) {
	server := newOffloadServer(t)
	c, _ := server.client(t)
	want := large(900)
	blob := mustBlob(t, want)
	id, reference := server.reference(blob)
	server.objects[id] = blob
	server.queryRef = reference
	handle, err := SelectRun[string](c, "wf", "run-1")
	if err != nil {
		t.Fatal(err)
	}
	got, err := Query(t.Context(), handle, offloadQuery, offloadInput{})
	if err != nil || got != want {
		t.Fatalf("query = %d bytes, %v", len(got.Text), err)
	}
	changed := []byte(blob)
	changed[10] ^= 1
	server.objects[id] = string(changed)
	var refusal *Error
	if _, err := Query(t.Context(), handle, offloadQuery, offloadInput{}); !errors.As(err, &refusal) || refusal.Code != "external_payload_integrity_mismatch" {
		t.Fatalf("query with a changed object = %v", err)
	}
}
