package transport

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/internal/avrojson"
)

var allIngressMembers = []string{
	AvroJSONSignalInput, AvroJSONSelectedRunSignalInput, AvroJSONSignalWithStartInput, AvroJSONUpdateInput,
	AvroJSONMessageStreamInput, AvroJSONActivityWorkerInput, AvroJSONWorkflowWorkerInput,
}

type recorded struct {
	method, path string
	body         []byte
}

// avroJSONServer records each request body and answers discovery with the
// advertised members.
type avroJSONServer struct {
	t        *testing.T
	mu       sync.Mutex
	members  []string
	limits   map[string]any
	requests []recorded
	// refuse answers a request instead of the default receipt.
	refuse func(path string, body []byte) (int, string)
	answer string
	// hold delays the answer to a discovery read.
	hold chan struct{}
	// down answers each discovery read with 503.
	down bool
}

func newAvroJSONServer(t *testing.T, members ...string) (*avroJSONServer, *HTTP) {
	t.Helper()
	fake := &avroJSONServer{t: t, members: members, answer: `{"ok":true}`}
	server := httptest.NewServer(fake)
	t.Cleanup(server.Close)
	client, err := New(Config{Endpoint: server.URL, AvroJSON: true})
	if err != nil {
		t.Fatal(err)
	}
	return fake, client
}

// age sets when discovery was last read; zero means never.
func (s *avroJSONState) age(read time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.read = read
}

func (s *avroJSONServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	s.mu.Lock()
	s.requests = append(s.requests, recorded{method: r.Method, path: r.URL.Path, body: body})
	members, limits, refuse, answer, hold, down := s.members, s.limits, s.refuse, s.answer, s.hold, s.down
	s.mu.Unlock()
	if r.URL.Path == discoveryPath {
		if hold != nil {
			<-hold
		}
		if down {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		capabilities := map[string]any{"command_request_keys": true, "avro_json_other_v1": map[string]any{"supported": true, "version": 2}}
		for _, member := range members {
			capabilities[member] = map[string]any{"supported": true, "version": 1}
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"capabilities": capabilities, "limits": limits})
		return
	}
	if refuse != nil {
		if status, refusal := refuse(r.URL.Path, body); status != 0 {
			w.WriteHeader(status)
			_, _ = io.WriteString(w, refusal)
			return
		}
	}
	_, _ = io.WriteString(w, answer)
}

func (s *avroJSONServer) sent(path string) []recorded {
	s.mu.Lock()
	defer s.mu.Unlock()
	var found []recorded
	for _, request := range s.requests {
		if request.path == path {
			found = append(found, request)
		}
	}
	return found
}

func (s *avroJSONServer) discoveryReads() int { return len(s.sent(discoveryPath)) }

func testBlob(t *testing.T, value avro.Value) string {
	t.Helper()
	blob, err := avro.EncodeBlob(value)
	if err != nil {
		t.Fatal(err)
	}
	return blob
}

func binaryEnvelope(blob string) map[string]any {
	return map[string]any{"codec": "avro", "blob": blob}
}

// member reads a decoded JSON value at a dotted path; numbers index arrays.
func member(t *testing.T, body []byte, path ...any) any {
	t.Helper()
	var value any
	if err := json.Unmarshal(body, &value); err != nil {
		t.Fatalf("invalid request body %s: %v", body, err)
	}
	for _, step := range path {
		switch key := step.(type) {
		case string:
			object, _ := value.(map[string]any)
			value = object[key]
		case int:
			items, _ := value.([]any)
			if key >= len(items) {
				return nil
			}
			value = items[key]
		}
	}
	return value
}

func codecAt(t *testing.T, body []byte, path ...any) string {
	t.Helper()
	envelope, _ := member(t, body, path...).(map[string]any)
	codec, _ := envelope["codec"].(string)
	return codec
}

// assertAvroJSONOf checks an Avro JSON envelope that reads back to blob.
func assertAvroJSONOf(t *testing.T, body []byte, blob string, path ...any) {
	t.Helper()
	envelope, _ := member(t, body, path...).(map[string]any)
	if envelope["codec"] != avrojson.Codec || len(envelope) != 2 {
		t.Fatalf("member %v = %v; want an Avro JSON envelope", path, envelope)
	}
	datum, err := json.Marshal(envelope["value"])
	if err != nil {
		t.Fatal(err)
	}
	if converted, err := avrojson.Transcode(datum, 0); err != nil || converted != blob {
		t.Fatalf("member %v reads back as %q, %v; want %q", path, converted, err, blob)
	}
}

func post(t *testing.T, client *HTTP, path string, body any) error {
	t.Helper()
	var output json.RawMessage
	return client.Request(t.Context(), "test", http.MethodPost, path, "", "", body, &output)
}

func TestAvroJSONRouteTable(t *testing.T) {
	blob := testBlob(t, avro.Array(avro.Map(map[string]avro.Value{"b": avro.Long(1), "a": avro.Null()})))
	envelope := binaryEnvelope(blob)
	commands := []any{
		map[string]any{"type": "complete_workflow", "result": envelope},
		map[string]any{"type": "schedule_activity", "arguments": envelope},
		map[string]any{"type": "start_child_workflow", "arguments": envelope},
		map[string]any{"type": "continue_as_new", "arguments": envelope},
		map[string]any{"type": "complete_update", "result": envelope},
		map[string]any{"type": "record_side_effect", "result": envelope},
		map[string]any{"type": "record_local_activity", "arguments": envelope, "result": envelope},
		map[string]any{"type": "start_service_operation", "request_payload": envelope},
		map[string]any{"type": "upsert_memo", "entries": envelope},
		map[string]any{"type": "signal_external_workflow", "arguments": envelope},
		// A payload-named member of a command type without one stays binary.
		map[string]any{"type": "start_timer", "result": envelope},
	}
	commandPaths := [][]any{
		{0, "result"}, {1, "arguments"}, {2, "arguments"}, {3, "arguments"}, {4, "result"}, {5, "result"},
		{6, "arguments"}, {6, "result"}, {7, "request_payload"}, {8, "entries"}, {9, "arguments"},
	}
	for _, test := range []struct {
		name    string
		path    string
		body    map[string]any
		member  string
		convert [][]any
		binary  [][]any
	}{
		{name: "keyed signal", path: "/api/workflows/w/signal/s", member: AvroJSONSignalInput,
			body: map[string]any{"request_id": "r", "input": envelope}, convert: [][]any{{"input"}}},
		{name: "keyed selected-run signal", path: "/api/workflows/w/runs/r/signal/s", member: AvroJSONSelectedRunSignalInput,
			body: map[string]any{"request_id": "r", "input": envelope}, convert: [][]any{{"input"}}},
		{name: "signal-with-start", path: "/api/workflows/w/signal-with-start/s", member: AvroJSONSignalWithStartInput,
			body:    map[string]any{"request_id": "r", "input": envelope, "signal_input": envelope},
			convert: [][]any{{"signal_input"}}, binary: [][]any{{"input"}}},
		{name: "keyed update", path: "/api/workflows/w/update/u", member: AvroJSONUpdateInput,
			body: map[string]any{"request_id": "r", "input": envelope}, convert: [][]any{{"input"}}},
		{name: "keyed selected-run update", path: "/api/workflows/w/runs/r/update/u", member: AvroJSONUpdateInput,
			body: map[string]any{"request_id": "r", "input": envelope}, convert: [][]any{{"input"}}},
		{name: "stream append", path: "/api/workflows/w/message-streams/s/messages", member: AvroJSONMessageStreamInput,
			body: map[string]any{"message_id": "m", "input": envelope}, convert: [][]any{{"input"}}},
		{name: "activity complete", path: "/api/worker/activity-tasks/t/complete", member: AvroJSONActivityWorkerInput,
			body: map[string]any{"lease_owner": "w", "result": envelope}, convert: [][]any{{"result"}}},
		{name: "activity fail", path: "/api/worker/activity-tasks/t/fail", member: AvroJSONActivityWorkerInput,
			body: map[string]any{"failure": map[string]any{"type": "x", "details": envelope}}, convert: [][]any{{"failure", "details"}}},
		{name: "activity heartbeat", path: "/api/worker/activity-tasks/t/heartbeat", member: AvroJSONActivityWorkerInput,
			body: map[string]any{"details": envelope}, convert: [][]any{{"details"}}},
		{name: "workflow-task completion", path: "/api/worker/workflow-tasks/t/complete", member: AvroJSONWorkflowWorkerInput,
			body: map[string]any{"commands": commands}, convert: prefixed("commands", commandPaths), binary: [][]any{{"commands", 10, "result"}}},
		{name: "cancellation-scope checkpoint", path: "/api/worker/workflow-tasks/t/cancellation-scopes/checkpoint", member: AvroJSONWorkflowWorkerInput,
			body: map[string]any{"commands": commands[:2]}, convert: [][]any{{"commands", 0, "result"}, {"commands", 1, "arguments"}}},
		{name: "activity continuation", path: "/api/worker/activity-tasks/t/continuation/complete", member: AvroJSONWorkflowWorkerInput,
			body:    map[string]any{"result": envelope, "continuation": map[string]any{"commands": commands[:1]}},
			convert: [][]any{{"result"}, {"continuation", "commands", 0, "result"}}},
		{name: "query completion", path: "/api/worker/query-tasks/t/complete", member: AvroJSONWorkflowWorkerInput,
			body: map[string]any{"result": envelope, "result_envelope": envelope}, convert: [][]any{{"result_envelope"}}, binary: [][]any{{"result"}}},
	} {
		t.Run(test.name, func(t *testing.T) {
			for _, advertised := range []bool{true, false} {
				var members []string
				for _, member := range allIngressMembers {
					if member != test.member || advertised {
						members = append(members, member)
					}
				}
				fake, client := newAvroJSONServer(t, members...)
				if err := post(t, client, test.path, test.body); err != nil {
					t.Fatal(err)
				}
				sent := fake.sent(test.path)
				if len(sent) != 1 {
					t.Fatalf("sent %d requests", len(sent))
				}
				for _, path := range test.convert {
					if advertised {
						assertAvroJSONOf(t, sent[0].body, blob, path...)
					} else if codecAt(t, sent[0].body, path...) != "avro" {
						t.Fatalf("member %v left binary without %s: %s", path, test.member, sent[0].body)
					}
				}
				for _, path := range test.binary {
					if codecAt(t, sent[0].body, path...) != "avro" {
						t.Fatalf("member %v must stay binary: %s", path, sent[0].body)
					}
				}
			}
		})
	}
}

func prefixed(head string, paths [][]any) [][]any {
	out := make([][]any, len(paths))
	for i, path := range paths {
		out[i] = append([]any{head}, path...)
	}
	return out
}

func TestAvroJSONLeavesUnconvertibleRequestsBinary(t *testing.T) {
	blob := testBlob(t, avro.Array(avro.String("x")))
	protected := "wwELpww/1sMRygA="
	for _, test := range []struct {
		name string
		path string
		body map[string]any
	}{
		{"unkeyed signal", "/api/workflows/w/runs/r/signal/s", map[string]any{"input": binaryEnvelope(blob)}},
		{"empty request ID", "/api/workflows/w/signal/s", map[string]any{"request_id": "", "input": binaryEnvelope(blob)}},
		{"unkeyed update", "/api/workflows/w/update/u", map[string]any{"input": binaryEnvelope(blob)}},
		{"unkeyed stream append", "/api/workflows/w/message-streams/s/messages", map[string]any{"input": binaryEnvelope(blob)}},
		{"start", "/api/workflows", map[string]any{"request_id": "r", "input": binaryEnvelope(blob)}},
		{"query", "/api/workflows/w/query/q", map[string]any{"request_id": "r", "input": binaryEnvelope(blob)}},
		{"schedule", "/api/schedules", map[string]any{"request_id": "r", "input": binaryEnvelope(blob)}},
		{"run-scoped stream", "/api/workflows/w/runs/r/message-streams/s/messages", map[string]any{"message_id": "m", "input": binaryEnvelope(blob)}},
		{"protected frame", "/api/workflows/w/signal/s", map[string]any{"request_id": "r", "input": binaryEnvelope(protected)}},
		{"external reference", "/api/workflows/w/signal/s", map[string]any{"request_id": "r", "input": map[string]any{"codec": "avro", "external_payload": map[string]any{"reference_id": "x"}}}},
		{"bare blob", "/api/worker/activity-tasks/t/complete", map[string]any{"result": blob}},
		{"plain heartbeat details", "/api/worker/activity-tasks/t/heartbeat", map[string]any{"details": map[string]any{"progress": 1}}},
		{"extra envelope member", "/api/worker/activity-tasks/t/complete", map[string]any{"result": map[string]any{"codec": "avro", "blob": blob, "x": 1}}},
		{"truncated frame", "/api/worker/activity-tasks/t/complete", map[string]any{"result": binaryEnvelope(blob[:len(blob)-4])}},
	} {
		t.Run(test.name, func(t *testing.T) {
			fake, client := newAvroJSONServer(t, allIngressMembers...)
			if err := post(t, client, test.path, test.body); err != nil {
				t.Fatal(err)
			}
			sent := fake.sent(test.path)
			original, err := json.Marshal(test.body)
			if err != nil {
				t.Fatal(err)
			}
			if len(sent) != 1 || !bytes.Equal(sent[0].body, original) || bytes.Contains(sent[0].body, []byte(avrojson.Codec)) {
				t.Fatalf("sent %q; want the binary body %s", sent, original)
			}
		})
	}
}

func TestAvroJSONNeedsTheOptIn(t *testing.T) {
	fake := &avroJSONServer{t: t, members: allIngressMembers}
	fake.answer = `{"result":{"codec":"avro-json","value":{"value":null}}}`
	server := httptest.NewServer(fake)
	defer server.Close()
	client, err := New(Config{Endpoint: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	blob := testBlob(t, avro.Array())
	var output json.RawMessage
	if err := client.Request(t.Context(), "test", http.MethodPost, "/api/workflows/w/signal/s", "", "",
		map[string]any{"request_id": "r", "input": binaryEnvelope(blob)}, &output); err != nil {
		t.Fatal(err)
	}
	sent := fake.sent("/api/workflows/w/signal/s")
	if len(sent) != 1 || bytes.Contains(sent[0].body, []byte(avrojson.Codec)) || fake.discoveryReads() != 0 || client.AvroJSON() {
		t.Fatalf("a client without the opt-in sent %q after %d discovery reads", sent, fake.discoveryReads())
	}
	// Answers reach the caller unchanged.
	if string(output) != fake.answer {
		t.Fatalf("answer = %s", output)
	}
}

func TestAvroJSONDiscoveryIsCachedAndRefreshed(t *testing.T) {
	fake, client := newAvroJSONServer(t, AvroJSONSignalInput)
	body := map[string]any{"request_id": "r", "input": binaryEnvelope(testBlob(t, avro.Array()))}
	for range 3 {
		if err := post(t, client, "/api/workflows/w/signal/s", body); err != nil {
			t.Fatal(err)
		}
	}
	if reads := fake.discoveryReads(); reads != 1 {
		t.Fatalf("discovery read %d times; want once", reads)
	}
	// A request with nothing to convert reads no discovery.
	fake2, client2 := newAvroJSONServer(t, AvroJSONSignalInput)
	if err := post(t, client2, "/api/workflows/w/runs/r/signal/s", map[string]any{"input": binaryEnvelope(testBlob(t, avro.Array()))}); err != nil {
		t.Fatal(err)
	}
	if fake2.discoveryReads() != 0 {
		t.Fatal("an unkeyed signal read discovery")
	}
	// Once the members are old, they are read again beside the request, which
	// goes out with what is known.
	hold := make(chan struct{})
	fake.mu.Lock()
	fake.members, fake.hold = nil, hold
	fake.mu.Unlock()
	client.avroJSON.age(time.Now().Add(-avroJSONDiscoveryTTL))
	last := func() string {
		if err := post(t, client, "/api/workflows/w/signal/s", body); err != nil {
			t.Fatal(err)
		}
		sent := fake.sent("/api/workflows/w/signal/s")
		return codecAt(t, sent[len(sent)-1].body, "input")
	}
	before := len(fake.sent("/api/workflows/w/signal/s"))
	var requests sync.WaitGroup
	for range 8 {
		requests.Go(func() {
			if err := post(t, client, "/api/workflows/w/signal/s", body); err != nil {
				t.Error(err)
			}
		})
	}
	requests.Wait()
	for _, request := range fake.sent("/api/workflows/w/signal/s")[before:] {
		if codec := codecAt(t, request.body, "input"); codec != avrojson.Codec {
			t.Fatalf("a request beside the read was sent as %s", codec)
		}
	}
	close(hold)
	for deadline := time.Now().Add(10 * time.Second); last() != "avro"; time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the new members never counted")
		}
	}
	if reads := fake.discoveryReads(); reads != 2 {
		t.Fatalf("discovery read %d times; want twice", reads)
	}
}

func TestAvroJSONDiscoveryOutageHoldsUpNoRequest(t *testing.T) {
	fake, client := newAvroJSONServer(t, AvroJSONSignalInput)
	body := map[string]any{"request_id": "r", "input": binaryEnvelope(testBlob(t, avro.Array()))}
	if err := post(t, client, "/api/workflows/w/signal/s", body); err != nil {
		t.Fatal(err)
	}
	fake.mu.Lock()
	fake.down = true
	fake.mu.Unlock()
	client.avroJSON.age(time.Now().Add(-avroJSONDiscoveryTTL))
	for deadline := time.Now().Add(10 * time.Second); fake.discoveryReads() < 2; time.Sleep(time.Millisecond) {
		if err := post(t, client, "/api/workflows/w/signal/s", body); err != nil {
			t.Fatal(err)
		}
		if time.Now().After(deadline) {
			t.Fatal("the members were never read again")
		}
	}
	// What is known still counts, and the next read waits for a minute.
	for range 20 {
		time.Sleep(5 * time.Millisecond)
		if err := post(t, client, "/api/workflows/w/signal/s", body); err != nil {
			t.Fatal(err)
		}
	}
	for _, request := range fake.sent("/api/workflows/w/signal/s") {
		if codec := codecAt(t, request.body, "input"); codec != avrojson.Codec {
			t.Fatalf("a request in the outage was sent as %s", codec)
		}
	}
	if reads := fake.discoveryReads(); reads != 2 {
		t.Fatalf("discovery read %d times; want twice", reads)
	}
}

func TestAvroJSONUsesADiscoveryReadMadeForAnotherOperation(t *testing.T) {
	fake, client := newAvroJSONServer(t, AvroJSONSignalInput)
	var discovery json.RawMessage
	if err := client.Request(t.Context(), "discover", http.MethodGet, discoveryPath, "", "", nil, &discovery); err != nil {
		t.Fatal(err)
	}
	if err := post(t, client, "/api/workflows/w/signal/s", map[string]any{"request_id": "r", "input": binaryEnvelope(testBlob(t, avro.Array()))}); err != nil {
		t.Fatal(err)
	}
	sent := fake.sent("/api/workflows/w/signal/s")
	if fake.discoveryReads() != 1 || codecAt(t, sent[0].body, "input") != avrojson.Codec {
		t.Fatalf("%d discovery reads, body %s", fake.discoveryReads(), sent[0].body)
	}
}

func TestAvroJSONDescriptorMustBeVersionOne(t *testing.T) {
	for raw, want := range map[string]bool{
		`{"supported":true,"version":1}`:                 true,
		`{"version":1,"supported":true,"extra":"field"}`: true,
		`{"supported":true,"version":2}`:                 false,
		`{"supported":true,"version":1.0}`:               false,
		`{"supported":"true","version":1}`:               false,
		`{"supported":false,"version":1}`:                false,
		`true`:                                           false,
		`null`:                                           false,
		``:                                               false,
	} {
		if got := AvroJSONAdvertised(json.RawMessage(raw)); got != want {
			t.Errorf("AvroJSONAdvertised(%s) = %t, want %t", raw, got, want)
		}
	}
}

func TestAvroJSONKeepsBinaryOverThePayloadLimit(t *testing.T) {
	small := testBlob(t, avro.Array(avro.Long(1)))
	large := testBlob(t, avro.Array(avro.Bytes(bytes.Repeat([]byte{0x80}, 200))))
	fake, client := newAvroJSONServer(t, AvroJSONActivityWorkerInput, AvroJSONWorkflowWorkerInput)
	fake.limits = map[string]any{"max_payload_bytes": 400, "max_workflow_task_completion_bytes": 300}
	// The large datum is longer than the payload limit and stays binary.
	if err := post(t, client, "/api/worker/activity-tasks/t/complete", map[string]any{"result": binaryEnvelope(large)}); err != nil {
		t.Fatal(err)
	}
	if err := post(t, client, "/api/worker/activity-tasks/t/complete", map[string]any{"result": binaryEnvelope(small)}); err != nil {
		t.Fatal(err)
	}
	sent := fake.sent("/api/worker/activity-tasks/t/complete")
	if codecAt(t, sent[0].body, "result") != "avro" || codecAt(t, sent[1].body, "result") != avrojson.Codec {
		t.Fatalf("payload limit: %s / %s", sent[0].body, sent[1].body)
	}
	// A completion that would outgrow the completion limit stays binary.
	commands := []any{}
	for range 3 {
		commands = append(commands, map[string]any{"type": "complete_update", "result": binaryEnvelope(small)})
	}
	if err := post(t, client, "/api/worker/workflow-tasks/t/complete", map[string]any{"commands": commands}); err != nil {
		t.Fatal(err)
	}
	completion := fake.sent("/api/worker/workflow-tasks/t/complete")
	if bytes.Contains(completion[0].body, []byte(avrojson.Codec)) {
		t.Fatalf("an oversized completion was converted: %d bytes", len(completion[0].body))
	}
	// Within a completion that fits, a payload over the payload limit stays
	// binary while the others are converted.
	fake.mu.Lock()
	fake.limits = map[string]any{"max_payload_bytes": 400, "max_workflow_task_completion_bytes": 10000}
	fake.mu.Unlock()
	client.avroJSON.age(time.Time{})
	mixed := []any{
		map[string]any{"type": "complete_update", "result": binaryEnvelope(large)},
		map[string]any{"type": "complete_update", "result": binaryEnvelope(small)},
	}
	if err := post(t, client, "/api/worker/workflow-tasks/t/complete", map[string]any{"commands": mixed}); err != nil {
		t.Fatal(err)
	}
	completion = fake.sent("/api/worker/workflow-tasks/t/complete")
	if body := completion[1].body; codecAt(t, body, "commands", 0, "result") != "avro" || codecAt(t, body, "commands", 1, "result") != avrojson.Codec {
		t.Fatalf("mixed completion = %s", body)
	}
}

func TestAvroJSONRefusalIsResentOnceAsBinary(t *testing.T) {
	blob := testBlob(t, avro.Array(avro.String("x")))
	for _, test := range []struct {
		name    string
		path    string
		member  string
		body    map[string]any
		refusal string
	}{
		{"reason", "/api/worker/activity-tasks/t/heartbeat", AvroJSONActivityWorkerInput,
			map[string]any{"lease_owner": "w", "details": binaryEnvelope(blob)},
			`{"reason":"unsupported_payload_codec","message":"Avro JSON is not admitted."}`},
		{"validation message", "/api/workflows/w/signal/s", AvroJSONSignalInput,
			map[string]any{"request_id": "r", "input": binaryEnvelope(blob)},
			`{"reason":"validation_failed","message":"unsupported_payload_codec: the input codec is not admitted."}`},
		{"validation errors", "/api/worker/workflow-tasks/t/complete", AvroJSONWorkflowWorkerInput,
			map[string]any{"lease_owner": "w", "commands": []any{map[string]any{"type": "complete_workflow", "result": binaryEnvelope(blob)}}},
			`{"reason":"validation_failed","message":"The given data was invalid.","errors":{"commands.0.result.codec":["unsupported_payload_codec: avro-json"]}}`},
		{"validation_errors list", "/api/worker/query-tasks/t/complete", AvroJSONWorkflowWorkerInput,
			map[string]any{"lease_owner": "w", "result_envelope": binaryEnvelope(blob)},
			`{"reason":"validation_failed","validation_errors":{"result_envelope":"unsupported_payload_codec"}}`},
	} {
		t.Run(test.name, func(t *testing.T) {
			fake, client := newAvroJSONServer(t, allIngressMembers...)
			fake.refuse = func(_ string, body []byte) (int, string) {
				if bytes.Contains(body, []byte(avrojson.Codec)) {
					return http.StatusUnprocessableEntity, test.refusal
				}
				return 0, ""
			}
			if err := post(t, client, test.path, test.body); err != nil {
				t.Fatalf("the binary resend failed: %v", err)
			}
			original, err := json.Marshal(test.body)
			if err != nil {
				t.Fatal(err)
			}
			sent := fake.sent(test.path)
			if len(sent) != 2 || !bytes.Contains(sent[0].body, []byte(avrojson.Codec)) || !bytes.Equal(sent[1].body, original) {
				t.Fatalf("sent %q; want Avro JSON then the binary body %s", sent, original)
			}
			// The member stays binary until the next discovery read.
			if err := post(t, client, test.path, test.body); err != nil {
				t.Fatal(err)
			}
			if sent = fake.sent(test.path); len(sent) != 3 || !bytes.Equal(sent[2].body, original) {
				t.Fatalf("after the refusal sent %q", sent)
			}
			var discovery json.RawMessage
			client.avroJSON.age(time.Now().Add(-avroJSONDiscoveryTTL))
			err = client.Request(t.Context(), "discover", http.MethodGet, discoveryPath, "", "", nil, &discovery)
			if err != nil {
				t.Fatal(err)
			}
			if _, _, ok := client.avroJSON.available(test.member); !ok {
				t.Fatal("a discovery read did not make the member available again")
			}
		})
	}
}

func TestAvroJSONOtherRefusalsAreNotResent(t *testing.T) {
	blob := testBlob(t, avro.Array())
	for _, refusal := range []struct {
		status int
		body   string
		code   string
	}{
		{http.StatusUnprocessableEntity, `{"reason":"validation_failed","message":"The input is invalid."}`, "validation_failed"},
		{http.StatusUnprocessableEntity, `{"reason":"invalid_avro_json_request"}`, "invalid_avro_json_request"},
		{http.StatusRequestEntityTooLarge, `{"reason":"avro_json_payload_too_large"}`, "avro_json_payload_too_large"},
		{http.StatusServiceUnavailable, `{"reason":"avro_json_codec_unavailable"}`, "avro_json_codec_unavailable"},
		{http.StatusConflict, `{"reason":"unsupported_payload_codec"}`, "unsupported_payload_codec"},
	} {
		fake, client := newAvroJSONServer(t, AvroJSONSignalInput)
		fake.refuse = func(string, []byte) (int, string) { return refusal.status, refusal.body }
		err := post(t, client, "/api/workflows/w/signal/s", map[string]any{"request_id": "r", "input": binaryEnvelope(blob)})
		var failure *Error
		if !asError(err, &failure) || failure.StatusCode != refusal.status || failure.Code != refusal.code {
			t.Fatalf("%d %s: error %v", refusal.status, refusal.body, err)
		}
		if sent := fake.sent("/api/workflows/w/signal/s"); len(sent) != 1 {
			t.Fatalf("%d %s was resent", refusal.status, refusal.body)
		}
	}
	// A binary request is never resent.
	fake, client := newAvroJSONServer(t)
	fake.refuse = func(string, []byte) (int, string) {
		return http.StatusUnprocessableEntity, `{"reason":"unsupported_payload_codec"}`
	}
	if err := post(t, client, "/api/workflows/w/signal/s", map[string]any{"request_id": "r", "input": binaryEnvelope(blob)}); err == nil {
		t.Fatal("a binary refusal succeeded")
	}
	if sent := fake.sent("/api/workflows/w/signal/s"); len(sent) != 1 {
		t.Fatal("a binary request was resent")
	}
}

func asError(err error, target **Error) bool {
	failure, ok := err.(*Error)
	*target = failure
	return ok
}

func TestAvroJSONAnswersAreNormalized(t *testing.T) {
	blob := testBlob(t, avro.Map(map[string]avro.Value{"é": avro.Long(1), "b": avro.Double(-0.0), "a": avro.Bytes([]byte{0, 0xff})}))
	datum, err := avrojson.Datum(blob)
	if err != nil {
		t.Fatal(err)
	}
	fake, client := newAvroJSONServer(t)
	fake.answer = `{"task":{"arguments":{"value":` + string(datum) + `,"codec":"avro-json"},"kept":{"codec":"avro","blob":"x"}}}`
	var output struct {
		Task struct {
			Arguments json.RawMessage `json:"arguments"`
			Kept      json.RawMessage `json:"kept"`
		} `json:"task"`
	}
	if err := client.Request(t.Context(), "poll", http.MethodPost, "/api/worker/workflow-tasks/poll", "", "", map[string]any{}, &output); err != nil {
		t.Fatal(err)
	}
	if string(output.Task.Arguments) != `{"codec":"avro","blob":"`+blob+`"}` || string(output.Task.Kept) != `{"codec":"avro","blob":"x"}` {
		t.Fatalf("normalized answer = %+v", output.Task)
	}
	// An invalid Avro JSON payload is an invalid answer.
	fake.answer = `{"task":{"arguments":{"codec":"avro-json","value":{"value":7}}}}`
	err = client.Request(t.Context(), "poll", http.MethodPost, "/api/worker/workflow-tasks/poll", "", "", map[string]any{}, &output)
	var failure *Error
	if !asError(err, &failure) || failure.Code != "invalid_avro_json_payload" || failure.StatusCode != http.StatusOK {
		t.Fatalf("invalid answer error = %v", err)
	}
	// Discovery is read as sent.
	fake.answer = `{}`
	var discovery json.RawMessage
	if err := client.Request(t.Context(), "discover", http.MethodGet, discoveryPath, "", "", nil, &discovery); err != nil || !strings.Contains(string(discovery), "capabilities") {
		t.Fatalf("discovery = %s, %v", discovery, err)
	}
}

func TestAvroJSONResponseTokenIsSentWhereTheContractListsIt(t *testing.T) {
	fake, client := newAvroJSONServer(t)
	paths := map[string]bool{
		"/api/worker/workflow-tasks/poll":                       true,
		"/api/worker/query-tasks/poll":                          true,
		"/api/worker/update-validation-tasks/poll":              true,
		"/api/worker/workflow-tasks/t/history":                  true,
		"/api/worker/workflow-tasks/t/complete":                 true,
		"/api/worker/activity-tasks/t/complete":                 true,
		"/api/worker/activity-tasks/t/continuation/complete":    true,
		"/api/worker/activity-tasks/t/continuation/history":     true,
		"/api/worker/activity-tasks/poll":                       false,
		"/api/worker/activity-tasks/t/fail":                     false,
		"/api/worker/workflow-tasks/t/fail":                     false,
		"/api/worker/query-tasks/t/complete":                    false,
		"/api/worker/heartbeat":                                 false,
		"/api/workflows/w/signal/s":                             false,
		"/api/worker/update-validation-tasks/t/complete":        false,
		"/api/worker/workflow-tasks/t/cancellation-scopes/open": false,
	}
	for path := range paths {
		if err := post(t, client, path, map[string]any{"worker_id": "w"}); err != nil {
			t.Fatal(err)
		}
	}
	client.SetAvroJSONResponseToken(strings.Repeat("ab", 16))
	for path, listed := range paths {
		if err := post(t, client, path, map[string]any{"worker_id": "w"}); err != nil {
			t.Fatal(err)
		}
		sent := fake.sent(path)
		if member(t, sent[0].body, "registration_token") != nil {
			t.Fatalf("%s carried a token before registration confirmed it", path)
		}
		token := member(t, sent[1].body, "registration_token")
		if (token == strings.Repeat("ab", 16)) != listed {
			t.Fatalf("%s token = %v; listed %t", path, token, listed)
		}
	}
	// A token already in the body is kept.
	if err := post(t, client, "/api/worker/workflow-tasks/poll", map[string]any{"registration_token": "mine"}); err != nil {
		t.Fatal(err)
	}
	sent := fake.sent("/api/worker/workflow-tasks/poll")
	if member(t, sent[len(sent)-1].body, "registration_token") != "mine" {
		t.Fatal("the request's own token was replaced")
	}
	// The copy used for long polls shares the token.
	client.http.Timeout = time.Second
	poll := client.WithMinimumTimeout(time.Minute)
	client.SetAvroJSONResponseToken("")
	if err := post(t, poll, "/api/worker/workflow-tasks/poll", map[string]any{"worker_id": "w"}); err != nil {
		t.Fatal(err)
	}
	sent = fake.sent("/api/worker/workflow-tasks/poll")
	if member(t, sent[len(sent)-1].body, "registration_token") != nil {
		t.Fatal("the poll transport kept a cleared token")
	}
}

func TestAvroJSONFailedDiscoveryKeepsBinary(t *testing.T) {
	var discoveryReads, signals int
	var mu sync.Mutex
	var bodies [][]byte
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		if r.URL.Path == discoveryPath {
			discoveryReads++
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		signals++
		body, _ := io.ReadAll(r.Body)
		bodies = append(bodies, body)
		_, _ = io.WriteString(w, `{}`)
	}))
	defer server.Close()
	client, err := New(Config{Endpoint: server.URL, AvroJSON: true})
	if err != nil {
		t.Fatal(err)
	}
	body := map[string]any{"request_id": "r", "input": binaryEnvelope(testBlob(t, avro.Array()))}
	for range 2 {
		if err := post(t, client, "/api/workflows/w/signal/s", body); err != nil {
			t.Fatal(err)
		}
	}
	mu.Lock()
	defer mu.Unlock()
	if discoveryReads != 1 || signals != 2 || bytes.Contains(bodies[0], []byte(avrojson.Codec)) || bytes.Contains(bodies[1], []byte(avrojson.Codec)) {
		t.Fatalf("%d discovery reads, %d signals: %q", discoveryReads, signals, bodies)
	}
}
