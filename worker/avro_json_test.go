package worker

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"testing"
	"time"

	"go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/internal/avrojson"
	"go.durable-workflow.com/sdk/internal/transport"
	"go.durable-workflow.com/sdk/internal/workflowcontext"
	"go.durable-workflow.com/sdk/payload"
	"go.durable-workflow.com/sdk/workflow"
)

var (
	avroJSONDescriptor   = map[string]any{"supported": true, "version": 1}
	avroJSONDescriptorV2 = map[string]any{"supported": true, "version": 2}
)

type avroJSONWorkerServer struct {
	t *testing.T
	// advertise lists the v1 responses descriptor in discovery; confirm lists
	// it in the registration reply, and listFlag echoes the offered flags in
	// the reply's capabilities. advertiseV2 and confirmV2 do the same for
	// the v2 descriptor, with v2Version as its version (2 when zero).
	advertise, confirm, listFlag bool
	advertiseV2, confirmV2       bool
	v2Version                    int
	ingress                      bool

	mu       sync.Mutex
	offered  []string
	requests map[string][][]byte
	serve    func(w http.ResponseWriter, path string, body []byte) bool
}

func (s *avroJSONWorkerServer) record(path string, body []byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.requests == nil {
		s.requests = map[string][][]byte{}
	}
	s.requests[path] = append(s.requests[path], body)
}

func (s *avroJSONWorkerServer) sent(path string) [][]byte {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.requests[path]
}

func (s *avroJSONWorkerServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	s.record(r.URL.Path, body)
	switch r.URL.Path {
	case "/api/cluster/info":
		serverCapabilities := map[string]any{"worker_deregistration_fencing": map[string]bool{"supported": true}}
		if s.advertise {
			serverCapabilities[transport.AvroJSONWorkflowTaskResponses] = avroJSONDescriptor
		}
		if s.advertiseV2 {
			serverCapabilities[transport.AvroJSONWorkflowTaskResponsesV2] = s.descriptorV2()
		}
		capabilities := map[string]any{}
		if s.ingress {
			capabilities[transport.AvroJSONActivityWorkerInput] = avroJSONDescriptor
			capabilities[transport.AvroJSONWorkflowWorkerInput] = avroJSONDescriptor
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"capabilities":    capabilities,
			"worker_protocol": map[string]any{"version": protocolVersion, "server_capabilities": serverCapabilities},
		})
	case "/api/worker/register":
		var offer struct {
			Capabilities []string `json:"capabilities"`
			WorkerID     string   `json:"worker_id"`
		}
		if err := json.Unmarshal(body, &offer); err != nil {
			s.t.Error(err)
		}
		s.mu.Lock()
		s.offered = offer.Capabilities
		s.mu.Unlock()
		receipt := workerReceipt()
		receipt["worker_id"] = offer.WorkerID
		reply := map[string]any{}
		if s.confirm {
			reply[transport.AvroJSONWorkflowTaskResponses] = avroJSONDescriptor
		}
		if s.confirmV2 {
			reply[transport.AvroJSONWorkflowTaskResponsesV2] = s.descriptorV2()
		}
		receipt["server_capabilities"] = reply
		if s.listFlag {
			receipt["capabilities"] = offer.Capabilities
		} else {
			receipt["capabilities"] = []string{}
		}
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(receipt)
	default:
		if s.serve == nil || !s.serve(w, r.URL.Path, body) {
			s.t.Errorf("unexpected worker route %s", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}
}

func (s *avroJSONWorkerServer) descriptorV2() map[string]any {
	if s.v2Version == 0 {
		return avroJSONDescriptorV2
	}
	return map[string]any{"supported": true, "version": s.v2Version}
}

func avroJSONWorkflowRegistry(t *testing.T, withActivity bool) *Registry {
	t.Helper()
	var registry Registry
	if err := RegisterWorkflow(&registry, durableworkflow.Workflow[durableworkflow.Unit, map[string]int64]("fixture.workflow"),
		func(workflow.Context, durableworkflow.Unit) (map[string]int64, error) {
			return map[string]int64{"é": 1, "b": 2, "a": 3}, nil
		}); err != nil {
		t.Fatal(err)
	}
	if withActivity {
		if err := RegisterActivity(&registry, durableworkflow.Activity[input, string]("example.echo"),
			func(_ context.Context, in input) (string, error) { return "received " + in.Value, nil }); err != nil {
			t.Fatal(err)
		}
	}
	return &registry
}

func TestAvroJSONWorkflowTaskResponsesNegotiation(t *testing.T) {
	const v1, v2 = transport.AvroJSONWorkflowTaskResponses, transport.AvroJSONWorkflowTaskResponsesV2
	for _, test := range []struct {
		name                        string
		optIn, workflows, protected bool
		server                      *avroJSONWorkerServer
		offered                     string
		kept                        bool
	}{
		{name: "v2 confirmed", optIn: true, workflows: true, offered: v2, kept: true,
			server: &avroJSONWorkerServer{advertise: true, confirm: true, advertiseV2: true, confirmV2: true, listFlag: true}},
		{name: "v2 only", optIn: true, workflows: true, offered: v2, kept: true,
			server: &avroJSONWorkerServer{advertiseV2: true, confirmV2: true, listFlag: true}},
		{name: "v2 reply without the v2 descriptor", optIn: true, workflows: true, offered: v2,
			server: &avroJSONWorkerServer{advertise: true, confirm: true, advertiseV2: true, listFlag: true}},
		{name: "v2 reply without the flag", optIn: true, workflows: true, offered: v2,
			server: &avroJSONWorkerServer{advertise: true, confirm: true, advertiseV2: true, confirmV2: true}},
		{name: "v2 descriptor with version 1", optIn: true, workflows: true, offered: v1, kept: true,
			server: &avroJSONWorkerServer{advertise: true, confirm: true, advertiseV2: true, confirmV2: true, v2Version: 1, listFlag: true}},
		{name: "v2 descriptor with version 3", optIn: true, workflows: true,
			server: &avroJSONWorkerServer{advertiseV2: true, confirmV2: true, v2Version: 3, listFlag: true}},
		{name: "v1 confirmed", optIn: true, workflows: true, offered: v1, kept: true,
			server: &avroJSONWorkerServer{advertise: true, confirm: true, listFlag: true}},
		{name: "v1 reply without the descriptor", optIn: true, workflows: true, offered: v1,
			server: &avroJSONWorkerServer{advertise: true, confirmV2: true, listFlag: true}},
		{name: "v1 reply without the flag", optIn: true, workflows: true, offered: v1,
			server: &avroJSONWorkerServer{advertise: true, confirm: true}},
		{name: "not advertised", optIn: true, workflows: true,
			server: &avroJSONWorkerServer{confirm: true, confirmV2: true, listFlag: true}},
		{name: "not opted in", workflows: true,
			server: &avroJSONWorkerServer{advertise: true, confirm: true, advertiseV2: true, confirmV2: true, listFlag: true}},
		{name: "activity worker", optIn: true,
			server: &avroJSONWorkerServer{advertise: true, confirm: true, advertiseV2: true, confirmV2: true, listFlag: true}},
		{name: "payload protection", optIn: true, workflows: true, protected: true,
			server: &avroJSONWorkerServer{advertise: true, confirm: true, advertiseV2: true, confirmV2: true, listFlag: true}},
	} {
		t.Run(test.name, func(t *testing.T) {
			fake := test.server
			fake.t = t
			fake.serve = func(w http.ResponseWriter, path string, _ []byte) bool {
				if path != workflowTaskPath+"/poll" && path != "/api/worker/activity-tasks/poll" {
					return false
				}
				_, _ = io.WriteString(w, `{"task":null}`)
				return true
			}
			server := httptest.NewServer(fake)
			defer server.Close()
			var registry *Registry
			if test.workflows {
				registry = avroJSONWorkflowRegistry(t, false)
			} else {
				registry = &Registry{}
				if err := RegisterActivity(registry, durableworkflow.Activity[input, string]("example.echo"),
					func(context.Context, input) (string, error) { return "", nil }); err != nil {
					t.Fatal(err)
				}
			}
			config := Config{Endpoint: server.URL, WorkerID: "fixture-worker", TaskQueue: "queue", AvroJSON: test.optIn}
			if test.protected {
				config.PayloadCodec = payload.Codec{Protector: avroJSONProtector{}}
			}
			registration, err := Register(t.Context(), registry, config)
			if err != nil {
				t.Fatal(err)
			}
			// At most one responses flag, and only the one expected.
			var offered []string
			for _, flag := range fake.offered {
				if flag == v1 || flag == v2 {
					offered = append(offered, flag)
				}
			}
			if want := []string{test.offered}; (test.offered == "" && len(offered) != 0) || (test.offered != "" && !slices.Equal(offered, want)) {
				t.Fatalf("offered %v, want %q (%v)", offered, test.offered, fake.offered)
			}
			pollPath := workflowTaskPath + "/poll"
			if test.workflows {
				if _, err := registration.RunOneWorkflow(t.Context()); err != nil {
					t.Fatal(err)
				}
			} else {
				pollPath = "/api/worker/activity-tasks/poll"
				if _, err := registration.RunOneActivity(t.Context()); err != nil {
					t.Fatal(err)
				}
			}
			polls := fake.sent(pollPath)
			var poll struct {
				Token string `json:"registration_token"`
			}
			if len(polls) != 1 || json.Unmarshal(polls[0], &poll) != nil || (poll.Token == fixtureFence) != test.kept {
				t.Fatalf("poll %s carried token %q; want it %t", polls, poll.Token, test.kept)
			}
		})
	}
}

type avroJSONProtector struct{}

func (avroJSONProtector) Seal(payload.Context, []byte) (avro.ProtectedValue, error) {
	return avro.ProtectedValue{}, nil
}

func (avroJSONProtector) Open(payload.Context, avro.ProtectedValue) ([]byte, error) {
	return nil, nil
}

func avroJSONEnvelope(t *testing.T, value any) json.RawMessage {
	t.Helper()
	datum, err := avrojson.Datum(encodeHistoryValue(t, value))
	if err != nil {
		t.Fatal(err)
	}
	return json.RawMessage(`{"codec":"avro-json","value":` + string(datum) + `}`)
}

// readAvroJSON returns the canonical blob of an Avro JSON envelope member.
func readAvroJSON(t *testing.T, raw json.RawMessage) string {
	t.Helper()
	var envelope struct {
		Codec string          `json:"codec"`
		Value json.RawMessage `json:"value"`
	}
	if err := json.Unmarshal(raw, &envelope); err != nil || envelope.Codec != avrojson.Codec {
		t.Fatalf("payload %s is not Avro JSON: %v", raw, err)
	}
	blob, err := avrojson.Transcode(envelope.Value, 0)
	if err != nil {
		t.Fatal(err)
	}
	return blob
}

func TestAvroJSONWorkerRunsAWorkflowAndAnActivity(t *testing.T) {
	fake := &avroJSONWorkerServer{t: t, advertise: true, confirm: true, advertiseV2: true, confirmV2: true, listFlag: true, ingress: true}
	claim := newWorkflowClaimFixture(t)
	claim.LeaseOwner = "fixture-worker"
	// The Server projects the bare start input as an Avro JSON envelope.
	claim.Arguments = avroJSONEnvelope(t, []any{durableworkflow.Unit{}})
	var completion json.RawMessage
	var activityResult json.RawMessage
	expiry := time.Now().Add(time.Minute)
	fake.serve = func(w http.ResponseWriter, path string, body []byte) bool {
		switch path {
		case workflowTaskPath + "/poll":
			writeWorkflowClaimFixture(w, claim)
		case workflowFixturePath + "/complete":
			completion = body
			_ = json.NewEncoder(w).Encode(map[string]any{
				"task_id": claim.TaskID, "run_id": claim.RunID, "workflow_task_attempt": claim.Attempt,
				"recorded": true, "outcome": "completed",
			})
		case "/api/worker/activity-tasks/poll":
			_ = json.NewEncoder(w).Encode(map[string]any{"task": map[string]any{
				"task_id": "task-1", "activity_attempt_id": "attempt-1", "lease_owner": "fixture-worker",
				"lease_expires_at": expiry, "activity_type": "example.echo", "payload_codec": "avro",
				"arguments": avroEnvelope{Codec: "avro", Blob: encodeHistoryValue(t, []any{input{Value: "sent"}})},
			}})
		case "/api/worker/activity-tasks/task-1/complete":
			activityResult = body
			_, _ = io.WriteString(w, `{"task_id":"task-1","activity_attempt_id":"attempt-1","recorded":true,"outcome":"completed"}`)
		default:
			return false
		}
		return true
	}
	server := httptest.NewServer(fake)
	defer server.Close()
	registration, err := Register(t.Context(), avroJSONWorkflowRegistry(t, true), Config{
		Endpoint: server.URL, WorkerID: "fixture-worker", TaskQueue: "queue", AvroJSON: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if worked, err := registration.RunOneWorkflow(t.Context()); !worked || err != nil {
		t.Fatalf("workflow worked=%t err=%v", worked, err)
	}
	if worked, err := registration.RunOneActivity(t.Context()); !worked || err != nil {
		t.Fatalf("activity worked=%t err=%v", worked, err)
	}
	var request struct {
		Token    string `json:"registration_token"`
		Commands []struct {
			Type   string          `json:"type"`
			Result json.RawMessage `json:"result"`
		} `json:"commands"`
	}
	if err := json.Unmarshal(completion, &request); err != nil || len(request.Commands) != 1 || request.Commands[0].Type != "complete_workflow" {
		t.Fatalf("completion = %s, %v", completion, err)
	}
	if request.Token != fixtureFence {
		t.Fatal("the completion did not carry the Avro JSON registration token")
	}
	want := encodeHistoryValue(t, map[string]int64{"a": 3, "b": 2, "é": 1})
	if blob := readAvroJSON(t, request.Commands[0].Result); blob != want {
		t.Fatalf("workflow result reads back as %q, want %q", blob, want)
	}
	var outcome struct {
		Result json.RawMessage `json:"result"`
	}
	if err := json.Unmarshal(activityResult, &outcome); err != nil {
		t.Fatal(err)
	}
	if blob := readAvroJSON(t, outcome.Result); blob != encodeHistoryValue(t, "received sent") {
		t.Fatalf("activity result reads back as %q", blob)
	}
	// The worker read discovery once, at registration.
	if reads := len(fake.sent("/api/cluster/info")); reads != 1 {
		t.Fatalf("discovery read %d times", reads)
	}
}

func TestSameHistoryPayloadComparesDecodedAvroValues(t *testing.T) {
	ordered := encodeHistoryValue(t, map[string]int64{"a": 1, "b": 2})
	value, err := avro.DecodeBlob(ordered)
	if err != nil {
		t.Fatal(err)
	}
	// A writer that emits the map entries in another order.
	reordered := reorderedMapBlob(t, value)
	if reordered == ordered {
		t.Fatal("the reordered blob is the canonical blob")
	}
	other := encodeHistoryValue(t, map[string]int64{"a": 1, "b": 3})
	for _, test := range []struct {
		left, right string
		same        bool
	}{
		{`{"result":{"codec":"avro","blob":"` + ordered + `"},"n":1}`, `{"n":1, "result":{"blob":"` + reordered + `","codec":"avro"}}`, true},
		{`{"activity":{"exception":{"details":"` + ordered + `"}}}`, `{"activity":{"exception":{"details":{"codec":"avro","blob":"` + reordered + `"}}}}`, true},
		{`{"activity":{"exception":{"details":{"codec":"avro","blob":"` + ordered + `"}}}}`, `{"activity":{"exception":{"details":"` + ordered + `"}}}`, true},
		{`{"result":{"codec":"avro","blob":"` + ordered + `"}}`, `{"result":{"codec":"avro","blob":"` + other + `"}}`, false},
		{`{"result":{"codec":"avro","blob":"` + ordered + `"},"n":1}`, `{"result":{"codec":"avro","blob":"` + ordered + `"},"n":2}`, false},
		{`{"message":"` + ordered + `"}`, `{"message":"` + reordered + `"}`, false},
		{`{"result":{"codec":"avro","blob":"protected"}}`, `{"result":{"codec":"avro","blob":"protected"}}`, true},
		{`{"result":{"codec":"avro","blob":"protected"}}`, `{"result":{"codec":"avro","blob":"Protected"}}`, false},
		{`{"result":1}`, `{"result":1,"extra":2}`, false},
	} {
		if got := sameHistoryPayload(json.RawMessage(test.left), json.RawMessage(test.right), avro.DecodeOptions{}); got != test.same {
			t.Errorf("sameHistoryPayload(%s, %s) = %t, want %t", test.left, test.right, got, test.same)
		}
	}
}

// reorderedMapFrame writes a two-entry map Value with its entries reversed,
// as a writer without canonical key order may.
func reorderedMapFrame(t *testing.T, value avro.Value) []byte {
	t.Helper()
	entries, ok := value.Entries()
	if !ok || len(entries) != 2 {
		t.Fatal("expected a two-entry map")
	}
	encode := func(v avro.Value) []byte {
		frame, err := avro.EncodeValue(v)
		if err != nil {
			t.Fatal(err)
		}
		return frame
	}
	frame := encode(value)
	single := func(entry avro.Entry) []byte {
		one := encode(avro.Map(map[string]avro.Value{entry.Key: entry.Value}))
		// header (10), map branch and count, then the entry and a terminator.
		return one[12 : len(one)-1]
	}
	out := append(append(append(append([]byte{}, frame[:12]...), single(entries[1])...), single(entries[0])...), 0)
	decoded, err := avro.DecodeValue(out)
	if err != nil || !decoded.Equal(value) {
		t.Fatalf("reordered frame does not decode to the value: %v", err)
	}
	return out
}

func reorderedMapBlob(t *testing.T, value avro.Value) string {
	t.Helper()
	return base64.StdEncoding.EncodeToString(reorderedMapFrame(t, value))
}

func TestActivityScheduleMatchesEqualArgumentsInAnyMapOrder(t *testing.T) {
	ordered := encodeHistoryValue(t, []any{map[string]int64{"a": 1, "b": 2}})
	value, err := avro.DecodeBlob(ordered)
	if err != nil {
		t.Fatal(err)
	}
	items, _ := value.Items()
	array, err := avro.EncodeValue(value)
	if err != nil {
		t.Fatal(err)
	}
	// header (10), array branch and count, the map, then a terminator.
	frame := append(append(append([]byte{}, array[:12]...), reorderedMapFrame(t, items[0])[10:]...), 0)
	reordered := base64.StdEncoding.EncodeToString(frame)
	if reordered == ordered {
		t.Fatal("the reordered blob is the canonical blob")
	}
	if decoded, err := avro.DecodeBlob(reordered); err != nil || !decoded.Equal(value) {
		t.Fatalf("reordered arguments do not decode to the value: %v", err)
	}
	options := workflowcontext.ActivityOptions{}
	recorded := activityStep{name: "example.echo", inlineArguments: reordered}
	if !recorded.matches("example.echo", ordered, options, avro.DecodeOptions{}) {
		t.Fatal("equal arguments in another map order did not match")
	}
	if !recorded.matches("example.echo", reordered, options, avro.DecodeOptions{}) {
		t.Fatal("identical arguments did not match")
	}
	if recorded.matches("example.echo", encodeHistoryValue(t, []any{map[string]int64{"a": 1, "b": 3}}), options, avro.DecodeOptions{}) {
		t.Fatal("different arguments matched")
	}
	if recorded.matches("example.other", ordered, options, avro.DecodeOptions{}) {
		t.Fatal("a different activity matched")
	}
}
