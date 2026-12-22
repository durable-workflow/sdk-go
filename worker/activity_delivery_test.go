package worker

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/internal/avrojson"
	"go.durable-workflow.com/sdk/internal/transport"
)

const (
	deliveryTaskPath = "/api/worker/activity-tasks/task-1"
	deliveryAttempt  = "01JH8Z4PJ6M3QX2Y7Z8V9W0ABC"
)

// deliveryServer is one provisional activity delivery and its admission.
type deliveryServer struct {
	t *testing.T
	// arguments is the poll's arguments member; binary "sent" when nil.
	arguments json.RawMessage
	// expires is the provisional lease expiry.
	expires time.Time
	// admit answers each admit request in turn; a missing answer grants.
	admit   []func(w http.ResponseWriter)
	release func(w http.ResponseWriter)
	grant   map[string]any
	// polled runs after the poll reply is written.
	polled func()

	mu       sync.Mutex
	requests map[string][]map[string]any
}

func (s *deliveryServer) bodies(path string) []map[string]any {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.requests[path]
}

func (s *deliveryServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	var body map[string]any
	raw, _ := io.ReadAll(r.Body)
	_ = json.Unmarshal(raw, &body)
	s.mu.Lock()
	if s.requests == nil {
		s.requests = map[string][]map[string]any{}
	}
	s.requests[r.URL.Path] = append(s.requests[r.URL.Path], body)
	admits := len(s.requests[deliveryTaskPath+"/admit"])
	s.mu.Unlock()
	switch r.URL.Path {
	case "/api/cluster/info":
		// An Avro JSON transport reads discovery before its report.
		_, _ = io.WriteString(w, `{"capabilities":{}}`)
	case "/api/worker/activity-tasks/poll":
		arguments := s.arguments
		if arguments == nil {
			blob, err := avro.EncodeBlob(avro.Array(avro.Map(map[string]avro.Value{"Value": avro.String("sent")})))
			if err != nil {
				s.t.Error(err)
			}
			arguments, _ = json.Marshal(avroEnvelope{Codec: "avro", Blob: blob})
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"task": map[string]any{
			"task_id": "task-1", "activity_attempt_id": deliveryAttempt, "lease_owner": "owner",
			"attempt_number": 1, "lease_expires_at": s.expires, "activity_type": "example.echo",
			"payload_codec": "avro", "admission_required": true, "arguments": arguments,
		}})
		if s.polled != nil {
			s.polled()
		}
	case deliveryTaskPath + "/admit":
		if admits <= len(s.admit) && s.admit[admits-1] != nil {
			s.admit[admits-1](w)
			return
		}
		grant := map[string]any{
			"task_id": "task-1", "activity_attempt_id": deliveryAttempt, "lease_owner": "owner",
			"attempt_number": 1, "outcome": "admitted", "lease_expires_at": s.expires.Add(time.Minute),
			"deadlines": map[string]any{},
		}
		for key, value := range s.grant {
			grant[key] = value
		}
		_ = json.NewEncoder(w).Encode(grant)
	case deliveryTaskPath + "/release":
		if s.release != nil {
			s.release(w)
			return
		}
		_, _ = io.WriteString(w, `{"task_id":"task-1","activity_attempt_id":"`+deliveryAttempt+`","lease_owner":"owner","outcome":"released"}`)
	case deliveryTaskPath + "/complete":
		_, _ = io.WriteString(w, `{"task_id":"task-1","activity_attempt_id":"`+deliveryAttempt+`","recorded":true,"outcome":"completed"}`)
	default:
		s.t.Errorf("unexpected worker request %s", r.URL.Path)
		w.WriteHeader(http.StatusNotFound)
	}
}

func (s *deliveryServer) start(t *testing.T) *httptest.Server {
	s.t = t
	if s.expires.IsZero() {
		s.expires = time.Now().Add(time.Minute).Round(time.Second)
	}
	server := httptest.NewServer(s)
	t.Cleanup(server.Close)
	return server
}

func refuseDelivery(status int, reason string) func(w http.ResponseWriter) {
	return func(w http.ResponseWriter) {
		w.WriteHeader(status)
		_, _ = io.WriteString(w, `{"reason":"`+reason+`"}`)
	}
}

// deliveryRegistration is a registration that confirmed provisional delivery.
func deliveryRegistration(t *testing.T, server *httptest.Server, callbacks *atomic.Int32) *Registration {
	t.Helper()
	registration := activityTestRegistration(t, server, bindHandler(RegistrationSite{}, func(_ context.Context, in input) (string, error) {
		callbacks.Add(1)
		return "received " + in.Value, nil
	}))
	registration.token, registration.activityDelivery = fixtureFence, true
	return registration
}

func assertSettlementFence(t *testing.T, bodies []map[string]any, count int) {
	t.Helper()
	if len(bodies) != count {
		t.Fatalf("sent %d settlement requests, want %d", len(bodies), count)
	}
	for _, body := range bodies {
		if body["activity_attempt_id"] != deliveryAttempt || body["lease_owner"] != "owner" ||
			body["registration_token"] != fixtureFence || len(body) != 3 {
			t.Fatalf("settlement request = %v", body)
		}
	}
}

func TestProvisionalActivityRunsOnlyAfterAdmission(t *testing.T) {
	t.Parallel()
	fake := &deliveryServer{}
	startToClose := time.Now().Add(30 * time.Second).Round(time.Second)
	fake.grant = map[string]any{"deadlines": map[string]any{"start_to_close": startToClose}}
	server := fake.start(t)
	var callbacks atomic.Int32
	registration := deliveryRegistration(t, server, &callbacks)
	registration.activities["example.echo"] = bindHandler(RegistrationSite{}, func(ctx context.Context, in input) (string, error) {
		callbacks.Add(1)
		if len(fake.bodies(deliveryTaskPath+"/admit")) != 1 {
			t.Error("the callback ran before admission")
		}
		// The grant's start-to-close deadline replaced the provisional lease.
		if deadline, ok := ctx.Deadline(); !ok || !deadline.Equal(startToClose) {
			t.Errorf("callback deadline = %s, want %s", deadline, startToClose)
		}
		return "received " + in.Value, nil
	})
	registration.renewActivity = true
	worked, err := registration.RunOneActivity(t.Context())
	if !worked || err != nil || callbacks.Load() != 1 {
		t.Fatalf("worked=%t err=%v callbacks=%d", worked, err, callbacks.Load())
	}
	assertSettlementFence(t, fake.bodies(deliveryTaskPath+"/admit"), 1)
	if len(fake.bodies(deliveryTaskPath+"/complete")) != 1 || len(fake.bodies(deliveryTaskPath+"/release")) != 0 {
		t.Fatal("the admitted attempt was not reported exactly once")
	}
}

func TestAmbiguousAdmissionIsRepeatedWithTheSameFence(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name      string
		answers   []func(w http.ResponseWriter)
		admits    int
		callbacks int32
		abandoned bool
	}{
		{name: "server error then grant", answers: []func(http.ResponseWriter){refuseDelivery(http.StatusServiceUnavailable, "backend_unavailable")},
			admits: 2, callbacks: 1},
		{name: "throttled then grant", answers: []func(http.ResponseWriter){refuseDelivery(http.StatusTooManyRequests, "rate_limited")},
			admits: 2, callbacks: 1},
		{name: "two server errors", answers: []func(http.ResponseWriter){
			refuseDelivery(http.StatusBadGateway, "bad_gateway"), refuseDelivery(http.StatusBadGateway, "bad_gateway")},
			admits: 3, callbacks: 1},
		{name: "conflict", answers: []func(http.ResponseWriter){refuseDelivery(http.StatusConflict, "stale_activity_delivery")},
			admits: 1, abandoned: true},
		{name: "server error then conflict", answers: []func(http.ResponseWriter){
			refuseDelivery(http.StatusInternalServerError, "error"), refuseDelivery(http.StatusConflict, "activity_delivery_cancelled")},
			admits: 2, abandoned: true},
		{name: "invalid fence", answers: []func(http.ResponseWriter){refuseDelivery(http.StatusUnprocessableEntity, "invalid_activity_delivery_fence")},
			admits: 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			fake := &deliveryServer{admit: test.answers}
			server := fake.start(t)
			var callbacks atomic.Int32
			worked, err := deliveryRegistration(t, server, &callbacks).RunOneActivity(t.Context())
			if !worked || (test.callbacks == 1) != (err == nil) || callbacks.Load() != test.callbacks {
				t.Fatalf("worked=%t err=%v callbacks=%d", worked, err, callbacks.Load())
			}
			if errors.Is(err, ErrActivityDeliveryAbandoned) != test.abandoned {
				t.Fatalf("err = %v, abandoned %t", err, test.abandoned)
			}
			assertSettlementFence(t, fake.bodies(deliveryTaskPath+"/admit"), test.admits)
			if reports := len(fake.bodies(deliveryTaskPath + "/complete")); reports != int(test.callbacks) {
				t.Fatalf("reported %d outcomes", reports)
			}
		})
	}
}

func TestInvalidAdmissionGrantDoesNotRunTheCallback(t *testing.T) {
	t.Parallel()
	for name, grant := range map[string]map[string]any{
		"another attempt number":  {"attempt_number": 2},
		"another attempt":         {"activity_attempt_id": "01JH8Z4PJ6M3QX2Y7Z8V9W0XYZ"},
		"another owner":           {"lease_owner": "other"},
		"not admitted":            {"outcome": "released"},
		"no lease expiry":         {"lease_expires_at": nil},
		"no deadlines":            {"deadlines": nil},
		"deadlines not an object": {"deadlines": []any{}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			fake := &deliveryServer{grant: grant}
			server := fake.start(t)
			var callbacks atomic.Int32
			worked, err := deliveryRegistration(t, server, &callbacks).RunOneActivity(t.Context())
			var refused *transport.Error
			if !worked || !errors.As(err, &refused) || callbacks.Load() != 0 {
				t.Fatalf("worked=%t err=%v callbacks=%d", worked, err, callbacks.Load())
			}
			if len(fake.bodies(deliveryTaskPath+"/complete")) != 0 {
				t.Fatal("an unadmitted attempt reported an outcome")
			}
		})
	}
}

func TestStoppingWorkerReleasesTheDelivery(t *testing.T) {
	t.Parallel()
	pollContext, stop := context.WithCancel(context.Background())
	defer stop()
	fake := &deliveryServer{}
	server := fake.start(t)
	var callbacks atomic.Int32
	registration := deliveryRegistration(t, server, &callbacks)
	// The reply arrives after the worker started draining, as when a held
	// poll completes during shutdown.
	registration.http = withHTTPClient(t, server, &http.Client{Transport: afterPoll{stop}})
	worked, err := registration.runOneActivity(pollContext, context.Background(), nil, nil)
	if !worked || !errors.Is(err, ErrActivityDeliveryAbandoned) || !errors.Is(err, context.Canceled) || callbacks.Load() != 0 {
		t.Fatalf("worked=%t err=%v callbacks=%d", worked, err, callbacks.Load())
	}
	assertSettlementFence(t, fake.bodies(deliveryTaskPath+"/release"), 1)
	if len(fake.bodies(deliveryTaskPath+"/admit")) != 0 {
		t.Fatal("a stopping worker admitted the delivery")
	}
}

func TestAmbiguousReleaseIsRetriedOnce(t *testing.T) {
	t.Parallel()
	pollContext, stop := context.WithCancel(context.Background())
	defer stop()
	var releases atomic.Int32
	fake := &deliveryServer{}
	fake.release = func(w http.ResponseWriter) {
		if releases.Add(1) == 1 {
			refuseDelivery(http.StatusServiceUnavailable, "backend_unavailable")(w)
			return
		}
		_, _ = io.WriteString(w, `{"task_id":"task-1","activity_attempt_id":"`+deliveryAttempt+`","lease_owner":"owner","outcome":"released"}`)
	}
	server := fake.start(t)
	var callbacks atomic.Int32
	registration := deliveryRegistration(t, server, &callbacks)
	registration.http = withHTTPClient(t, server, &http.Client{Transport: afterPoll{stop}})
	worked, err := registration.runOneActivity(pollContext, context.Background(), nil, nil)
	if !worked || !errors.Is(err, ErrActivityDeliveryAbandoned) || callbacks.Load() != 0 {
		t.Fatalf("worked=%t err=%v callbacks=%d", worked, err, callbacks.Load())
	}
	assertSettlementFence(t, fake.bodies(deliveryTaskPath+"/release"), 2)
}

func TestUnconfirmedRegistrationReleasesAProvisionalDelivery(t *testing.T) {
	t.Parallel()
	fake := &deliveryServer{}
	server := fake.start(t)
	var callbacks atomic.Int32
	registration := deliveryRegistration(t, server, &callbacks)
	registration.activityDelivery = false
	worked, err := registration.RunOneActivity(t.Context())
	if !worked || !errors.Is(err, ErrActivityDeliveryAbandoned) || callbacks.Load() != 0 {
		t.Fatalf("worked=%t err=%v callbacks=%d", worked, err, callbacks.Load())
	}
	assertSettlementFence(t, fake.bodies(deliveryTaskPath+"/release"), 1)
	if len(fake.bodies(deliveryTaskPath+"/admit")) != 0 {
		t.Fatal("an unconfirmed registration admitted the delivery")
	}
}

func TestExpiredReservationIsLeftToTheServer(t *testing.T) {
	t.Parallel()
	fake := &deliveryServer{expires: time.Now().Add(-time.Second)}
	server := fake.start(t)
	var callbacks atomic.Int32
	worked, err := deliveryRegistration(t, server, &callbacks).RunOneActivity(t.Context())
	if !worked || !errors.Is(err, ErrActivityDeliveryAbandoned) || !errors.Is(err, context.DeadlineExceeded) || callbacks.Load() != 0 {
		t.Fatalf("worked=%t err=%v callbacks=%d", worked, err, callbacks.Load())
	}
	if len(fake.bodies(deliveryTaskPath+"/admit"))+len(fake.bodies(deliveryTaskPath+"/release")) != 0 {
		t.Fatal("the worker settled an expired reservation")
	}
}

func TestAdmissionDoesNotOutliveTheReservation(t *testing.T) {
	t.Parallel()
	fake := &deliveryServer{expires: time.Now().Add(300 * time.Millisecond)}
	hang := make(chan struct{})
	defer close(hang)
	fake.admit = []func(http.ResponseWriter){func(http.ResponseWriter) { <-hang }}
	server := fake.start(t)
	var callbacks atomic.Int32
	started := time.Now()
	worked, err := deliveryRegistration(t, server, &callbacks).RunOneActivity(t.Context())
	if !worked || !errors.Is(err, ErrActivityDeliveryAbandoned) || callbacks.Load() != 0 {
		t.Fatalf("worked=%t err=%v callbacks=%d", worked, err, callbacks.Load())
	}
	if elapsed := time.Since(started); elapsed > 2*time.Second {
		t.Fatalf("admission waited %s past the reservation", elapsed)
	}
	if admits := len(fake.bodies(deliveryTaskPath + "/admit")); admits != 1 {
		t.Fatalf("sent %d admits after the reservation expired", admits)
	}
}

// afterPoll cancels the poll context once the poll reply has arrived.
type afterPoll struct{ stop context.CancelFunc }

func (hook afterPoll) RoundTrip(request *http.Request) (*http.Response, error) {
	response, err := http.DefaultTransport.RoundTrip(request.WithContext(context.WithoutCancel(request.Context())))
	if err == nil && request.URL.Path == "/api/worker/activity-tasks/poll" {
		body, readErr := io.ReadAll(response.Body)
		_ = response.Body.Close()
		if readErr != nil {
			return nil, readErr
		}
		response.Body = io.NopCloser(bytes.NewReader(body))
		hook.stop()
	}
	return response, err
}

func withHTTPClient(t *testing.T, server *httptest.Server, client *http.Client) *transport.HTTP {
	t.Helper()
	connection, err := transport.New(transport.Config{Endpoint: server.URL, HTTPClient: client})
	if err != nil {
		t.Fatal(err)
	}
	return connection
}

// orderedArguments is the binary frame of [{"b": 1, "a": 2}], with the map's
// entries in that order, as a PHP, Python or Rust workflow can write it.
func orderedArguments(t *testing.T) string {
	t.Helper()
	sorted, err := avro.EncodeValue(avro.Array(avro.Map(map[string]avro.Value{"a": avro.Long(2), "b": avro.Long(1)})))
	if err != nil {
		t.Fatal(err)
	}
	// Each entry is a one-byte key length, the key, the long branch and its
	// value, before the map's and the array's end bytes: swap the entries.
	entries := len(sorted) - 10
	a, b := sorted[entries:entries+4], sorted[entries+4:entries+8]
	if string(a[1:2]) != "a" || string(b[1:2]) != "b" {
		t.Fatalf("unexpected sorted frame % x", sorted)
	}
	frame := slices.Concat(sorted[:entries], b, a, sorted[entries+8:])
	if decoded, err := avro.DecodeValue(frame); err != nil || !decoded.Equal(avro.Array(avro.Map(map[string]avro.Value{"a": avro.Long(2), "b": avro.Long(1)}))) {
		t.Fatalf("reordered frame % x does not decode: %v", frame, err)
	}
	return base64.StdEncoding.EncodeToString(frame)
}

func TestAvroJSONActivityArgumentsReachTheActivityAsTheStoredFrame(t *testing.T) {
	t.Parallel()
	stored := orderedArguments(t)
	datum, err := avrojson.Datum(stored)
	if err != nil {
		t.Fatal(err)
	}
	// The projection writes the members in stored order: "b" before "a".
	if b, a := bytes.Index(datum, []byte(`"b"`)), bytes.Index(datum, []byte(`"a"`)); b < 0 || a < b {
		t.Fatalf("Avro JSON datum %s does not keep the stored order", datum)
	}
	for _, test := range []struct {
		name      string
		arguments json.RawMessage
	}{
		{name: "avro-json", arguments: json.RawMessage(`{"codec":"avro-json","value":` + string(datum) + `}`)},
		{name: "binary", arguments: json.RawMessage(`{"codec":"avro","blob":"` + stored + `"}`)},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			fake := &deliveryServer{arguments: test.arguments}
			server := fake.start(t)
			connection, err := transport.New(transport.Config{Endpoint: server.URL, AvroJSON: true})
			if err != nil {
				t.Fatal(err)
			}
			var received []byte
			var seen map[string]int64
			registration := activityTestRegistration(t, server, registeredHandler[context.Context]{
				execute: func(_ context.Context, argument []byte, _ func(func())) ([]byte, error) {
					received = argument
					if err := avro.Unmarshal(argument, &seen); err != nil {
						return nil, err
					}
					return avro.Marshal("ok")
				},
			})
			registration.http, registration.token, registration.activityDelivery = connection, fixtureFence, true
			registration.avroJSONArguments = true
			var task claimedTask
			worked, err := registration.runOneActivity(t.Context(), t.Context(), nil, &task)
			if !worked || err != nil {
				t.Fatalf("worked=%t err=%v", worked, err)
			}
			// The claim holds the stored frame byte for byte, so a binary
			// worker and an Avro JSON worker read the same arguments.
			var envelope avroEnvelope
			if err := json.Unmarshal(task.activity.Arguments, &envelope); err != nil || envelope.Codec != "avro" || envelope.Blob != stored {
				t.Fatalf("claim arguments = %s, want the stored frame", task.activity.Arguments)
			}
			// The callback receives the Value. Go maps have no member order,
			// so its single argument is re-encoded in UTF-8 key order, the
			// same for both workers.
			want, err := avro.EncodeValue(avro.Map(map[string]avro.Value{"a": avro.Long(2), "b": avro.Long(1)}))
			if err != nil || !bytes.Equal(received, want) || seen["a"] != 2 || seen["b"] != 1 || len(seen) != 2 {
				t.Fatalf("callback received % x (%v)", received, seen)
			}
			polls := fake.bodies("/api/worker/activity-tasks/poll")
			if len(polls) != 1 || polls[0]["registration_token"] != fixtureFence {
				t.Fatalf("poll = %v, want the registration token", polls)
			}
		})
	}
}

func TestEveryV2VectorArrivesAsItsFrame(t *testing.T) {
	t.Parallel()
	raw, err := os.ReadFile("../internal/avrojson/testdata/avro-json-value-v2.json")
	if err != nil {
		t.Fatal(err)
	}
	var document struct {
		Valid []struct {
			ID       string          `json:"id"`
			AvroJSON json.RawMessage `json:"avro_json"`
			Wire     string          `json:"wire_base64"`
		} `json:"valid"`
	}
	if err := json.Unmarshal(raw, &document); err != nil || len(document.Valid) != 28 {
		t.Fatalf("read %d v2 vectors: %v", len(document.Valid), err)
	}
	for _, vector := range document.Valid {
		var datum string
		if err := json.Unmarshal(vector.AvroJSON, &datum); err != nil {
			t.Fatalf("%s: %v", vector.ID, err)
		}
		reply, err := json.Marshal(map[string]any{"task": map[string]any{
			"admission_required": true,
			"arguments":          json.RawMessage(`{"codec":"avro-json","value":` + datum + `}`),
		}})
		if err != nil {
			t.Fatal(err)
		}
		normalized, _, err := avrojson.Normalize(reply)
		if err != nil {
			t.Fatalf("%s: %v", vector.ID, err)
		}
		var claim struct {
			Task activityClaim `json:"task"`
		}
		var envelope avroEnvelope
		if err := json.Unmarshal(normalized, &claim); err != nil || json.Unmarshal(claim.Task.Arguments, &envelope) != nil ||
			envelope.Codec != "avro" || envelope.Blob != vector.Wire {
			t.Fatalf("%s arrived as %s, want %s", vector.ID, claim.Task.Arguments, vector.Wire)
		}
	}
}

func TestProvisionalDeliveryAndAvroJSONArgumentsNegotiation(t *testing.T) {
	const v1, v2 = transport.AvroJSONActivityArguments, transport.AvroJSONActivityArgumentsV2
	delivery := map[string]any{"supported": true, "version": 1, "receipt_retention_seconds": 600}
	for _, test := range []struct {
		name                         string
		optIn, workflowOnly          bool
		advertise, confirm, listFlag bool
		argumentsV1, argumentsV2     bool
		replyArguments               bool
		offered                      []string
		delivery, arguments          bool
	}{
		{name: "binary worker", advertise: true, confirm: true, listFlag: true, argumentsV1: true, argumentsV2: true, replyArguments: true,
			offered: []string{activityDeliveryCapability}, delivery: true},
		{name: "v2 arguments", optIn: true, advertise: true, confirm: true, listFlag: true, argumentsV1: true, argumentsV2: true, replyArguments: true,
			offered: []string{activityDeliveryCapability, v2}, delivery: true, arguments: true},
		{name: "v1 arguments", optIn: true, advertise: true, confirm: true, listFlag: true, argumentsV1: true, replyArguments: true,
			offered: []string{activityDeliveryCapability, v1}, delivery: true, arguments: true},
		{name: "arguments not confirmed", optIn: true, advertise: true, confirm: true, listFlag: true, argumentsV2: true,
			offered: []string{activityDeliveryCapability, v2}, delivery: true},
		{name: "arguments not advertised", optIn: true, advertise: true, confirm: true, listFlag: true, replyArguments: true,
			offered: []string{activityDeliveryCapability}, delivery: true},
		{name: "delivery not advertised", optIn: true, listFlag: true, argumentsV2: true, replyArguments: true},
		{name: "delivery not confirmed", optIn: true, advertise: true, listFlag: true, argumentsV2: true, replyArguments: true,
			offered: []string{activityDeliveryCapability, v2}},
		{name: "flags not listed", optIn: true, advertise: true, confirm: true, argumentsV2: true, replyArguments: true,
			offered: []string{activityDeliveryCapability, v2}},
		{name: "workflow worker", optIn: true, workflowOnly: true, advertise: true, confirm: true, listFlag: true, argumentsV2: true, replyArguments: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			var offered []string
			var polls [][]byte
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				body, _ := io.ReadAll(r.Body)
				advertised := map[string]any{"worker_deregistration_fencing": map[string]bool{"supported": true}}
				if test.advertise {
					advertised[activityDeliveryCapability] = delivery
				}
				if test.argumentsV1 {
					advertised[v1] = avroJSONDescriptor
				}
				if test.argumentsV2 {
					advertised[v2] = avroJSONDescriptorV2
				}
				switch r.URL.Path {
				case "/api/cluster/info":
					_ = json.NewEncoder(w).Encode(map[string]any{
						"worker_protocol": map[string]any{"version": protocolVersion, "server_capabilities": advertised},
					})
				case "/api/worker/register":
					var offer struct {
						Capabilities []string `json:"capabilities"`
					}
					_ = json.Unmarshal(body, &offer)
					offered = offer.Capabilities
					reply := map[string]any{}
					if test.confirm {
						reply[activityDeliveryCapability] = delivery
					}
					if test.replyArguments {
						reply[v1], reply[v2] = advertised[v1], advertised[v2]
					}
					receipt := workerReceipt()
					receipt["server_capabilities"] = reply
					receipt["capabilities"] = []string{}
					if test.listFlag {
						receipt["capabilities"] = offer.Capabilities
					}
					w.WriteHeader(http.StatusCreated)
					_ = json.NewEncoder(w).Encode(receipt)
				case "/api/worker/activity-tasks/poll", workflowTaskPath + "/poll":
					polls = append(polls, body)
					_, _ = io.WriteString(w, `{"task":null}`)
				default:
					t.Errorf("unexpected worker request %s", r.URL.Path)
				}
			}))
			defer server.Close()
			registry := &Registry{}
			if test.workflowOnly {
				registry = avroJSONWorkflowRegistry(t, false)
			} else if err := RegisterActivity(registry, durableworkflow.Activity[input, string]("example.echo"),
				func(context.Context, input) (string, error) { return "", nil }); err != nil {
				t.Fatal(err)
			}
			registration, err := Register(t.Context(), registry, Config{
				Endpoint: server.URL, WorkerID: "fixture-worker", TaskQueue: "queue", AvroJSON: test.optIn,
			})
			if err != nil {
				t.Fatal(err)
			}
			var negotiated []string
			for _, flag := range offered {
				if flag == activityDeliveryCapability || flag == v1 || flag == v2 {
					negotiated = append(negotiated, flag)
				}
			}
			if !slices.Equal(negotiated, test.offered) {
				t.Fatalf("offered %v, want %v", negotiated, test.offered)
			}
			if registration.activityDelivery != test.delivery || registration.avroJSONArguments != test.arguments {
				t.Fatalf("delivery=%t arguments=%t", registration.activityDelivery, registration.avroJSONArguments)
			}
			if test.workflowOnly {
				return
			}
			if _, err := registration.RunOneActivity(t.Context()); err != nil {
				t.Fatal(err)
			}
			var poll struct {
				Token string `json:"registration_token"`
			}
			if len(polls) != 1 || json.Unmarshal(polls[0], &poll) != nil || (poll.Token == fixtureFence) != test.arguments {
				t.Fatalf("poll %s; want the token %t", polls, test.arguments)
			}
		})
	}
}
