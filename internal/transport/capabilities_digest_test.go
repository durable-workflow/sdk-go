package transport

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
)

// fixtureCapabilities is one version of a Server's capabilities, padded like
// the real object so the elided answers are measurably smaller.
func fixtureCapabilities(version int) map[string]any {
	return map[string]any{
		"activity_lease_renewal": true,
		"version":                version,
		"padding":                strings.Repeat("c", 4096),
	}
}

// fixtureDigest is the Server's digest: sha256 of the compact JSON.
func fixtureDigest(capabilities map[string]any) string {
	encoded, err := json.Marshal(capabilities)
	if err != nil {
		panic(err)
	}
	sum := sha256.Sum256(encoded)
	return capabilitiesPrefix + hex.EncodeToString(sum[:])
}

// writeDigestAnswer applies the Server's digest layer to payload, whose
// server_capabilities copies (top level and up to two objects deep) are
// capabilities, and writes it.
func writeDigestAnswer(w http.ResponseWriter, r *http.Request, status int, payload map[string]any, capabilities map[string]any) {
	digest := fixtureDigest(capabilities)
	sent, optedIn := r.Header[http.CanonicalHeaderKey(CapabilitiesDigestHeader)]
	if optedIn {
		var replacement any = digest
		if sent[0] != digest {
			tagged := map[string]any{"digest": digest}
			for key, value := range capabilities {
				tagged[key] = value
			}
			replacement = tagged
		}
		replaceFixtureCopies(payload, replacement, 1)
		w.Header().Set(CapabilitiesDigestHeader, digest)
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

func replaceFixtureCopies(payload map[string]any, replacement any, depth int) {
	for key, value := range payload {
		if key == capabilitiesField {
			payload[key] = replacement
		} else if nested, ok := value.(map[string]any); ok && depth < capabilitiesMaxDepth {
			replaceFixtureCopies(nested, replacement, depth+1)
		}
	}
}

// carriedAnswer is a completion answer that carries both polls.
func carriedAnswer(version int, capabilities map[string]any) map[string]any {
	return map[string]any{
		"recorded":            true,
		"answered_version":    version,
		"server_capabilities": capabilities,
		"activity_poll":       map[string]any{"answer": map[string]any{"task": nil, "server_capabilities": capabilities}},
		"workflow_poll":       map[string]any{"answer": map[string]any{"task": nil, "server_capabilities": capabilities}},
	}
}

type fixtureCapabilitiesStruct struct {
	Version int  `json:"version"`
	Renewal bool `json:"activity_lease_renewal"`
}

// decodedAnswer decodes capabilities into structs, as registration does: a
// digest string in their place fails to decode.
type decodedAnswer struct {
	Recorded           bool                      `json:"recorded"`
	AnsweredVersion    int                       `json:"answered_version"`
	ServerCapabilities fixtureCapabilitiesStruct `json:"server_capabilities"`
	ActivityPoll       struct {
		Answer struct {
			ServerCapabilities fixtureCapabilitiesStruct `json:"server_capabilities"`
		} `json:"answer"`
	} `json:"activity_poll"`
	WorkflowPoll struct {
		Answer struct {
			ServerCapabilities fixtureCapabilitiesStruct `json:"server_capabilities"`
		} `json:"answer"`
	} `json:"workflow_poll"`
}

func (answer decodedAnswer) versions() [3]int {
	return [3]int{answer.ServerCapabilities.Version, answer.ActivityPoll.Answer.ServerCapabilities.Version,
		answer.WorkflowPoll.Answer.ServerCapabilities.Version}
}

const completePath = "/api/worker/workflow-tasks/task-1/complete"

func newDigestTransport(t *testing.T, endpoint string) *HTTP {
	t.Helper()
	sdk, err := New(Config{Endpoint: endpoint, Plane: "worker"})
	if err != nil {
		t.Fatal(err)
	}
	return sdk
}

func workerRequest(ctx context.Context, sdk *HTTP, path string, output any) error {
	return sdk.Request(ctx, "fixture worker request", http.MethodPost, path, workerProtocolHeader, "1.0", map[string]any{}, output)
}

// recorder keeps the digest header and the response size of each request.
type recorder struct {
	mu      sync.Mutex
	headers []string
	bytes   []int
}

func (rec *recorder) wrap(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		header := "<absent>"
		if values, ok := r.Header[http.CanonicalHeaderKey(CapabilitiesDigestHeader)]; ok {
			header = values[0]
		}
		counted := &countingWriter{ResponseWriter: w}
		next(counted, r)
		rec.mu.Lock()
		rec.headers = append(rec.headers, header)
		rec.bytes = append(rec.bytes, counted.n)
		rec.mu.Unlock()
	}
}

type countingWriter struct {
	http.ResponseWriter
	n int
}

func (w *countingWriter) Write(data []byte) (int, error) {
	n, err := w.ResponseWriter.Write(data)
	w.n += n
	return n, err
}

func TestWorkerRequestsSendTheDigestAndRestoreElidedCapabilities(t *testing.T) {
	capabilities := fixtureCapabilities(1)
	rec := &recorder{}
	server := httptest.NewServer(rec.wrap(func(w http.ResponseWriter, r *http.Request) {
		writeDigestAnswer(w, r, http.StatusOK, carriedAnswer(1, capabilities), capabilities)
	}))
	defer server.Close()
	sdk := newDigestTransport(t, server.URL)
	ctx := context.Background()

	for range 3 {
		var answer decodedAnswer
		if err := workerRequest(ctx, sdk, completePath, &answer); err != nil {
			t.Fatal(err)
		}
		if !answer.Recorded || answer.versions() != [3]int{1, 1, 1} || !answer.ServerCapabilities.Renewal {
			t.Fatalf("answer = %+v, want restored capabilities in every copy", answer)
		}
	}
	digest := fixtureDigest(capabilities)
	if got := strings.Join(rec.headers, ","); got != "none,"+digest+","+digest {
		t.Fatalf("digest headers = %s, want none then the learned digest", got)
	}
	if rec.bytes[1]*4 > rec.bytes[0] || rec.bytes[2] != rec.bytes[1] {
		t.Fatalf("response bytes = %v, want elided answers far smaller than the first", rec.bytes)
	}

	// The tagged copy's digest member never reaches a decoder.
	sdk = newDigestTransport(t, server.URL)
	var raw map[string]any
	if err := workerRequest(ctx, sdk, completePath, &raw); err != nil {
		t.Fatal(err)
	}
	encoded, _ := json.Marshal(raw)
	if bytes.Contains(encoded, []byte(`"digest"`)) || bytes.Contains(encoded, []byte(capabilitiesPrefix)) {
		t.Fatalf("answer kept a digest: %s", encoded)
	}
	if err := workerRequest(ctx, sdk, completePath, &raw); err != nil {
		t.Fatal(err)
	}
	reencoded, _ := json.Marshal(raw)
	if !bytes.Equal(encoded, reencoded) {
		t.Fatal("an elided answer decoded differently from the tagged answer")
	}
}

func TestOnlyWorkerPlaneRequestsSendTheDigest(t *testing.T) {
	capabilities := fixtureCapabilities(1)
	rec := &recorder{}
	server := httptest.NewServer(rec.wrap(func(w http.ResponseWriter, r *http.Request) {
		writeDigestAnswer(w, r, http.StatusOK, carriedAnswer(1, capabilities), capabilities)
	}))
	defer server.Close()
	sdk := newDigestTransport(t, server.URL)
	ctx := context.Background()
	var answer decodedAnswer
	if err := sdk.Request(ctx, "discover", http.MethodGet, discoveryPath, "", "", nil, &answer); err != nil {
		t.Fatal(err)
	}
	if err := sdk.Request(ctx, "control", http.MethodPost, "/api/workflows", "X-Durable-Workflow-Control-Plane-Version", "2", map[string]any{}, &answer); err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(rec.headers, ","); got != "<absent>,<absent>" {
		t.Fatalf("digest headers = %s, want none on discovery and control-plane requests", got)
	}
	// A transport built without New (no digest state) never opts in.
	bare := &HTTP{endpoint: server.URL, http: server.Client()}
	if err := workerRequest(ctx, bare, completePath, &answer); err != nil {
		t.Fatal(err)
	}
	if rec.headers[2] != "<absent>" || answer.versions() != [3]int{1, 1, 1} {
		t.Fatalf("bare transport sent %s and decoded %v", rec.headers[2], answer.versions())
	}
}

func TestOlderServersAnswerInFullUnchanged(t *testing.T) {
	capabilities := fixtureCapabilities(1)
	rec := &recorder{}
	server := httptest.NewServer(rec.wrap(func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(carriedAnswer(1, capabilities))
	}))
	defer server.Close()
	sdk := newDigestTransport(t, server.URL)
	for range 2 {
		var answer decodedAnswer
		if err := workerRequest(context.Background(), sdk, completePath, &answer); err != nil {
			t.Fatal(err)
		}
		if answer.versions() != [3]int{1, 1, 1} {
			t.Fatalf("versions = %v", answer.versions())
		}
	}
	if got := strings.Join(rec.headers, ","); got != "none,none" {
		t.Fatalf("digest headers = %s, want none until a tagged copy arrives", got)
	}
}

func TestChangedCapabilitiesAreLearnedFromATaggedCopy(t *testing.T) {
	var version atomic.Int32
	version.Store(1)
	rec := &recorder{}
	server := httptest.NewServer(rec.wrap(func(w http.ResponseWriter, r *http.Request) {
		current := int(version.Load())
		capabilities := fixtureCapabilities(current)
		writeDigestAnswer(w, r, http.StatusOK, carriedAnswer(current, capabilities), capabilities)
	}))
	defer server.Close()
	sdk := newDigestTransport(t, server.URL)
	ctx := context.Background()
	check := func(want int) {
		t.Helper()
		var answer decodedAnswer
		if err := workerRequest(ctx, sdk, completePath, &answer); err != nil {
			t.Fatal(err)
		}
		if answer.versions() != [3]int{want, want, want} {
			t.Fatalf("versions = %v, want %d", answer.versions(), want)
		}
	}
	check(1)
	check(1)
	version.Store(2)
	check(2)
	check(2)
	d1, d2 := fixtureDigest(fixtureCapabilities(1)), fixtureDigest(fixtureCapabilities(2))
	if got := strings.Join(rec.headers, ","); got != strings.Join([]string{"none", d1, d1, d2}, ",") {
		t.Fatalf("digest headers = %s", got)
	}
}

// A completion sent under D1 is still in flight when a poll moves the
// transport to D2. Its D1 answer resolves against the pair it was sent with.
func TestEachAnswerResolvesAgainstItsOwnRequest(t *testing.T) {
	v1, v2 := fixtureCapabilities(1), fixtureCapabilities(2)
	release := make(chan struct{})
	arrived := make(chan struct{})
	var upgraded atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/api/worker/slow/complete":
			// An old instance, still at D1.
			close(arrived)
			<-release
			writeDigestAnswer(w, r, http.StatusOK, carriedAnswer(1, v1), v1)
		case upgraded.Load():
			writeDigestAnswer(w, r, http.StatusOK, carriedAnswer(2, v2), v2)
		default:
			writeDigestAnswer(w, r, http.StatusOK, carriedAnswer(1, v1), v1)
		}
	}))
	defer server.Close()
	sdk := newDigestTransport(t, server.URL)
	ctx := context.Background()
	var answer decodedAnswer
	if err := workerRequest(ctx, sdk, completePath, &answer); err != nil {
		t.Fatal(err)
	}
	slow := make(chan decodedAnswer, 1)
	failed := make(chan error, 1)
	go func() {
		var answer decodedAnswer
		if err := workerRequest(ctx, sdk, "/api/worker/slow/complete", &answer); err != nil {
			failed <- err
			return
		}
		slow <- answer
	}()
	<-arrived
	upgraded.Store(true)
	if err := workerRequest(ctx, sdk, completePath, &answer); err != nil || answer.versions() != [3]int{2, 2, 2} {
		t.Fatalf("poll after the upgrade = %v, %v", answer.versions(), err)
	}
	if sdk.capabilities.capture().digest != fixtureDigest(v2) {
		t.Fatal("the transport did not learn D2")
	}
	close(release)
	select {
	case err := <-failed:
		t.Fatalf("the D1 answer was rejected after the switch to D2: %v", err)
	case answer := <-slow:
		if answer.versions() != [3]int{1, 1, 1} {
			t.Fatalf("D1 answer restored %v, want the D1 capabilities", answer.versions())
		}
	}
	if sdk.capabilities.capture().digest != fixtureDigest(v2) {
		t.Fatal("a D1 answer moved the transport back from D2")
	}
}

// A digest the transport cannot resolve keeps the answer (the completion is
// never repeated), reads cluster/info in its place and forgets the digest.
// This Server is older than Native 3.72.0: cluster/info has only
// server_capabilities, which stands in.
func TestUnknownDigestKeepsTheAnswerAndReadsClusterInfo(t *testing.T) {
	capabilities := fixtureCapabilities(1)
	discovered := fixtureCapabilities(7)
	var completions, discoveries atomic.Int32
	var discoveryFails, refuse atomic.Bool
	rec := &recorder{}
	server := httptest.NewServer(rec.wrap(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case discoveryPath:
			discoveries.Add(1)
			if _, sent := r.Header[http.CanonicalHeaderKey(CapabilitiesDigestHeader)]; sent {
				t.Error("cluster/info was read with the digest header")
			}
			if discoveryFails.Load() {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"worker_protocol": map[string]any{"server_capabilities": discovered}})
		case completePath:
			completions.Add(1)
			unknown := capabilitiesPrefix + strings.Repeat("0", 64)
			payload := carriedAnswer(1, nil)
			replaceFixtureCopies(payload, unknown, 1)
			status := http.StatusOK
			if refuse.Load() {
				status = http.StatusConflict
				payload = map[string]any{"reason": "lease_expired", "server_capabilities": unknown}
			}
			w.WriteHeader(status)
			_ = json.NewEncoder(w).Encode(payload)
		default:
			writeDigestAnswer(w, r, http.StatusOK, carriedAnswer(1, capabilities), capabilities)
		}
	}))
	defer server.Close()
	sdk := newDigestTransport(t, server.URL)
	ctx := context.Background()
	learn := func() {
		t.Helper()
		var answer decodedAnswer
		if err := workerRequest(ctx, sdk, "/api/worker/heartbeat", &answer); err != nil {
			t.Fatal(err)
		}
		if sdk.capabilities.capture().header() != fixtureDigest(capabilities) {
			t.Fatal("the transport did not learn the digest")
		}
	}

	learn()
	var answer decodedAnswer
	if err := workerRequest(ctx, sdk, completePath, &answer); err != nil {
		t.Fatalf("an unknown digest failed a committed completion: %v", err)
	}
	if !answer.Recorded || answer.versions() != [3]int{7, 7, 7} {
		t.Fatalf("answer = %+v, want the cluster/info capabilities in every copy", answer)
	}
	if completions.Load() != 1 || discoveries.Load() != 1 {
		t.Fatalf("completions = %d, discoveries = %d, want 1 and 1", completions.Load(), discoveries.Load())
	}
	if sdk.capabilities.capture().header() != "none" {
		t.Fatal("the transport kept the digest after an unknown one")
	}

	// Without cluster/info, the answer is still used, without capabilities.
	learn()
	discoveryFails.Store(true)
	answer = decodedAnswer{}
	var raw map[string]json.RawMessage
	if err := workerRequest(ctx, sdk, completePath, &raw); err != nil {
		t.Fatalf("an unknown digest failed a committed completion: %v", err)
	}
	if _, kept := raw[capabilitiesField]; kept || string(raw["recorded"]) != "true" {
		t.Fatalf("answer = %s, want the outcome without the unknown copy", raw)
	}
	if sdk.capabilities.capture().header() != "none" || completions.Load() != 2 {
		t.Fatal("the transport kept the digest or repeated the completion")
	}

	// In an error answer the copy is dropped and cluster/info is not read.
	learn()
	refuse.Store(true)
	before := discoveries.Load()
	err := workerRequest(ctx, sdk, completePath, &answer)
	var failure *Error
	if !errors.As(err, &failure) || failure.Code != "lease_expired" || failure.StatusCode != http.StatusConflict {
		t.Fatalf("refusal = %v, want the lease_expired refusal", err)
	}
	if discoveries.Load() != before || completions.Load() != 3 || sdk.capabilities.capture().header() != "none" {
		t.Fatal("an error answer read cluster/info, repeated the request or kept the digest")
	}
}

// answerCapabilitiesServer answers a completion with the digest string
// unknown, which the transport did not send, and cluster/info with the full
// set (version 9) and the answer capabilities answer under digest. Other
// worker requests are answered with answer under the digest layer.
func answerCapabilitiesServer(t *testing.T, rec *recorder, unknown string, answer map[string]any, digest string) *httptest.Server {
	t.Helper()
	full := fixtureCapabilities(9)
	full["workflow_task_turns"] = map[string]any{"supported": true, "minimum_protocol_version": "1.24"}
	server := httptest.NewServer(rec.wrap(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case discoveryPath:
			_ = json.NewEncoder(w).Encode(map[string]any{"worker_protocol": map[string]any{
				"server_capabilities":        full,
				"answer_capabilities":        answer,
				"answer_capabilities_digest": digest,
			}})
		case completePath:
			payload := carriedAnswer(1, nil)
			replaceFixtureCopies(payload, unknown, 1)
			_ = json.NewEncoder(w).Encode(payload)
		default:
			writeDigestAnswer(w, r, http.StatusOK, carriedAnswer(1, answer), answer)
		}
	}))
	t.Cleanup(server.Close)
	return server
}

// From Native 3.72.0, cluster/info publishes answer_capabilities, the object
// a digest names. It stands in for a digest the transport cannot resolve,
// not server_capabilities, the full set. Its digest is another one here, so
// the transport forgets the held digest.
func TestUnknownDigestTakesTheAnswerCapabilities(t *testing.T) {
	answer := fixtureCapabilities(7)
	rec := &recorder{}
	unknown := capabilitiesPrefix + strings.Repeat("0", 64)
	server := answerCapabilitiesServer(t, rec, unknown, answer, fixtureDigest(fixtureCapabilities(8)))
	sdk := newDigestTransport(t, server.URL)
	ctx := context.Background()
	var decoded decodedAnswer
	if err := workerRequest(ctx, sdk, "/api/worker/heartbeat", &decoded); err != nil {
		t.Fatal(err)
	}
	var raw map[string]json.RawMessage
	if err := workerRequest(ctx, sdk, completePath, &raw); err != nil {
		t.Fatalf("an unknown digest failed a committed completion: %v", err)
	}
	var restored decodedAnswer
	if err := json.Unmarshal(mustJSON(t, raw), &restored); err != nil {
		t.Fatal(err)
	}
	if restored.versions() != [3]int{7, 7, 7} {
		t.Fatalf("versions = %v, want the answer capabilities in every copy", restored.versions())
	}
	if bytes.Contains(raw[capabilitiesField], []byte("workflow_task_turns")) {
		t.Fatalf("server_capabilities = %s, want the answer capabilities, not the full set", raw[capabilitiesField])
	}
	if err := workerRequest(ctx, sdk, "/api/worker/heartbeat", &decoded); err != nil {
		t.Fatal(err)
	}
	want := "none," + fixtureDigest(answer) + ",<absent>,none"
	if got := strings.Join(rec.headers, ","); got != want {
		t.Fatalf("digest headers = %s, want %s", got, want)
	}
}

// When answer_capabilities_digest is the digest the transport could not
// resolve, the transport holds that pair, and the next request sends it.
func TestUnknownDigestHoldsTheNamedAnswerCapabilities(t *testing.T) {
	learned := fixtureCapabilities(1)
	answer := fixtureCapabilities(7)
	rec := &recorder{}
	server := answerCapabilitiesServer(t, rec, fixtureDigest(answer), answer, fixtureDigest(answer))
	sdk := newDigestTransport(t, server.URL)
	sdk.capabilities.learn(capabilitiesPair{digest: fixtureDigest(learned), block: mustJSON(t, learned)})
	ctx := context.Background()
	var decoded decodedAnswer
	if err := workerRequest(ctx, sdk, completePath, &decoded); err != nil {
		t.Fatalf("an unknown digest failed a committed completion: %v", err)
	}
	if decoded.versions() != [3]int{7, 7, 7} {
		t.Fatalf("versions = %v, want the answer capabilities in every copy", decoded.versions())
	}
	if held := sdk.capabilities.capture(); held.digest != fixtureDigest(answer) || !bytes.Equal(held.block, mustJSON(t, answer)) {
		t.Fatalf("held %s, want the answer capabilities under their digest", held.header())
	}
	decoded = decodedAnswer{}
	if err := workerRequest(ctx, sdk, "/api/worker/heartbeat", &decoded); err != nil {
		t.Fatal(err)
	}
	if decoded.versions() != [3]int{7, 7, 7} {
		t.Fatalf("heartbeat versions = %v, want the held capabilities", decoded.versions())
	}
	want := fixtureDigest(learned) + ",<absent>," + fixtureDigest(answer)
	if got := strings.Join(rec.headers, ","); got != want {
		t.Fatalf("digest headers = %s, want %s", got, want)
	}
}

// A malformed answer_capabilities_digest is not held; the object still
// stands in.
func TestUnknownDigestDoesNotHoldAMalformedDigest(t *testing.T) {
	answer := fixtureCapabilities(7)
	rec := &recorder{}
	server := answerCapabilitiesServer(t, rec, fixtureDigest(answer), answer, strings.ToUpper(fixtureDigest(answer)))
	sdk := newDigestTransport(t, server.URL)
	ctx := context.Background()
	var decoded decodedAnswer
	if err := workerRequest(ctx, sdk, completePath, &decoded); err != nil {
		t.Fatalf("an unknown digest failed a committed completion: %v", err)
	}
	if decoded.versions() != [3]int{7, 7, 7} {
		t.Fatalf("versions = %v, want the answer capabilities in every copy", decoded.versions())
	}
	if sdk.capabilities.capture().header() != "none" {
		t.Fatal("the transport held a malformed digest")
	}
}

func TestWellFormedDigest(t *testing.T) {
	for digest, want := range map[string]bool{
		fixtureDigest(fixtureCapabilities(1)):                  true,
		strings.ToUpper(fixtureDigest(fixtureCapabilities(1))): false,
		capabilitiesPrefix + strings.Repeat("0", 63):           false,
		capabilitiesPrefix + strings.Repeat("g", 64):           false,
		"sha512:" + strings.Repeat("0", 64):                    false,
		"":                                                     false,
	} {
		if got := wellFormedDigest(digest); got != want {
			t.Errorf("wellFormedDigest(%q) = %v, want %v", digest, got, want)
		}
	}
}

func mustJSON(t *testing.T, value any) []byte {
	t.Helper()
	encoded, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return encoded
}

// The worker runs workflow and activity pollers concurrently while the
// Server's capabilities change (two instances during a rolling deploy).
// Every answer must restore the capabilities of the instance that wrote it.
func TestConcurrentRequestsAcrossChangingCapabilities(t *testing.T) {
	versions := map[int]map[string]any{}
	for version := 1; version <= 4; version++ {
		versions[version] = fixtureCapabilities(version)
	}
	var newest atomic.Int32
	newest.Store(1)
	var served atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		count := served.Add(1)
		if count%40 == 0 && newest.Load() < 4 {
			newest.Add(1)
		}
		// Alternate between the newest instance and the one before it.
		version := int(newest.Load())
		if count%3 == 0 && version > 1 {
			version--
		}
		capabilities := versions[version]
		writeDigestAnswer(w, r, http.StatusOK, carriedAnswer(version, capabilities), capabilities)
	}))
	defer server.Close()
	sdk := newDigestTransport(t, server.URL)
	// The poll transport is a copy sharing the digest, as WithMinimumTimeout makes.
	copied := *sdk
	poll := &copied
	var wg sync.WaitGroup
	errs := make(chan error, 16)
	for worker := range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			transport := sdk
			if worker%2 == 0 {
				transport = poll
			}
			for request := range 25 {
				var answer decodedAnswer
				if err := workerRequest(context.Background(), transport, completePath, &answer); err != nil {
					errs <- err
					return
				}
				want := answer.AnsweredVersion
				if answer.versions() != [3]int{want, want, want} {
					errs <- fmt.Errorf("worker %d request %d restored %v for an answer written at version %d",
						worker, request, answer.versions(), want)
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
}

func TestRestoreCapabilitiesLeavesOtherBodiesAlone(t *testing.T) {
	block := json.RawMessage(`{"version":1}`)
	sent := capabilitiesPair{digest: "sha256:d1", block: block}
	for name, body := range map[string]string{
		"full object":       `{"server_capabilities":{"version":1}, "x": 1}`,
		"non-digest string": `{"server_capabilities":"unavailable"}`,
		"array body":        `["server_capabilities"]`,
		"html":              `<html>"server_capabilities"</html>`,
		"malformed":         `{"server_capabilities":"sha256:d1"`,
		"no field":          `{"task":null}`,
		"in an array":       `{"list":[{"server_capabilities":"sha256:d1"}]}`,
		"deeper than three": `{"a":{"b":{"c":{"server_capabilities":"sha256:d1"}}}}`,
		"untagged digest":   `{"server_capabilities":{"digest":"md5:x","version":1}}`,
	} {
		result := restoreCapabilities([]byte(body), sent, unknownReport, nil)
		if result.body != nil || result.learned != nil || result.unknown != "" {
			t.Errorf("%s: restore = %+v, want no change", name, result)
		}
	}
}

func TestRestoreCapabilitiesDepthAndTaggedCopies(t *testing.T) {
	sent := capabilitiesPair{digest: "sha256:d1", block: json.RawMessage(`{"version":1}`)}
	body := `{"server_capabilities":"sha256:d1","payload":"<a&b>",` +
		`"activity_poll":{"answer":{"server_capabilities":"sha256:d1","task":{"server_capabilities":"sha256:d1"}}},` +
		`"workflow_poll":{"answer":{"server_capabilities":{"digest":"sha256:d2","version":2}}},` +
		`"other":{"server_capabilities":"sha256:d2"}}`
	result := restoreCapabilities([]byte(body), sent, unknownReport, nil)
	if result.unknown != "" || result.learned == nil || result.learned.digest != "sha256:d2" ||
		string(result.learned.block) != `{"version":2}` {
		t.Fatalf("restore = %+v", result)
	}
	want := `{"activity_poll":{"answer":{"server_capabilities":{"version":1},"task":{"server_capabilities":"sha256:d1"}}},` +
		`"other":{"server_capabilities":{"version":2}},"payload":"<a&b>","server_capabilities":{"version":1},` +
		`"workflow_poll":{"answer":{"server_capabilities":{"version":2}}}}`
	if string(result.body) != want {
		t.Fatalf("restored\n%s\nwant\n%s", result.body, want)
	}

	// Before any tagged copy every digest string is unknown.
	if result := restoreCapabilities([]byte(`{"server_capabilities":"sha256:d1"}`), capabilitiesPair{}, unknownReport, nil); result.unknown != "sha256:d1" || result.body != nil {
		t.Fatalf("restore without a pair = %+v", result)
	}
	if got := (capabilitiesPair{}).header(); got != "none" {
		t.Fatalf("empty pair header = %q", got)
	}
}

// A registration answer acknowledges the worker's manifest in its own copy
// of the capabilities, which the Server neither elides nor tags. The worker
// adopts discovery's copy when the answer names its digest as current, so
// its first polls are elided too.
func TestRegistrationCopyAdoptsTheDiscoveredCapabilities(t *testing.T) {
	capabilities := fixtureCapabilities(1)
	acknowledged := fixtureCapabilities(1)
	acknowledged["continue_as_new_target_build"] = true
	full := fixtureCapabilities(1)
	full["workflow_task_turns"] = map[string]any{"supported": true}
	for name, protocol := range map[string]map[string]any{
		"current": {"server_capabilities": capabilities},
		"stale":   {"server_capabilities": fixtureCapabilities(2)},
		// From Native 3.72.0 the digest names answer_capabilities, which
		// can be smaller than the full set.
		"answer capabilities": {"server_capabilities": full, "answer_capabilities": capabilities,
			"answer_capabilities_digest": fixtureDigest(capabilities)},
		"stale answer capabilities": {"server_capabilities": capabilities, "answer_capabilities": fixtureCapabilities(2)},
	} {
		t.Run(name, func(t *testing.T) {
			rec := &recorder{}
			server := httptest.NewServer(rec.wrap(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case discoveryPath:
					w.Header().Set("Content-Type", "application/json")
					// Discovery is indented here; the digest covers the compact JSON.
					encoded, _ := json.MarshalIndent(map[string]any{"worker_protocol": protocol}, "", "  ")
					_, _ = w.Write(encoded)
				case "/api/worker/register":
					w.Header().Set(CapabilitiesDigestHeader, fixtureDigest(capabilities))
					w.Header().Set("Content-Type", "application/json")
					_ = json.NewEncoder(w).Encode(map[string]any{"server_capabilities": acknowledged})
				default:
					writeDigestAnswer(w, r, http.StatusOK, carriedAnswer(1, capabilities), capabilities)
				}
			}))
			defer server.Close()
			sdk := newDigestTransport(t, server.URL)
			ctx := context.Background()
			var discovery map[string]any
			if err := sdk.Request(ctx, "discover", http.MethodGet, discoveryPath, "", "", nil, &discovery); err != nil {
				t.Fatal(err)
			}
			var registered struct {
				ServerCapabilities map[string]any `json:"server_capabilities"`
			}
			if err := workerRequest(ctx, sdk, "/api/worker/register", &registered); err != nil {
				t.Fatal(err)
			}
			if registered.ServerCapabilities["continue_as_new_target_build"] != true {
				t.Fatalf("registration capabilities = %v", registered.ServerCapabilities)
			}
			var answer decodedAnswer
			if err := workerRequest(ctx, sdk, completePath, &answer); err != nil {
				t.Fatal(err)
			}
			if answer.versions() != [3]int{1, 1, 1} {
				t.Fatalf("versions = %v", answer.versions())
			}
			want := "<absent>,none," + fixtureDigest(capabilities)
			if strings.HasPrefix(name, "stale") {
				want = "<absent>,none,none"
			}
			if got := strings.Join(rec.headers, ","); got != want {
				t.Fatalf("digest headers = %s, want %s", got, want)
			}
		})
	}
}
