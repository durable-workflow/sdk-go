package worker

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/fstest"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/internal/transport"
	"go.durable-workflow.com/sdk/payload"
	"go.durable-workflow.com/sdk/workflow"
)

func TestActivityHistoryFetchAndOfflineReplayAgree(t *testing.T) {
	t.Run("ordinary", func(t *testing.T) { testActivityHistoryFetchAndOfflineReplay(t, false) })
	t.Run("protected", func(t *testing.T) { testActivityHistoryFetchAndOfflineReplay(t, true) })
}

func TestReplayExportVerifiesReferencedResultsBeforeWorkflowCode(t *testing.T) {
	const terminalID = "ep_01M6AMBC6WGHS4SECC1QCWFC39"
	const markerID = "ep_01M6AMBC6WGHS4SECC1QCWFC40"
	data, err := os.ReadFile("../testdata/replay-regressions/referenced-export-results.json")
	if err != nil {
		t.Fatal(err)
	}
	var fixture struct {
		Export   json.RawMessage   `json:"export"`
		Objects  map[string]string `json:"objects"`
		Expected int64             `json:"expected"`
	}
	if err := json.Unmarshal(data, &fixture); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name      string
		corruptID string
		mismatch  bool
		wantError string
	}{
		{name: "matching references"},
		{name: "corrupt completion", corruptID: terminalID, wantError: "external_payload_integrity_mismatch"},
		{name: "corrupt side effect", corruptID: markerID, wantError: "decode SideEffectRecorded payload at history sequence 3: external_payload_integrity_mismatch"},
		{name: "different object with identical bytes", mismatch: true, wantError: "inconsistent Avro completion"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wire := fixture.Export
			objects := make(map[string][]byte, len(fixture.Objects))
			for id, blob := range fixture.Objects {
				objects[id] = []byte(blob)
			}
			if tc.corruptID != "" {
				objects[tc.corruptID][0] ^= 1
			}
			if tc.mismatch {
				// The output summary precedes the terminal event. Give the
				// summary an equally valid reference with the same contents.
				wire = bytes.Replace(wire, []byte(terminalID), []byte(markerID), 1)
				delete(objects, terminalID)
			}
			var registry Registry
			var workflows, effects atomic.Int32
			if err := RegisterWorkflow(&registry, dw.Workflow[dw.Unit, int64]("fixture.referenced-results"),
				func(ctx workflow.Context, _ dw.Unit) (int64, error) {
					workflows.Add(1)
					value, err := workflow.SideEffect(ctx, func() (int64, error) {
						effects.Add(1)
						return 0, errors.New("recorded side effect ran again")
					})
					if err == nil && value != fixture.Expected {
						return 0, fmt.Errorf("side effect returned %d, want %d", value, fixture.Expected)
					}
					return value, err
				}); err != nil {
				t.Fatal(err)
			}
			err := ReplayExportWithOptions(t.Context(), &registry, wire, ReplayOptions{ExternalPayloads: objects})
			if tc.wantError != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantError) || workflows.Load() != 0 {
					t.Fatalf("invalid export was used: workflows=%d err=%v", workflows.Load(), err)
				}
			} else if err != nil || workflows.Load() != 1 || effects.Load() != 0 {
				t.Fatalf("verified export did not replay: workflows=%d effects=%d err=%v", workflows.Load(), effects.Load(), err)
			}
		})
	}
}

func testActivityHistoryFetchAndOfflineReplay(t *testing.T, protected bool) {
	const (
		referenceID = "ep_01M6AMBC6WGHS4SECC1QCWFC39"
		inputID     = "ep_01M6AMBC6WGHS4SECC1QCWFC40"
		activityID  = "ep_01M6AMBC6WGHS4SECC1QCWFC41"
		outputID    = "ep_01M6AMBC6WGHS4SECC1QCWFC42"
	)
	const result = "recorded activity result"
	type activityInput struct{ Value string }
	expectedInput := activityInput{Value: "retained"}
	start := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	plainResult := encodeHistoryValue(t, result)
	workflowArgs := encodeHistoryValue(t, []any{dw.Unit{}})
	activityArgs := encodeHistoryValue(t, []any{expectedInput})
	blob, workflowOutput := plainResult, plainResult
	var reader replayPayloadReader
	protector := replayFixtureProtector{frames: make(map[payload.Boundary][]byte)}
	if protected {
		reader = replayPayloadReader{namespace: replayFixtureNamespace, codec: payload.Codec{Protector: &protector}}
		workflowArgs = protector.frame(t, payload.WorkflowInput, workflowArgs)
		activityArgs = protector.frame(t, payload.ActivityInput, activityArgs)
		blob = protector.frame(t, payload.ActivityResult, blob)
		workflowOutput = protector.frame(t, payload.WorkflowResult, workflowOutput)
	}
	completed := fmt.Sprintf(`{"activity_attempt_id":"attempt-1","result":%s}`, externalPayloadTestEnvelope(referenceID, blob))
	history := []historyEvent{
		{Sequence: 1, Kind: "StartAccepted"},
		{Sequence: 2, Kind: "WorkflowStarted"},
		historyActivity(3, "ActivityScheduled", start, fmt.Sprintf(`{"activity":{"arguments":%s}}`, externalPayloadTestEnvelope(activityID, activityArgs))),
		historyActivity(4, "ActivityStarted", start, `{"activity_attempt_id":"attempt-1"}`),
		historyActivity(5, "ActivityCompleted", start.Add(time.Second), completed),
	}
	activity := dw.Activity[activityInput, string]("echo")
	var changeInput atomic.Bool
	var callbacks atomic.Int32
	handler := func(ctx workflow.Context, _ dw.Unit) (string, error) {
		callbacks.Add(1)
		input := expectedInput
		if changeInput.Load() {
			input.Value = "changed"
		}
		return workflow.CallActivity(ctx, activity, input)
	}
	var registry Registry
	if err := RegisterWorkflow(&registry, dw.Workflow[dw.Unit, string]("fixture.activity"), handler); err != nil {
		t.Fatal(err)
	}
	claim := &workflowClaim{
		workflowHistoryPage: workflowHistoryPage{Events: history},
		RunID:               "fixture-run", Type: "fixture.activity", PayloadCodec: "avro", Arguments: externalPayloadTestEnvelope(inputID, workflowArgs),
		LastSequence: len(history),
		Clock:        replayClock{Schema: "durable-workflow.worker-replay-clock/v1", Source: "run_started_at", RunID: "fixture-run", Start: start},
	}
	for _, corruptedID := range []string{inputID, activityID, referenceID, ""} {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
			id, ok := strings.CutPrefix(request.URL.Path, "/api/external-payloads/v1/")
			var body []byte
			switch id {
			case inputID:
				body = []byte(workflowArgs)
			case referenceID:
				body = []byte(blob)
			case activityID:
				body = []byte(activityArgs)
			}
			if !ok || body == nil {
				t.Error("worker did not use the expected runtime reference")
				w.WriteHeader(http.StatusNotFound)
				return
			}
			if id == corruptedID && !protected {
				w.WriteHeader(http.StatusUnprocessableEntity)
				_, _ = io.WriteString(w, `{"schema":"durable-workflow.v2.runtime-external-payload-error.v1","status":422,"reason":"external_payload_integrity_mismatch"}`)
				return
			}
			w.Header().Set("Content-Type", "application/octet-stream")
			w.Header().Set("X-Durable-Workflow-Payload-Codec", "avro")
			w.Header().Set("X-Durable-Workflow-Payload-Size", fmt.Sprint(len(body)))
			w.Header().Set("X-Durable-Workflow-Payload-SHA256", fmt.Sprintf("%x", sha256.Sum256(body)))
			if id == corruptedID {
				body[0] ^= 1
			}
			_, _ = w.Write(body)
		}))
		defer server.Close()
		client, err := transport.New(transport.Config{Endpoint: server.URL})
		if err != nil {
			t.Fatal(err)
		}
		registration := &Registration{
			http: client, namespace: reader.namespace, payloadCodec: reader.codec,
			workflows: map[string]registeredHandler[workflow.Context]{
				claim.Type: bindHandler(RegistrationSite{}, handler),
			},
		}
		if err := json.Unmarshal([]byte(referenceTransportFixture), &registration.externalPayload); err != nil {
			t.Fatal(err)
		}
		called := callbacks.Load()
		inputOpened := protector.inputOpened.Load()
		resultOpened := protector.resultOpened.Load()
		replay, abandoned := registration.replayClaim(t.Context(), workflowTaskPath+"/task-1", claim, nil)
		if corruptedID == inputID {
			var fault *payloadReferenceReadError
			if abandoned || replay.command != nil || !errors.As(replay.err, &fault) ||
				!strings.Contains(fault.Error(), "external_payload_integrity_mismatch") ||
				callbacks.Load() != called || protector.inputOpened.Load() != inputOpened {
				t.Fatalf("corrupt entry reached replay or its opener: %+v", replay)
			}
			continue
		}
		if corruptedID == activityID {
			var fault *workflowHistoryDecodeError
			if abandoned || replay.command != nil || !errors.As(replay.err, &fault) ||
				fault.event != "ActivityScheduled" || fault.sequence != 3 || callbacks.Load() != called {
				t.Fatalf("corrupt scheduled arguments reached workflow replay: %+v", replay)
			}
			continue
		}
		if corruptedID == referenceID {
			assertActivityIntegrityFault(t, replay.err)
			if abandoned || replay.command != nil {
				t.Fatal("a refusal emitted a workflow command")
			}
			assertRecoverablePayloadFault(t, replay.err, "external_payload_integrity_mismatch")
			if callbacks.Load() != called || protector.resultOpened.Load() != resultOpened {
				t.Fatal("a changed external object reached the payload provider or workflow")
			}
			continue
		}
		if abandoned || replay.err != nil || replay.command == nil || replay.command.Type != "complete_workflow" ||
			replay.command.Result == nil || replay.command.Result.Blob != plainResult {
			t.Fatalf("verified bytes did not complete the original history: %+v", replay)
		}
	}
	events := make([]exportedHistoryEvent, 0, len(history)+1)
	for _, event := range history {
		events = append(events, exportedHistoryEvent{historyEvent: event, Type: event.Kind})
	}
	var outputData any = workflowOutput
	terminalOutput := json.RawMessage(fmt.Sprintf(`{"codec":"avro","blob":%q}`, workflowOutput))
	if protected {
		terminalOutput = externalPayloadTestEnvelope(outputID, workflowOutput)
		outputData = terminalOutput
	}
	events = append(events, exportedHistoryEvent{
		historyEvent: historyEvent{Sequence: 6, Payload: json.RawMessage(fmt.Sprintf(`{"output":%s}`, terminalOutput))},
		Type:         "WorkflowCompleted",
	})
	bundle, err := json.Marshal(map[string]any{
		"schema": "durable-workflow.v2.history-export", "schema_version": 2, "history_complete": true,
		"redaction": map[string]bool{"applied": false},
		"workflow":  map[string]any{"workflow_type": claim.Type, "status": "completed", "started_at": start, "last_history_sequence": 6},
		"payloads": map[string]any{
			"codec": "avro", "arguments": map[string]any{"available": true, "data": claim.Arguments},
			"output": map[string]any{"available": true, "codec": "avro", "data": outputData},
		},
		"history_events": events,
	})
	if err != nil {
		t.Fatal(err)
	}
	supplied := ReplayOptions{ExternalPayloads: map[string][]byte{
		inputID: []byte(workflowArgs), activityID: []byte(activityArgs), referenceID: []byte(blob), outputID: []byte(workflowOutput),
	}}
	replay := func(reader replayPayloadReader) error {
		options := supplied
		options.PayloadCodec, options.PayloadNamespace = reader.codec, reader.namespace
		return ReplayExportWithOptions(t.Context(), &registry, bundle, options)
	}
	if err := replay(reader); err != nil {
		t.Fatal(err)
	}
	if protected {
		called := callbacks.Load()
		if err := ReplayExportWithOptions(t.Context(), &registry, bundle, supplied); !errors.Is(err, &avro.Error{Code: avro.CodePayloadEnvelopeUnsupported}) {
			t.Fatalf("ordinary replayer accepted a protected workflow: %v", err)
		}
		withoutNamespace := reader
		withoutNamespace.namespace = ""
		if err := replay(withoutNamespace); !errors.Is(err, payload.ErrInvalidContext) || callbacks.Load() != called {
			t.Fatalf("offline replay ran without a configured namespace: %v", err)
		}
		wrongNamespace := reader
		wrongNamespace.namespace = strings.ToLower(reader.namespace)
		if err := replay(wrongNamespace); !errors.Is(err, payload.ErrAuthenticationFailed) || callbacks.Load() != called {
			t.Fatalf("offline replay ran with a substituted namespace: %v", err)
		}
		directory := fstest.MapFS{"fixture.json": &fstest.MapFile{Data: bundle}}
		options := supplied
		options.PayloadCodec, options.PayloadNamespace = reader.codec, reader.namespace
		if err := ReplayDirectoryWithOptions(t.Context(), &registry, directory, options); err != nil || callbacks.Load() != called+1 {
			t.Fatalf("directory replay failed to open protected history: %v", err)
		}
		changeInput.Store(true)
		var mismatch *ShapeMismatch
		if err := replay(reader); !errors.As(err, &mismatch) || mismatch.Reason != "activity_identity_mismatch" {
			t.Fatalf("protected replay accepted a changed activity input: %v", err)
		}
		changeInput.Store(false)
		local := slices.Clone(history)
		local[2] = historyActivity(3, "ActivityScheduled", start, fmt.Sprintf(`{"local_activity":true,
			"activity":{"arguments":{"codec":"avro","blob":%q}}}`, activityArgs))
		if _, err := collectWorkflowSteps(t.Context(), local, replayOptions{reader: reader}); !errors.Is(err, &avro.Error{Code: avro.CodePayloadEnvelopeUnsupported}) {
			t.Fatalf("protected replay accepted local activity history: %v", err)
		}
	}
	delete(supplied.ExternalPayloads, activityID)
	var notCompared []string
	supplied.ArgumentsNotCompared = func(step string) { notCompared = append(notCompared, step) }
	if err := replay(reader); err != nil || len(notCompared) != 1 {
		t.Fatalf("replay without the activity's arguments = %v, not compared %q", err, notCompared)
	}
	supplied.ExternalPayloads[activityID] = []byte(activityArgs)
	called := callbacks.Load()
	inputOpened := protector.inputOpened.Load()
	supplied.ExternalPayloads[inputID][0] ^= 1
	var referenceFault *payloadReferenceReadError
	if err := replay(reader); !errors.As(err, &referenceFault) || !strings.Contains(err.Error(), "external_payload_integrity_mismatch") ||
		callbacks.Load() != called || protector.inputOpened.Load() != inputOpened {
		t.Fatalf("offline replay accepted a changed entry object: %v", err)
	}
	supplied.ExternalPayloads[inputID][0] ^= 1
	resultOpened := protector.resultOpened.Load()
	supplied.ExternalPayloads[referenceID][0] ^= 1
	assertActivityIntegrityFault(t, replay(reader))
	if callbacks.Load() != called || protector.resultOpened.Load() != resultOpened {
		t.Fatal("a changed external object reached the payload provider or workflow")
	}
	if protector.sealed.Load() != 0 {
		t.Fatal("replay tried to seal a new frame")
	}
}

func externalPayloadTestEnvelope(id, blob string) json.RawMessage {
	return json.RawMessage(fmt.Sprintf(`{"codec":"avro","external_payload":{
		"schema":"durable-workflow.v2.runtime-external-payload-reference.v1","reference_id":%q,
		"codec":"avro","size_bytes":%d,"sha256":"%x"}}`, id, len(blob), sha256.Sum256([]byte(blob))))
}

const referenceTransportFixture = `{
	"schema":"durable-workflow.v2.runtime-external-payload-transport.v1",
	"reference_schema":"durable-workflow.v2.runtime-external-payload-reference.v1",
	"fetch":{"method":"GET","path_template":"/api/external-payloads/v1/{referenceId}","content_type":"application/octet-stream"},
	"limits":{"max_payload_bytes":1024,"request_timeout_seconds":2}}`

const replayFixtureNamespace = "Recorded.Namespace"

// replayFixtureProtector records framing and context without providing crypto.
type replayFixtureProtector struct {
	frames       map[payload.Boundary][]byte
	inputOpened  atomic.Int32
	resultOpened atomic.Int32
	sealed       atomic.Int32
}

func (p *replayFixtureProtector) frame(t *testing.T, boundary payload.Boundary, plain string) string {
	t.Helper()
	frame, err := base64.StdEncoding.DecodeString(plain)
	if err != nil {
		t.Fatal(err)
	}
	p.frames[boundary] = frame
	wire, err := avro.EncodeProtectedValue(avro.ProtectedValue{
		KeyID: string(boundary), Nonce: make([]byte, 24), Ciphertext: []byte("test-frame-bytes"),
	})
	if err != nil {
		t.Fatal(err)
	}
	return base64.StdEncoding.EncodeToString(wire)
}

func (p *replayFixtureProtector) Seal(payload.Context, []byte) (avro.ProtectedValue, error) {
	p.sealed.Add(1)
	return avro.ProtectedValue{}, payload.ErrProtectionFailed
}

func (p *replayFixtureProtector) Open(ctx payload.Context, frame avro.ProtectedValue) ([]byte, error) {
	if ctx.Boundary == payload.WorkflowInput {
		p.inputOpened.Add(1)
	}
	if ctx.Boundary == payload.ActivityResult {
		p.resultOpened.Add(1)
	}
	plain, found := p.frames[ctx.Boundary]
	if ctx.Namespace != replayFixtureNamespace || frame.KeyID != string(ctx.Boundary) || !found ||
		!bytes.Equal(frame.Ciphertext, []byte("test-frame-bytes")) {
		return nil, payload.ErrAuthenticationFailed
	}
	return plain, nil
}

func TestProtectedSignalApplicationPreservesItsReceivedFrame(t *testing.T) {
	protector := replayFixtureProtector{frames: make(map[payload.Boundary][]byte)}
	reader := replayPayloadReader{namespace: replayFixtureNamespace, codec: payload.Codec{Protector: &protector}}
	blob := protector.frame(t, payload.SignalInput, encodeHistoryValue(t, []any{"received"}))
	arguments := inlineSignalTestEnvelope(blob)
	received, protected, err := reader.signalArguments(t.Context(), arguments)
	if err != nil || !protected || len(received) != 1 {
		t.Fatalf("open received input failed: %v", err)
	}
	matches, err := reader.matchesSignalApplication(t.Context(), arguments, arguments, received[0], protected)
	if err != nil || !matches {
		t.Fatalf("application refused the received protected arguments: %v", err)
	}
	raw, err := base64.StdEncoding.DecodeString(blob)
	if err != nil {
		t.Fatal(err)
	}
	frame, err := avro.DecodeProtectedValue(raw)
	if err != nil {
		t.Fatal(err)
	}
	frame.Nonce[0]++
	raw, err = avro.EncodeProtectedValue(frame)
	if err != nil {
		t.Fatal(err)
	}
	changed := inlineSignalTestEnvelope(base64.StdEncoding.EncodeToString(raw))
	if matches, err = reader.matchesSignalApplication(t.Context(), arguments, changed, received[0], protected); err != nil || matches {
		t.Fatalf("application accepted another valid frame for the received value: %v", err)
	}

	const originalID = "ep_01M6AMBC6WGHS4SECC1QCWFC39"
	const substitutedID = "ep_01M6AMBC6WGHS4SECC1QCWFC40"
	fetches := 0
	reader.fetchExternal = func(_ context.Context, ref transport.ExternalPayloadReference) ([]byte, error) {
		fetches++
		body := []byte(blob)
		return body, ref.Verify(body)
	}
	original := externalPayloadTestEnvelope(originalID, blob)
	received, protected, err = reader.signalArguments(t.Context(), original)
	if err != nil || !protected || len(received) != 1 {
		t.Fatalf("open referenced protection failed: %v", err)
	}
	if matches, err = reader.matchesSignalApplication(t.Context(), original, original, received[0], protected); err != nil || !matches {
		t.Fatalf("application refused the original protected reference: %v", err)
	}
	substituted := externalPayloadTestEnvelope(substitutedID, blob)
	if matches, err = reader.matchesSignalApplication(t.Context(), original, substituted, received[0], protected); err != nil || matches || fetches != 1 {
		t.Fatalf("application replaced its protected reference or fetched it again: matches=%v fetches=%d err=%v", matches, fetches, err)
	}
}

func inlineSignalTestEnvelope(blob string) json.RawMessage {
	return json.RawMessage(fmt.Sprintf(`{"codec":"avro","blob":%q}`, blob))
}

func assertActivityIntegrityFault(t *testing.T, err error) {
	t.Helper()
	var fault *workflowHistoryDecodeError
	if !errors.As(err, &fault) || fault.sequence != 5 || fault.event != "ActivityCompleted" ||
		fault.reason != "payload_type_mismatch" || !strings.Contains(fault.Error(), "external_payload_integrity_mismatch") {
		t.Fatalf("unexpected stored payload fault: %v", err)
	}
}
