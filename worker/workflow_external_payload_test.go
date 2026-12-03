package worker

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/internal/transport"
	"go.durable-workflow.com/sdk/workflow"
)

func TestActivityHistoryFetchAndOfflineReplayAgree(t *testing.T) {
	const referenceID = "ep_01M6AMBC6WGHS4SECC1QCWFC39"
	const result = "recorded activity result"
	start := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	blob := encodeHistoryValue(t, result)
	digest := fmt.Sprintf("%x", sha256.Sum256([]byte(blob)))
	args := encodeHistoryValue(t, []any{dw.Unit{}})
	completed := fmt.Sprintf(`{"activity_attempt_id":"attempt-1","result":{"codec":"avro","external_payload":{
		"schema":"durable-workflow.v2.runtime-external-payload-reference.v1","reference_id":%q,
		"codec":"avro","size_bytes":%d,"sha256":%q}}}`, referenceID, len(blob), digest)
	history := []historyEvent{
		{Sequence: 1, Kind: "StartAccepted"},
		{Sequence: 2, Kind: "WorkflowStarted"},
		historyActivity(3, "ActivityScheduled", start, `{"activity":{"arguments":{"codec":"avro","blob":"`+args+`"}}}`),
		historyActivity(4, "ActivityStarted", start, `{"activity_attempt_id":"attempt-1"}`),
		historyActivity(5, "ActivityCompleted", start.Add(time.Second), completed),
	}
	activity := dw.Activity[dw.Unit, string]("echo")
	handler := func(ctx workflow.Context, unit dw.Unit) (string, error) {
		return workflow.CallActivity(ctx, activity, unit)
	}
	var registry Registry
	if err := RegisterWorkflow(&registry, dw.Workflow[dw.Unit, string]("fixture.activity"), handler); err != nil {
		t.Fatal(err)
	}
	claim := &workflowClaim{
		workflowHistoryPage: workflowHistoryPage{Events: history},
		RunID:               "fixture-run", Type: "fixture.activity", PayloadCodec: "avro", Arguments: json.RawMessage(fmt.Sprintf("%q", args)),
		LastSequence: len(history),
		Clock:        replayClock{Schema: "durable-workflow.worker-replay-clock/v1", Source: "run_started_at", RunID: "fixture-run", Start: start},
	}
	for _, corrupt := range []bool{true, false} {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
			if request.URL.Path != "/api/external-payloads/v1/"+referenceID {
				t.Error("worker did not use the authenticated runtime endpoint")
			}
			if corrupt {
				w.WriteHeader(http.StatusUnprocessableEntity)
				_, _ = io.WriteString(w, `{"schema":"durable-workflow.v2.runtime-external-payload-error.v1","status":422,"reason":"external_payload_integrity_mismatch"}`)
				return
			}
			w.Header().Set("Content-Type", "application/octet-stream")
			w.Header().Set("X-Durable-Workflow-Payload-Codec", "avro")
			w.Header().Set("X-Durable-Workflow-Payload-Size", fmt.Sprint(len(blob)))
			w.Header().Set("X-Durable-Workflow-Payload-SHA256", digest)
			_, _ = io.WriteString(w, blob)
		}))
		defer server.Close()
		client, err := transport.New(transport.Config{Endpoint: server.URL})
		if err != nil {
			t.Fatal(err)
		}
		registration := &Registration{
			http: client, workflows: map[string]registeredHandler[workflow.Context]{
				claim.Type: bindHandler(RegistrationSite{}, handler),
			},
		}
		if err := json.Unmarshal([]byte(`{
			"schema":"durable-workflow.v2.runtime-external-payload-transport.v1",
			"reference_schema":"durable-workflow.v2.runtime-external-payload-reference.v1",
			"fetch":{"method":"GET","path_template":"/api/external-payloads/v1/{referenceId}","content_type":"application/octet-stream"},
			"limits":{"max_payload_bytes":1024,"request_timeout_seconds":2}}`), &registration.externalPayload); err != nil {
			t.Fatal(err)
		}
		replay, abandoned := registration.replayClaim(t.Context(), workflowTaskPath+"/task-1", claim)
		if corrupt {
			assertActivityIntegrityFault(t, replay.err)
			if abandoned || replay.command != nil {
				t.Fatal("a refusal emitted a workflow command")
			}
			assertRecoverablePayloadFault(t, replay.err, "external_payload_integrity_mismatch")
			continue
		}
		if abandoned || replay.err != nil || replay.command == nil || replay.command.Type != "complete_workflow" ||
			replay.command.Result == nil || replay.command.Result.Blob != blob {
			t.Fatalf("verified bytes did not complete the original history: %+v", replay)
		}
	}
	events := make([]exportedHistoryEvent, 0, len(history)+1)
	for _, event := range history {
		events = append(events, exportedHistoryEvent{historyEvent: event, Type: event.Kind})
	}
	events = append(events, exportedHistoryEvent{
		historyEvent: historyEvent{Sequence: 6, Payload: json.RawMessage(fmt.Sprintf(`{"output":{"codec":"avro","blob":%q}}`, blob))},
		Type:         "WorkflowCompleted",
	})
	bundle, err := json.Marshal(map[string]any{
		"schema": "durable-workflow.v2.history-export", "schema_version": 2, "history_complete": true,
		"redaction": map[string]bool{"applied": false},
		"workflow":  map[string]any{"workflow_type": claim.Type, "status": "completed", "started_at": start, "last_history_sequence": 6},
		"payloads": map[string]any{
			"codec": "avro", "arguments": map[string]any{"available": true, "data": args},
			"output": map[string]any{"available": true, "codec": "avro", "data": blob},
		},
		"history_events": events,
	})
	if err != nil {
		t.Fatal(err)
	}
	supplied := ReplayOptions{ExternalPayloads: map[string][]byte{referenceID: []byte(blob)}}
	if err := ReplayExport(t.Context(), &registry, bundle, supplied); err != nil {
		t.Fatal(err)
	}
	supplied.ExternalPayloads[referenceID][0] ^= 1
	assertActivityIntegrityFault(t, ReplayExport(t.Context(), &registry, bundle, supplied))
}

func assertActivityIntegrityFault(t *testing.T, err error) {
	t.Helper()
	var fault *workflowHistoryDecodeError
	if !errors.As(err, &fault) || fault.sequence != 5 || fault.event != "ActivityCompleted" ||
		fault.reason != "payload_type_mismatch" || !strings.Contains(fault.Error(), "external_payload_integrity_mismatch") {
		t.Fatalf("unexpected stored payload fault: %v", err)
	}
}
