package worker

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"go.durable-workflow.com/sdk/internal/transport"
)

// An unprotected activity result above the namespace threshold is uploaded as
// it is and reported by reference, as a protected one is (#287).
func TestUnprotectedActivityResultIsOffloadedAboveTheThreshold(t *testing.T) {
	t.Parallel()
	const refID = "ep_01M6AMBC6WGHS4SECC1QCWFC39"
	argument := encodeHistoryValue(t, []any{input{Value: "activity input"}})
	storage := func(threshold int, status string) string {
		return fmt.Sprintf(`{"name":"fixture","exists":true,"external_payload_storage":{
			"schema":"durable-workflow.v2.runtime-external-payload-reference.v1","version":1,"configured":true,"enabled":true,
			"threshold_bytes":%d,"status":%q,"transport":{
				"schema":"durable-workflow.v2.runtime-external-payload-transport.v1","version":1,
				"reference_schema":"durable-workflow.v2.runtime-external-payload-reference.v1",
				"upload":{"method":"POST","path":"/api/external-payloads/v1","content_type":"application/octet-stream"},
				"limits":{"max_payload_bytes":4096,"request_timeout_seconds":2}}}}`, threshold, status)
	}
	for _, tc := range []struct {
		name      string
		threshold int
		status    string
		offloaded bool
	}{
		{name: "above the threshold", threshold: 16, status: "available", offloaded: true},
		{name: "at or below the threshold", threshold: 1024, status: "available"},
		{name: "storage unavailable", threshold: 16, status: "driver_unavailable"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var uploads atomic.Int32
			var uploaded, reported atomic.Value
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				switch req.URL.Path {
				case "/api/worker/activity-tasks/poll":
					_ = json.NewEncoder(w).Encode(map[string]any{"task": map[string]any{
						"task_id": "task-1", "activity_attempt_id": "attempt-1", "lease_owner": "owner", "namespace": "fixture",
						"lease_expires_at": time.Now().Add(time.Minute), "activity_type": "example.echo", "payload_codec": "avro",
						"arguments": avroEnvelope{Codec: "avro", Blob: argument},
					}})
				case "/api/worker/activity-tasks/task-1/status": // sent if the activity hasn't ended by then
					_, _ = io.WriteString(w, `{"task_id":"task-1","activity_attempt_id":"attempt-1","lease_owner":"owner","can_continue":true,"heartbeat_recorded":false}`)
				case "/api/external-payloads/v1":
					uploads.Add(1)
					body, _ := io.ReadAll(req.Body)
					uploaded.Store(string(body))
					var envelope struct {
						Reference json.RawMessage `json:"external_payload"`
					}
					_ = json.Unmarshal(externalPayloadTestEnvelope(refID, string(body)), &envelope)
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(http.StatusCreated)
					_, _ = fmt.Fprintf(w, `{"schema":"durable-workflow.v2.runtime-external-payload-upload.v1","transport_version":1,"reference":%s}`, envelope.Reference)
				case "/api/worker/activity-tasks/task-1/complete":
					body, _ := io.ReadAll(req.Body)
					reported.Store(string(body))
					_, _ = io.WriteString(w, `{"task_id":"task-1","activity_attempt_id":"attempt-1","recorded":true,"outcome":"completed"}`)
				default:
					t.Errorf("unexpected request %s", req.URL.Path)
					w.WriteHeader(http.StatusNotFound)
				}
			}))
			defer server.Close()
			result := strings.Repeat("large result ", 8)
			r := activityTestRegistration(t, server, bindHandler(RegistrationSite{},
				func(context.Context, input) (string, error) { return result, nil }))
			r.namespace = "fixture"
			if err := json.Unmarshal([]byte(storage(tc.threshold, tc.status)), &r.payloadStorage); err != nil {
				t.Fatal(err)
			}
			if worked, err := r.RunOneActivity(t.Context()); !worked || err != nil {
				t.Fatalf("worked=%v err=%v", worked, err)
			}
			blob := encodeHistoryValue(t, result)
			var report struct {
				Result json.RawMessage `json:"result"`
			}
			if err := json.Unmarshal([]byte(reported.Load().(string)), &report); err != nil {
				t.Fatal(err)
			}
			if tc.offloaded {
				var want, got any
				_ = json.Unmarshal(externalPayloadTestEnvelope(refID, blob), &want)
				_ = json.Unmarshal(report.Result, &got)
				if uploads.Load() != 1 || uploaded.Load() != blob || fmt.Sprint(got) != fmt.Sprint(want) {
					t.Fatalf("uploads=%d result=%s", uploads.Load(), report.Result)
				}
				return
			}
			if uploads.Load() != 0 || string(report.Result) != `{"codec":"avro","blob":"`+blob+`"}` {
				t.Fatalf("uploads=%d result=%s, want inline", uploads.Load(), report.Result)
			}
		})
	}
}

// storageServer answers for a namespace with external payload storage.
type storageServer struct {
	status           string
	away             bool
	uploads, asked   int
	threshold, holds int
}

func (s *storageServer) discovery() string {
	set := s.status != "unconfigured"
	return fmt.Sprintf(`{"name":"fixture","exists":true,"external_payload_storage":{
		"schema":"durable-workflow.v2.runtime-external-payload-reference.v1","version":1,"configured":%t,"enabled":%t,
		"threshold_bytes":%d,"status":%q,"transport":{
			"schema":"durable-workflow.v2.runtime-external-payload-transport.v1","version":1,
			"reference_schema":"durable-workflow.v2.runtime-external-payload-reference.v1",
			"upload":{"method":"POST","path":"/api/external-payloads/v1","content_type":"application/octet-stream"},
			"limits":{"max_payload_bytes":%d,"request_timeout_seconds":2}}}}`, set, set, s.threshold, s.status, s.holds)
}

func (s *storageServer) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	if req.URL.Path == "/api/cluster/info" {
		s.asked++
		_, _ = fmt.Fprintf(w, `{"namespace":%s}`, s.discovery())
		return
	}
	s.uploads++
	if s.away {
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = io.WriteString(w, `{"reason":"external_payload_unavailable","retryable":true}`)
		return
	}
	body, _ := io.ReadAll(req.Body)
	var envelope struct {
		Reference json.RawMessage `json:"external_payload"`
	}
	_ = json.Unmarshal(externalPayloadTestEnvelope("ep_01M6AMBC6WGHS4SECC1QCWFC39", string(body)), &envelope)
	w.WriteHeader(http.StatusCreated)
	_, _ = fmt.Fprintf(w, `{"schema":"durable-workflow.v2.runtime-external-payload-upload.v1","transport_version":1,"reference":%s}`, envelope.Reference)
}

// A value goes to the storage from the threshold on, if the Server takes a
// reference there. While the storage is away, everything that fits goes inline.
func TestWhereAValueOfTheWorkflowGoes(t *testing.T) {
	const inline, holds = 200, 1000
	for _, tc := range []struct {
		name, command  string
		size           int
		before, now    string // the storage's status when the worker started, and now
		away           bool
		stored         int
		uploads, asked int
		fault          string
	}{
		{name: "above the threshold", command: "record_side_effect", size: 100, now: "available", stored: 2, uploads: 2},
		{name: "a local activity", command: localActivityCommand, size: 100, now: "available", stored: 2, uploads: 2},
		{name: "an activity", command: "schedule_activity", size: 300, now: "available", stored: 2, uploads: 2},
		{name: "at the threshold", command: "complete_workflow", size: 50, now: "available"},
		{name: "a child", command: "start_child_workflow", size: 100, now: "available", stored: 2, uploads: 2},
		{name: "a large value for a child", command: "start_child_workflow", size: 300, now: "available", stored: 2, uploads: 2},
		{name: "a large value for the next run", command: "continue_as_new", size: 300, now: "available", stored: 2, uploads: 2},
		{name: "a large value for another workflow", command: externalSignalCommand, size: 300, now: "available", stored: 2, uploads: 2},
		{name: "the storage is away", command: "record_side_effect", size: 100, now: "available", away: true, uploads: 1},
		{name: "a large value while the storage is away", command: "record_side_effect", size: 300, now: "available", away: true, uploads: 1,
			fault: "external_payload_unavailable"},
		{name: "the namespace says that the storage is away", command: "record_side_effect", size: 100, now: "driver_unavailable"},
		{name: "a large value then", command: "record_side_effect", size: 300, now: "driver_unavailable", asked: 1, fault: errStorageAway.Error()},
		{name: "the storage is back", command: "record_side_effect", size: 300, before: "driver_unavailable", now: "available", stored: 2, uploads: 2, asked: 1},
		{name: "the storage has been set up", command: "record_side_effect", size: 300, before: "unconfigured", now: "available", stored: 2, uploads: 2, asked: 1},
		{name: "no storage", command: "record_side_effect", size: 300, now: "unconfigured", asked: 1,
			fault: "exceeds the Server's limit of 200 bytes; external payload storage for the namespace takes larger ones"},
		{name: "too large for the storage", command: "record_side_effect", size: 1100, now: "available", asked: 1,
			fault: "exceeds the external payload storage's limit of 1000 bytes"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			state := &storageServer{status: tc.before, threshold: 50, holds: holds}
			if tc.before == "" {
				state.status = tc.now
			}
			server := httptest.NewServer(state)
			defer server.Close()
			r := activityTestRegistration(t, server, registeredHandler[context.Context]{})
			r.namespace, r.payloadLimits.PayloadBytes = "fixture", inline
			if err := json.Unmarshal([]byte(state.discovery()), &r.payloadStorage); err != nil {
				t.Fatal(err)
			}
			state.status, state.away = tc.now, tc.away
			value := func(letter string) *avroEnvelope {
				return &avroEnvelope{Codec: "avro", Blob: strings.Repeat(letter, tc.size)}
			}
			commands := []workflowCommand{{Type: localActivityCommand}, {Type: tc.command, Arguments: value("a"), Result: value("b")}}
			err := r.storeWorkflowPayloads(t.Context(), &workflowClaim{}, commands, false)
			if (err == nil) != (tc.fault == "") || err != nil && !strings.Contains(err.Error(), tc.fault) {
				t.Fatalf("error = %v", err)
			}
			stored := 0
			for _, envelope := range []*avroEnvelope{commands[1].Arguments, commands[1].Result} {
				if len(envelope.External) != 0 {
					stored++
				}
			}
			if stored != tc.stored || state.uploads != tc.uploads || state.asked != tc.asked {
				t.Fatalf("stored = %d, uploads = %d, asked = %d", stored, state.uploads, state.asked)
			}
		})
	}
}

// The request with a result has to keep the limit as a whole.
func TestWhereAResultGoesThatOnlyFitsAlone(t *testing.T) {
	for status, want := range map[string]string{
		"available":          "",
		"unconfigured":       "the activity's result is 220 bytes and exceeds the Server's limit of 200 bytes",
		"driver_unavailable": errStorageAway.Error(),
	} {
		state := &storageServer{status: status, threshold: 1000, holds: 5000}
		server := httptest.NewServer(state)
		defer server.Close()
		r := activityTestRegistration(t, server, registeredHandler[context.Context]{})
		r.namespace, r.payloadLimits.PayloadBytes = "fixture", 200
		if err := json.Unmarshal([]byte(state.discovery()), &r.payloadStorage); err != nil {
			t.Fatal(err)
		}
		value := avroEnvelope{Codec: "avro", Blob: strings.Repeat("x", 190)}
		store := payloadStore{r: r, rest: 30, once: true, upload: func(ctx context.Context, capability transport.ExternalPayloadTransport, blob string) (json.RawMessage, error) {
			_, reference, err := r.http.UploadExternalPayload(ctx, capability, blob)
			return reference, err
		}}
		placed, err := store.place(t.Context(), "the activity's result", value)
		if want == "" && (err != nil || len(placed.External) == 0) || want != "" && (err == nil || !strings.Contains(err.Error(), want)) {
			t.Fatalf("%s: placed = %+v, error = %v", status, placed, err)
		}
	}
}

// A storage that hangs costs one short try, whatever the number of values.
func TestAStorageThatHangsLeavesTimeForTheReport(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tries := 0
		store := payloadStore{optional: true, r: &Registration{namespace: "fixture", logger: slog.New(slog.DiscardHandler)}, upload: func(ctx context.Context, _ transport.ExternalPayloadTransport, _ string) (json.RawMessage, error) {
			tries++
			<-ctx.Done()
			return nil, &transport.Error{Code: "request_failed"}
		}}
		state := storageServer{status: "available", threshold: 50, holds: 1000}
		if err := json.Unmarshal([]byte(state.discovery()), &store.r.payloadStorage); err != nil {
			t.Fatal(err)
		}
		start, value := time.Now(), avroEnvelope{Codec: "avro", Blob: strings.Repeat("x", 100)}
		for range 20 {
			if placed, err := store.place(t.Context(), "a value", value); err != nil || placed.Blob != value.Blob {
				t.Fatalf("placed = %+v, error = %v", placed, err)
			}
		}
		if took := time.Since(start); tries != 1 || took != optionalUploadBudget {
			t.Fatalf("tries = %d, took %v", tries, took)
		}
	})
}
