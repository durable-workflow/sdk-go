package worker

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// With OffloadLargePayloads, an unprotected activity result above the
// namespace threshold is uploaded as it is and reported by reference, as a
// protected one already is (#287).
func TestUnprotectedActivityResultOffloadIsOptIn(t *testing.T) {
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
		opted     bool
		threshold int
		status    string
		offloaded bool
	}{
		{name: "above the threshold", opted: true, threshold: 16, status: "available", offloaded: true},
		{name: "not opted in", threshold: 16, status: "available"},
		{name: "at or below the threshold", opted: true, threshold: 1024, status: "available"},
		{name: "storage unavailable", opted: true, threshold: 16, status: "driver_unavailable"},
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
			r.namespace, r.offloadResults = "fixture", tc.opted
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

// #343: Native 3.58.0 (server#1805) stores an unprotected update or
// side-effect result by reference, so OffloadLargePayloads offloads them
// there. An older Server refuses that reference, so they stay inline.
func TestUnprotectedUpdateAndSideEffectResultsOffloadFromNative358(t *testing.T) {
	t.Parallel()
	large := &avroEnvelope{Codec: "avro", Blob: encodeHistoryValue(t, strings.Repeat("large result ", 8))}
	small := &avroEnvelope{Codec: "avro", Blob: encodeHistoryValue(t, "s")}
	// The small result is exactly at the threshold.
	storage := fmt.Sprintf(`{"name":"fixture","exists":true,"external_payload_storage":{
		"schema":"durable-workflow.v2.runtime-external-payload-reference.v1","version":1,"configured":true,"enabled":true,
		"threshold_bytes":%d,"status":"available","transport":{
			"schema":"durable-workflow.v2.runtime-external-payload-transport.v1","version":1,
			"reference_schema":"durable-workflow.v2.runtime-external-payload-reference.v1",
			"upload":{"method":"POST","path":"/api/external-payloads/v1","content_type":"application/octet-stream"},
			"limits":{"max_payload_bytes":4096,"request_timeout_seconds":2}}}}`, len(small.Blob))
	for _, tc := range []struct {
		version string
		newer   bool
	}{
		{version: "3.57.0"},
		{version: "3.57.9"},
		{version: "3.58.0-rc.1"},
		{version: ""},
		{version: "3.58"},
		{version: "v3.58.0"},
		{version: "3.058.0"},
		{version: "3.58.0", newer: true},
		{version: "3.58.0+build.7", newer: true},
		{version: "3.58.1", newer: true},
		{version: "3.60.0", newer: true},
		{version: "4.0.0", newer: true},
	} {
		if got := serverAtLeast(tc.version, unprotectedResultReferences); got != tc.newer {
			t.Errorf("serverAtLeast(%q) = %t", tc.version, got)
		}
		for _, opted := range []bool{false, true} {
			r := Registration{namespace: "fixture", offloadResults: opted,
				resultReferences: serverAtLeast(tc.version, unprotectedResultReferences)}
			if err := json.Unmarshal([]byte(storage), &r.payloadStorage); err != nil {
				t.Fatal(err)
			}
			for kind, want := range map[string]bool{
				"complete_workflow":  opted,
				"complete_update":    opted && tc.newer,
				"record_side_effect": opted && tc.newer,
				"schedule_activity":  false,
			} {
				if got := r.offloadsWorkflowResult(kind, large); got != want {
					t.Errorf("version %q opted=%t: offloads %s = %t, want %t", tc.version, opted, kind, got, want)
				}
				if r.offloadsWorkflowResult(kind, small) {
					t.Errorf("version %q: %s at or below the threshold is offloaded", tc.version, kind)
				}
			}
		}
	}
}
