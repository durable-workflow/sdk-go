package client_test

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/client"
)

func TestClientReadsVerifiedExternalResults(t *testing.T) {
	const id = "ep_01M6AMBC6WGHS4SECC1QCWFC39"
	const value = "from the verified object"
	blob, err := avro.EncodeBlob(avro.String(value))
	if err != nil {
		t.Fatal(err)
	}
	digest := fmt.Sprintf("%x", sha256.Sum256([]byte(blob)))
	for _, tc := range []struct {
		name, code string
		update     bool
		mixed      bool
	}{
		{name: "workflow result"},
		{name: "retained update result", update: true},
		{name: "changed stored bytes", code: "external_payload_integrity_mismatch"},
		{name: "inline and reference", code: "external_payload_unsupported", mixed: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var discovers, fetches atomic.Int32
			envelope := map[string]any{"codec": "avro", "external_payload": map[string]any{
				"schema":       "durable-workflow.v2.runtime-external-payload-reference.v1",
				"reference_id": id, "codec": "avro", "size_bytes": len(blob), "sha256": digest,
			}}
			if tc.mixed {
				envelope["blob"] = blob
			}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
				if request.Header.Get("X-Namespace") != "fixture" || request.Header.Get("Authorization") != "Bearer synthetic-operator" {
					t.Error("the result request escaped its runtime auth or namespace")
				}
				switch request.Method + " " + request.URL.Path {
				case "GET /api/workflows/example/runs/run-1":
					_ = json.NewEncoder(w).Encode(map[string]any{
						"status": "completed", "output": "preview only", "output_envelope": envelope,
					})
				case "POST /api/workflows/example/runs/run-1/update/set":
					_ = json.NewEncoder(w).Encode(map[string]any{
						"workflow_id": "example", "run_id": "run-1", "update_id": "update-1", "update_name": "set",
						"update_status": "completed", "result_envelope": envelope, "retained": true,
					})
				case "GET /api/cluster/info":
					discovers.Add(1)
					_, _ = io.WriteString(w, `{"worker_protocol":{"server_capabilities":{"runtime_external_payload_transport":{
						"schema":"durable-workflow.v2.runtime-external-payload-transport.v1",
						"reference_schema":"durable-workflow.v2.runtime-external-payload-reference.v1",
						"fetch":{"method":"GET","path_template":"/api/external-payloads/v1/{referenceId}","content_type":"application/octet-stream"},
						"limits":{"max_payload_bytes":2048,"request_timeout_seconds":2}}}}}`)
				case "GET /api/external-payloads/v1/" + id:
					fetches.Add(1)
					w.Header().Set("Content-Type", "application/octet-stream")
					w.Header().Set("X-Durable-Workflow-Payload-Codec", "avro")
					w.Header().Set("X-Durable-Workflow-Payload-Size", fmt.Sprint(len(blob)))
					w.Header().Set("X-Durable-Workflow-Payload-SHA256", digest)
					body := blob
					if tc.code == "external_payload_integrity_mismatch" {
						body = "x" + blob[1:]
					}
					_, _ = io.WriteString(w, body)
				default:
					t.Errorf("unexpected request: %s %s", request.Method, request.URL.Path)
					w.WriteHeader(http.StatusNotFound)
				}
			}))
			defer server.Close()
			sdk, err := client.New(client.Config{Endpoint: server.URL, Namespace: "fixture", Token: "synthetic-operator"})
			if err != nil {
				t.Fatal(err)
			}
			handle, err := client.SelectRun[string](sdk, "example", "run-1")
			if err != nil {
				t.Fatal(err)
			}
			read := handle.Result
			if tc.update {
				update, err := client.StartUpdate(t.Context(), handle, dw.Update[dw.Unit, string]("set"), dw.Unit{}, client.UpdateOptions{})
				if err != nil {
					t.Fatal(err)
				}
				read = update.Result
			}
			got, err := read(t.Context())
			if tc.code == "" {
				if err != nil || got != value {
					t.Fatalf("result = %q, %v", got, err)
				}
			} else {
				var refusal *client.Error
				if got != "" || !errors.As(err, &refusal) || refusal.Code != tc.code {
					t.Fatalf("result = %q, %v; want %s", got, err, tc.code)
				}
			}
			want := int32(1)
			if tc.mixed {
				want = 0
			}
			wantDiscovers := want
			if tc.update {
				wantDiscovers++ // for the update's input
			}
			if fetches.Load() != want || discovers.Load() != wantDiscovers {
				t.Fatalf("discovery requests=%d fetches=%d; want %d and %d", discovers.Load(), fetches.Load(), wantDiscovers, want)
			}
		})
	}
}
