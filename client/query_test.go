package client

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/avro"
)

func TestQueryRejectsInvalidTargetOrInput(t *testing.T) {
	sdk, err := New(Config{Endpoint: "http://127.0.0.1:1"})
	if err != nil {
		t.Fatal(err)
	}
	selected := &Handle[string]{WorkflowID: "example", RunID: "run-1", client: sdk}
	badName := durableworkflow.Query[durableworkflow.Unit, string]("\u00a0 ")
	validName := durableworkflow.Query[durableworkflow.Unit, string]("clock")
	for _, tc := range []struct {
		name string
		run  *Handle[string]
		ref  durableworkflow.QueryRef[durableworkflow.Unit, string]
	}{
		{"nil handle", nil, validName},
		{"unselected run", &Handle[string]{WorkflowID: "example", client: sdk}, validName},
		{"invalid name", selected, badName},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Query(t.Context(), tc.run, tc.ref, durableworkflow.Unit{})
			var network *Error
			if err == nil || errors.As(err, &network) {
				t.Fatalf("expected local validation failure, got %v", err)
			}
		})
	}
	_, err = Query(t.Context(), selected, durableworkflow.Query[string, string]("clock"), "scalar")
	var network *Error
	if err == nil || errors.As(err, &network) {
		t.Fatalf("expected local input validation failure, got %v", err)
	}
}

func TestQueryValidatesTheSelectedRunAndResult(t *testing.T) {
	const n int64 = 9007199254740993
	blob, err := avro.EncodeBlob(avro.Long(n))
	if err != nil {
		t.Fatal(err)
	}
	type input struct{ N int64 }
	ref := durableworkflow.Query[input, int64](" clock\u200b")
	for _, tc := range []struct {
		name, workflow, run, query, codec, blob, code string
	}{
		{"success", "example", "run-1", "clock", "avro", blob, ""},
		{"wrong workflow", "other", "run-1", "clock", "avro", blob, "invalid_query_receipt"},
		{"wrong run", "example", "run-2", "clock", "avro", blob, "invalid_query_receipt"},
		{"wrong query", "example", "run-1", "other", "avro", blob, "invalid_query_receipt"},
		{"unsupported codec", "example", "run-1", "clock", "json", blob, "unsupported_payload_codec"},
		{"invalid Avro", "example", "run-1", "clock", "avro", "invalid", "invalid_query_result"},
		{name: "server rejection", code: "rejected_unknown_query"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/api/workflows/example/runs/run-1/query/clock" ||
					r.Method != http.MethodPost || r.Header.Get("X-Durable-Workflow-Control-Plane-Version") != "2" {
					t.Error("incorrect selected-run query request")
				}
				var body struct {
					Input payloadEnvelope `json:"input"`
				}
				if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.Input.Codec != "avro" {
					t.Error("missing Avro query input")
				}
				value, err := avro.DecodeBlob(body.Input.Blob)
				items, _ := value.Items()
				var got input
				if err != nil || len(items) != 1 || items[0].Decode(&got) != nil || got.N != n {
					t.Error("query input changed on the wire")
				}
				if tc.name == "server rejection" {
					w.WriteHeader(http.StatusNotFound)
					_, _ = io.WriteString(w, `{"reason":"rejected_unknown_query"}`)
					return
				}
				_ = json.NewEncoder(w).Encode(map[string]any{
					"workflow_id": tc.workflow, "run_id": tc.run, "query_name": tc.query,
					"result_envelope": payloadEnvelope{Codec: tc.codec, Blob: tc.blob},
				})
			}))
			defer server.Close()
			sdk, err := New(Config{Endpoint: server.URL})
			if err != nil {
				t.Fatal(err)
			}
			run := &Handle[string]{WorkflowID: "example", RunID: "run-1", client: sdk}
			result, err := Query(t.Context(), run, ref, input{N: n})
			if tc.code == "" {
				if err != nil || result != n {
					t.Fatalf("query result=%d, err=%v", result, err)
				}
				return
			}
			var refusal *Error
			if !errors.As(err, &refusal) || refusal.Code != tc.code {
				t.Fatalf("expected %s, got %v", tc.code, err)
			}
			if tc.name == "server rejection" && refusal.StatusCode != http.StatusNotFound {
				t.Fatal("query did not preserve the Server's refusal status")
			}
			if tc.name == "invalid Avro" {
				var cause *avro.Error
				if !errors.As(err, &cause) {
					t.Fatal("query did not preserve the Avro cause")
				}
			}
		})
	}
}
