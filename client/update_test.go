package client

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/durable-workflow/sdk-go"
	"github.com/durable-workflow/sdk-go/avro"
)

func TestSelectedRunUpdateReadsTheOutcomeWithoutResubmitting(t *testing.T) {
	type input struct{ Value int64 }
	const value = 9007199254740993
	const requestID = "fixture-update-1"
	frame, err := avro.EncodeBlob(avro.Long(value))
	if err != nil {
		t.Fatal(err)
	}
	var posts, reads atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		switch request.Method + " " + request.URL.Path {
		case "POST /api/workflows/fixture.invoice/runs/run-1/update/approve":
			posts.Add(1)
			var body struct {
				RequestID string          `json:"request_id"`
				Input     payloadEnvelope `json:"input"`
			}
			err := json.NewDecoder(request.Body).Decode(&body)
			if err != nil || body.RequestID != requestID || body.Input.Codec != "avro" {
				t.Error("update did not send its request identity and Avro input")
			}
			decoded, err := avro.DecodeBlob(body.Input.Blob)
			items, _ := decoded.Items()
			var got input
			if err != nil || len(items) != 1 || items[0].Decode(&got) != nil || got.Value != value {
				t.Error("update lost the exact signed integer input")
			}
			w.WriteHeader(http.StatusAccepted)
			_, _ = io.WriteString(w, `{"workflow_id":"fixture.invoice","run_id":"run-1","requested_run_id":"run-1",
				"update_id":"update-1","update_name":"approve","update_status":"accepted"}`)
		case "GET /api/cluster/info":
			_, _ = io.WriteString(w, `{"capabilities":{"update_outcome_reads":true}}`)
		case "GET /api/workflows/fixture.invoice/updates/update-1":
			if reads.Add(1) == 1 {
				w.WriteHeader(http.StatusAccepted)
				_, _ = io.WriteString(w, `{"workflow_id":"fixture.invoice","run_id":"run-2",
					"update_id":"update-1","update_status":"accepted"}`)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"workflow_id": "fixture.invoice", "run_id": "run-2", "update_id": "update-1", "update_status": "completed",
				"result_envelope": payloadEnvelope{Codec: "avro", Blob: frame},
			})
		default:
			t.Errorf("unexpected update request %s %s", request.Method, request.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()
	sdk, err := New(Config{Endpoint: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	run := &Handle[string]{WorkflowID: "fixture.invoice", RunID: "run-1", client: sdk}
	update, err := StartUpdate(t.Context(), run, durableworkflow.Update[input, int64]("approve"),
		input{Value: value}, UpdateOptions{RequestID: requestID})
	if err != nil {
		t.Fatal(err)
	}
	if update.RequestID != requestID || update.UpdateID != "update-1" || update.RunID != "run-1" {
		t.Fatalf("update lost its admitted identity: %+v", update)
	}
	result, err := update.Result(t.Context())
	if err != nil || result != value || posts.Load() != 1 || reads.Load() != 2 {
		t.Fatalf("result=%d, err=%v, submissions=%d, outcome reads=%d", result, err, posts.Load(), reads.Load())
	}
}

func TestUpdateFailureRetainsTheSubmissionKey(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusConflict)
		_, _ = io.WriteString(w, `{"reason":"request_id_conflict"}`)
	}))
	defer server.Close()
	sdk, err := New(Config{Endpoint: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	run := &Handle[string]{WorkflowID: "fixture.invoice", RunID: "run-1", client: sdk}
	_, err = StartUpdate(t.Context(), run, durableworkflow.Update[durableworkflow.Unit, string]("approve"),
		durableworkflow.Unit{}, UpdateOptions{RequestID: "fixture-update-1"})
	var requestFailure *UpdateRequestError
	var refusal *Error
	if !errors.As(err, &requestFailure) || requestFailure.RequestID != "fixture-update-1" ||
		!errors.As(err, &refusal) || refusal.Code != "request_id_conflict" {
		t.Fatalf("update failure lost its request or transport cause: %v", err)
	}
}

func TestRetainedCompletedUpdateReturnsIndependentValues(t *testing.T) {
	frame, err := avro.EncodeBlob(avro.Map(map[string]avro.Value{"state": avro.String("original")}))
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		if request.Method != http.MethodPost {
			t.Error("reading a retained completed result made a request")
		}
		_ = json.NewEncoder(w).Encode(updateReceipt{
			WorkflowID: "fixture.invoice", RunID: "run-1", UpdateID: "update-1", Name: "approve",
			Status: "completed", Retained: true, Result: &payloadEnvelope{Codec: "avro", Blob: frame},
		})
	}))
	defer server.Close()
	sdk, err := New(Config{Endpoint: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	run := &Handle[string]{WorkflowID: "fixture.invoice", RunID: "run-1", client: sdk}
	handle, err := StartUpdate(t.Context(), run, durableworkflow.Update[durableworkflow.Unit, map[string]string]("approve"),
		durableworkflow.Unit{}, UpdateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	first, err := handle.Result(t.Context())
	if err != nil || first["state"] != "original" {
		t.Fatalf("retained result = %v, %v", first, err)
	}
	first["state"] = "changed by the caller"
	second, err := handle.Result(t.Context())
	if err != nil || second["state"] != "original" {
		t.Fatalf("second read shared a mutable result: %v, %v", second, err)
	}
}
