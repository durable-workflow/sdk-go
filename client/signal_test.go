package client

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/avro"
)

func TestSignalPreservesSelectedRunAndTypedInput(t *testing.T) {
	type approval struct {
		Decision string `json:"decision"`
	}
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/api/workflows/order-42/runs/selected-run/signal/order.approve" ||
			r.Header.Get("X-Durable-Workflow-Control-Plane-Version") != "2" {
			t.Error("signal lost its selected run or control-plane version")
		}
		var body struct {
			Input payloadEnvelope `json:"input"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.Input.Codec != "avro" {
			t.Errorf("signal envelope = %+v, %v", body, err)
		}
		var input []approval
		value, err := avro.DecodeBlob(body.Input.Blob)
		if err == nil {
			err = value.Decode(&input)
		}
		if err != nil || len(input) != 1 || input[0].Decision != "approved" {
			t.Errorf("signal input = %+v, %v", input, err)
		}
		run := "selected-run"
		switch calls.Add(1) {
		case 2:
			run = "successor"
		case 3:
			http.Error(w, "request refused", http.StatusForbidden)
			return
		}
		w.WriteHeader(http.StatusAccepted)
		_ = json.NewEncoder(w).Encode(map[string]string{
			"command_id": "signal-command", "workflow_id": "order-42", "run_id": run, "signal_name": "order.approve",
		})
	}))
	defer server.Close()
	sdk, err := New(Config{Endpoint: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	handle := &Handle[string]{WorkflowID: "order-42", RunID: "selected-run", client: sdk}
	ref := dw.Signal[approval]("\u200border.approve ")
	input := approval{Decision: "approved"}
	if err := Signal(t.Context(), handle, ref, input); err != nil {
		t.Fatal(err)
	}
	var refusal *Error
	if err := Signal(t.Context(), handle, ref, input); !errors.As(err, &refusal) || refusal.Code != "invalid_signal_receipt" {
		t.Fatalf("wrong run receipt = %v", err)
	}
	if err := Signal(t.Context(), handle, ref, input); !errors.As(err, &refusal) || refusal.StatusCode != http.StatusForbidden {
		t.Fatalf("server rejection = %v", err)
	}
	if err := Signal(t.Context(), (*Handle[string])(nil), ref, input); err == nil {
		t.Error("signal accepted an unselected run")
	}
	if err := Signal(t.Context(), handle, dw.Signal[approval]("\u00a0 "), input); err == nil {
		t.Error("signal accepted an empty wire name")
	}
	if count := calls.Load(); count != 3 {
		t.Fatalf("invalid signals issued HTTP requests, got %d total", count)
	}
}
