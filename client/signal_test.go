package client

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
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
			Input     payloadEnvelope `json:"input"`
			RequestID *string         `json:"request_id"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.Input.Codec != "avro" || body.RequestID != nil {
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

func TestSignalWithRequestIDVerifiesAdmissionAndRetainedReceipt(t *testing.T) {
	const requestID = "approval-2026-42"
	var probes, signals atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && r.URL.Path == "/api/cluster/info" {
			probes.Add(1)
			_, _ = w.Write([]byte(`{"capabilities":{"command_request_keys":true}}`))
			return
		}
		if r.Method != http.MethodPost || r.URL.Path != "/api/workflows/order-42/runs/selected-run/signal/order.approve" {
			t.Errorf("unexpected keyed signal request %s %s", r.Method, r.URL.Path)
		}
		var body struct {
			Input     payloadEnvelope `json:"input"`
			RequestID string          `json:"request_id"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.Input.Codec != "avro" || body.RequestID != requestID {
			t.Errorf("keyed signal envelope = %+v, %v", body, err)
		}
		call := signals.Add(1)
		receivedID := requestID
		if call == 3 {
			receivedID = "different-request"
		}
		w.WriteHeader(http.StatusAccepted)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"command_id": "same-command", "workflow_id": "order-42", "run_id": "selected-run", "signal_name": "order.approve",
			"request_id": receivedID, "retained": call > 1, "intent_verified": call != 4,
		})
	}))
	defer server.Close()
	sdk, err := New(Config{Endpoint: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	handle := &Handle[string]{WorkflowID: "order-42", RunID: "selected-run", client: sdk}
	ref := dw.Signal[dw.Unit]("order.approve")
	first, err := SignalWithRequestID(t.Context(), handle, ref, dw.Unit{}, requestID)
	if err != nil || first != (SignalReceipt{CommandID: "same-command"}) {
		t.Fatalf("initial receipt = %+v, %v", first, err)
	}
	second, err := SignalWithRequestID(t.Context(), handle, ref, dw.Unit{}, requestID)
	if err != nil || second != (SignalReceipt{CommandID: first.CommandID, Retained: true}) {
		t.Fatalf("retained receipt = %+v, %v", second, err)
	}
	for _, receiptCase := range []string{"different request id", "unverified retained input"} {
		t.Run(receiptCase, func(t *testing.T) {
			_, err := SignalWithRequestID(t.Context(), handle, ref, dw.Unit{}, requestID)
			var refusal *Error
			if !errors.As(err, &refusal) || refusal.Code != "invalid_signal_receipt" {
				t.Fatalf("invalid keyed receipt = %v", err)
			}
		})
	}
	if probes.Load() != 4 || signals.Load() != 4 {
		t.Fatalf("got %d probes and %d submissions", probes.Load(), signals.Load())
	}
}

func TestSignalWithRequestIDRefusesInvalidKeysAndUnsupportedServerBeforeSubmission(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.Method != http.MethodGet || r.URL.Path != "/api/cluster/info" {
			t.Errorf("unexpected submission %s %s", r.Method, r.URL.Path)
		}
		_, _ = w.Write([]byte(`{"capabilities":{}}`))
	}))
	defer server.Close()
	sdk, err := New(Config{Endpoint: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	handle := &Handle[string]{WorkflowID: "order-42", RunID: "selected-run", client: sdk}
	ref := dw.Signal[dw.Unit]("order.approve")
	for _, key := range []string{"", " \t", "\xff", strings.Repeat("é", 256), " DW-BRIDGE:fixture", "workflow-signal:fixture"} {
		if _, err := SignalWithRequestID(t.Context(), handle, ref, dw.Unit{}, key); err == nil {
			t.Errorf("accepted invalid key %q", key)
		}
	}
	_, err = SignalWithRequestID(t.Context(), handle, ref, dw.Unit{}, "valid-approval")
	var refusal *Error
	if !errors.As(err, &refusal) || refusal.Code != "command_request_keys_unavailable" || calls.Load() != 1 {
		t.Fatalf("unsupported Server resulted in %d requests and error %v", calls.Load(), err)
	}
}
