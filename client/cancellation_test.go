package client

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestRequestCancellationUsesTheSelectedRunAndKeepsTheOriginalReceipt(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		if request.Method != http.MethodPost || request.URL.Path != "/api/workflows/invoice-42/runs/selected-run/request-cancellation" ||
			request.Header.Get("X-Durable-Workflow-Control-Plane-Version") != "2" {
			t.Error("cancellation request lost its selected run or control-plane version")
		}
		var body struct {
			Reason  string `json:"reason"`
			Seconds int    `json:"cleanup_timeout_seconds"`
		}
		if err := json.NewDecoder(request.Body).Decode(&body); err != nil || body.Reason != "stop invoicing" || body.Seconds != 12 {
			t.Errorf("cancellation request = %+v, %v", body, err)
		}
		call := calls.Add(1)
		run := "selected-run"
		if call == 3 {
			run = "successor"
		}
		if call == 1 {
			w.WriteHeader(http.StatusAccepted)
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"accepted": true, "duplicate": call > 1, "workflow_id": "invoice-42", "run_id": run,
			"cancellation_request": map[string]any{
				"request_id": "request-1", "requested_at": "2026-12-02T23:00:00Z", "cleanup_deadline_at": "2026-12-02T23:00:12Z",
			},
		})
	}))
	defer server.Close()
	sdk, err := New(Config{Endpoint: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	handle := &Handle[string]{WorkflowID: "invoice-42", RunID: "selected-run", client: sdk}
	options := CancellationOptions{Reason: "stop invoicing", CleanupTimeout: 12 * time.Second}
	first, err := handle.RequestCancellation(t.Context(), options)
	if err != nil || first.RequestID != "request-1" || first.Duplicate || first.CleanupDeadline.Sub(first.RequestedAt) != 12*time.Second {
		t.Fatalf("first cancellation receipt = %+v, err = %v", first, err)
	}
	second, err := handle.RequestCancellation(t.Context(), options)
	first.Duplicate = true
	if err != nil || second != first {
		t.Fatalf("duplicate cancellation receipt = %+v, err = %v", second, err)
	}
	_, err = handle.RequestCancellation(t.Context(), options)
	var refusal *Error
	if !errors.As(err, &refusal) || refusal.Code != "invalid_cancellation_receipt" {
		t.Fatalf("wrong selected run receipt = %v", err)
	}
}

func TestCancellationValidationMakesNoRequests(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		t.Error("invalid cancellation issued an HTTP request")
	}))
	defer server.Close()
	sdk, err := New(Config{Endpoint: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	handle := &Handle[string]{WorkflowID: "invoice-42", RunID: "selected-run", client: sdk}
	for _, options := range []CancellationOptions{
		{CleanupTimeout: 1200 * time.Millisecond},
		{CleanupTimeout: -time.Second},
		{CleanupTimeout: time.Hour + time.Second},
		{Reason: strings.Repeat("é", 1001)},
	} {
		if _, err := handle.RequestCancellation(t.Context(), options); err == nil {
			t.Error("invalid cancellation options were accepted")
		}
	}
	var missing *Handle[string]
	if _, err := missing.RequestCancellation(t.Context(), CancellationOptions{}); err == nil {
		t.Fatal("cancellation accepted an unselected run")
	}
}
