package client

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestCancelUsesTheSelectedRunAndKeepsTheOriginalReceipt(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		if request.Method != http.MethodPost || request.URL.Path != "/api/workflows/invoice-42/runs/selected-run/cancel" ||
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
	options := CancelOptions{Reason: "stop invoicing", CleanupTimeout: 12 * time.Second}
	first, err := handle.Cancel(t.Context(), options)
	if err != nil || first.RequestID != "request-1" || first.Duplicate || first.CleanupDeadline.Sub(first.RequestedAt) != 12*time.Second {
		t.Fatalf("first cancellation receipt = %+v, err = %v", first, err)
	}
	second, err := handle.Cancel(t.Context(), options)
	first.Duplicate = true
	if err != nil || second != first {
		t.Fatalf("duplicate cancellation receipt = %+v, err = %v", second, err)
	}
	_, err = handle.Cancel(t.Context(), options)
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
	for _, options := range []CancelOptions{
		{CleanupTimeout: 1200 * time.Millisecond},
		{CleanupTimeout: -time.Second},
		{CleanupTimeout: time.Hour + time.Second},
		{Reason: strings.Repeat("é", 1001)},
	} {
		if _, err := handle.Cancel(t.Context(), options); err == nil {
			t.Error("invalid cancellation options were accepted")
		}
	}
	var missing *Handle[string]
	if _, err := missing.Cancel(t.Context(), CancelOptions{}); err == nil {
		t.Fatal("cancellation accepted an unselected run")
	}
}

func TestCancelReadsTheAnswer(t *testing.T) {
	const run = `"workflow_id":"invoice-42","run_id":"selected-run"`
	for _, test := range []struct {
		name, body string
		status     int
		code       string
	}{
		{"nothing to clean up", `{` + run + `,"accepted":true,"duplicate":false,"outcome":"cancelled","cancellation_request":null}`, http.StatusOK, ""},
		{"no request", `{` + run + `,"accepted":true,"duplicate":false,"outcome":"cancellation_requested","cancellation_request":null}`, http.StatusAccepted, "invalid_cancellation_receipt"},
		{"another run", `{"workflow_id":"invoice-42","run_id":"successor","accepted":true,"outcome":"cancelled","cancellation_request":null}`, http.StatusOK, "invalid_cancellation_receipt"},
		{"closed run", `{` + run + `,"reason":"run_not_active"}`, http.StatusConflict, "run_not_active"},
		{"earlier run", `{` + run + `,"reason":"selected_run_not_current"}`, http.StatusConflict, "selected_run_not_current"},
	} {
		t.Run(test.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(test.status)
				_, _ = io.WriteString(w, test.body)
			}))
			defer server.Close()
			sdk, err := New(Config{Endpoint: server.URL})
			if err != nil {
				t.Fatal(err)
			}
			handle := &Handle[string]{WorkflowID: "invoice-42", RunID: "selected-run", client: sdk}
			receipt, err := handle.Cancel(t.Context(), CancelOptions{})
			var failure *Error
			if test.code == "" && err == nil && receipt == (CancelReceipt{}) {
				return
			}
			if !errors.As(err, &failure) || failure.Code != test.code {
				t.Fatalf("cancel = %+v, %v, want %q", receipt, err, test.code)
			}
		})
	}
}

func TestResultSaysWhyARunWasStoppedAndWhatFailedInItsCleanup(t *testing.T) {
	for body, want := range map[string]string{
		`"status":"cancelled","stop_reason":"enough"`: "cancelled: enough",
		`"status":"cancelled","stop_reason":"enough","cleanup_failure":{"type":"RefundRefused","message":"the card is closed"}`: "cancelled: enough (the cleanup failed: RefundRefused: the card is closed)",
		`"status":"cancelled","cleanup_failure":{"type":null,"message":"the card is closed"}`:                                   "cancelled: the cleanup failed: the card is closed",
		`"status":"terminated","stop_reason":"stuck"`:                                                                           "terminated: stuck",
	} {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = io.WriteString(w, `{"workflow_id":"order","run_id":"run",`+body+`}`)
		}))
		sdk, err := New(Config{Endpoint: server.URL, Token: "token"})
		if err != nil {
			t.Fatal(err)
		}
		run, err := SelectRun[string](sdk, "order", "run")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := run.Result(t.Context()); err == nil || !strings.HasSuffix(err.Error(), want) {
			t.Errorf("%s: %v, want …%s", body, err, want)
		}
		server.Close()
	}
}
