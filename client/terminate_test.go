package client

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestTerminateTargetsTheSelectedRun(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		if request.Method != http.MethodPost || request.URL.Path != "/api/workflows/invoice-42/runs/selected-run/terminate" ||
			request.Header.Get("X-Durable-Workflow-Control-Plane-Version") != "2" {
			t.Errorf("terminate request %s %s lost its selected run or control-plane version", request.Method, request.URL.Path)
		}
		var body map[string]any
		if err := json.NewDecoder(request.Body).Decode(&body); err != nil || len(body) != 1 || body["reason"] != "operator stop" {
			t.Errorf("terminate body = %v, %v", body, err)
		}
		_, _ = io.WriteString(w, `{"workflow_id":"invoice-42","run_id":"selected-run","command_id":"command-7",`+
			`"command_status":"accepted","outcome":"terminated","reason":"operator stop","target_scope":"instance"}`)
	}))
	defer server.Close()
	sdk, err := New(Config{Endpoint: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	handle := &Handle[string]{WorkflowID: "invoice-42", RunID: "selected-run", client: sdk}
	receipt, err := handle.Terminate(t.Context(), TerminationOptions{Reason: "operator stop"})
	if err != nil || receipt.CommandID != "command-7" {
		t.Fatalf("terminate = %+v, %v", receipt, err)
	}
}

func TestTerminateOmitsAnEmptyReason(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		if body, _ := io.ReadAll(request.Body); string(body) != "{}" {
			t.Errorf("terminate body = %s", body)
		}
		_, _ = io.WriteString(w, `{"workflow_id":"invoice-42","run_id":"selected-run","command_id":"command-8","command_status":"accepted","outcome":"terminated"}`)
	}))
	defer server.Close()
	sdk, err := New(Config{Endpoint: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	handle := &Handle[string]{WorkflowID: "invoice-42", RunID: "selected-run", client: sdk}
	if _, err := handle.Terminate(t.Context(), TerminationOptions{}); err != nil {
		t.Fatal(err)
	}
}

func TestTerminateReportsServerRefusals(t *testing.T) {
	for _, test := range []struct {
		name, body string
		status     int
		code       string
	}{
		{"closed run", `{"workflow_id":"invoice-42","run_id":"selected-run","command_status":"rejected","outcome":"rejected_not_active","reason":"run_not_active"}`, http.StatusConflict, "run_not_active"},
		{"historical run", `{"workflow_id":"invoice-42","run_id":"selected-run","reason":"historical_run_command_rejected","target_scope":"run"}`, http.StatusConflict, "historical_run_command_rejected"},
		{"unknown workflow", `{"reason":"instance_not_found","message":"Workflow not found."}`, http.StatusNotFound, "instance_not_found"},
		{"other run receipt", `{"workflow_id":"invoice-42","run_id":"successor","command_id":"c","command_status":"accepted","outcome":"terminated"}`, http.StatusOK, "invalid_termination_receipt"},
		{"unaccepted receipt", `{"workflow_id":"invoice-42","run_id":"selected-run","command_id":"c","command_status":"rejected","outcome":"terminated"}`, http.StatusOK, "invalid_termination_receipt"},
		{"missing command", `{"workflow_id":"invoice-42","run_id":"selected-run","command_status":"accepted","outcome":"terminated"}`, http.StatusOK, "invalid_termination_receipt"},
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
			_, err = handle.Terminate(t.Context(), TerminationOptions{Reason: "stop"})
			var refusal *Error
			if !errors.As(err, &refusal) || refusal.Code != test.code || refusal.Operation != "terminate workflow run" {
				t.Fatalf("terminate error = %v, want code %s", err, test.code)
			}
			if test.status != http.StatusOK && refusal.StatusCode != test.status {
				t.Fatalf("terminate status = %d, want %d", refusal.StatusCode, test.status)
			}
		})
	}
}

func TestTerminateValidatesBeforeSending(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		t.Error("an invalid termination reached the Server")
	}))
	defer server.Close()
	sdk, err := New(Config{Endpoint: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	for name, test := range map[string]struct {
		handle *Handle[string]
		reason string
	}{
		"nil handle":    {nil, ""},
		"no run":        {&Handle[string]{WorkflowID: "invoice-42", client: sdk}, ""},
		"no client":     {&Handle[string]{WorkflowID: "invoice-42", RunID: "run"}, ""},
		"long reason":   {&Handle[string]{WorkflowID: "invoice-42", RunID: "run", client: sdk}, strings.Repeat("é", 1001)},
		"invalid UTF-8": {&Handle[string]{WorkflowID: "invoice-42", RunID: "run", client: sdk}, "\xff"},
	} {
		if _, err := test.handle.Terminate(t.Context(), TerminationOptions{Reason: test.reason}); err == nil {
			t.Errorf("%s: terminate accepted invalid input", name)
		}
	}
}

// Cancel closes the selected run at once, with the terminate command's
// request and refusals (sdk-go#449).
func TestCancelClosesTheSelectedRun(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		if request.Method != http.MethodPost || request.URL.Path != "/api/workflows/invoice-42/runs/selected-run/cancel" ||
			request.Header.Get("X-Durable-Workflow-Control-Plane-Version") != "2" {
			t.Errorf("cancel request %s %s lost its selected run or control-plane version", request.Method, request.URL.Path)
		}
		var body map[string]any
		if err := json.NewDecoder(request.Body).Decode(&body); err != nil || len(body) != 1 || body["reason"] != "customer withdrew" {
			t.Errorf("cancel body = %v, %v", body, err)
		}
		_, _ = io.WriteString(w, `{"workflow_id":"invoice-42","run_id":"selected-run","command_id":"command-9",`+
			`"command_status":"accepted","outcome":"cancelled","reason":"customer withdrew","target_scope":"instance"}`)
	}))
	defer server.Close()
	sdk, err := New(Config{Endpoint: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	handle := &Handle[string]{WorkflowID: "invoice-42", RunID: "selected-run", client: sdk}
	receipt, err := handle.Cancel(t.Context(), CancelOptions{Reason: "customer withdrew"})
	if err != nil || receipt.CommandID != "command-9" {
		t.Fatalf("cancel = %+v, %v", receipt, err)
	}
}

func TestCancelReportsServerRefusals(t *testing.T) {
	for _, test := range []struct {
		name, body string
		status     int
		code       string
	}{
		{"closed run", `{"workflow_id":"invoice-42","run_id":"selected-run","command_status":"rejected","outcome":"rejected_not_active","reason":"run_not_active"}`, http.StatusConflict, "run_not_active"},
		{"historical run", `{"workflow_id":"invoice-42","run_id":"selected-run","reason":"historical_run_command_rejected","target_scope":"run"}`, http.StatusConflict, "historical_run_command_rejected"},
		{"long reason", `{"reason":"invalid_cancellation_reason"}`, http.StatusUnprocessableEntity, "invalid_cancellation_reason"},
		{"terminated receipt", `{"workflow_id":"invoice-42","run_id":"selected-run","command_id":"c","command_status":"accepted","outcome":"terminated"}`, http.StatusOK, "invalid_cancellation_receipt"},
		{"other run receipt", `{"workflow_id":"invoice-42","run_id":"successor","command_id":"c","command_status":"accepted","outcome":"cancelled"}`, http.StatusOK, "invalid_cancellation_receipt"},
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
			_, err = handle.Cancel(t.Context(), CancelOptions{})
			var failure *Error
			if !errors.As(err, &failure) || failure.Code != test.code {
				t.Fatalf("cancel = %v, want %s", err, test.code)
			}
		})
	}
	var unselected Handle[string]
	if _, err := unselected.Cancel(t.Context(), CancelOptions{}); err == nil || !strings.Contains(err.Error(), "selected workflow run") {
		t.Fatalf("unselected cancel = %v", err)
	}
	sdk, err := New(Config{Endpoint: "http://127.0.0.1:1"})
	if err != nil {
		t.Fatal(err)
	}
	handle := &Handle[string]{WorkflowID: "invoice-42", RunID: "selected-run", client: sdk}
	if _, err := handle.Cancel(t.Context(), CancelOptions{Reason: strings.Repeat("x", 1001)}); err == nil ||
		!strings.Contains(err.Error(), "cancellation reason") {
		t.Fatalf("long reason = %v", err)
	}
}
