package client

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// startServer answers POST /api/workflows with status and body, and records
// each request body as raw JSON fields.
func startServer(t *testing.T, status int, body string) (*Client, *[]map[string]json.RawMessage) {
	t.Helper()
	var requests []map[string]json.RawMessage
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/api/workflows" {
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
		}
		var fields map[string]json.RawMessage
		if err := json.NewDecoder(r.Body).Decode(&fields); err != nil {
			t.Error(err)
		}
		requests = append(requests, fields)
		w.WriteHeader(status)
		_, _ = io.WriteString(w, body)
	}))
	t.Cleanup(server.Close)
	c, err := New(Config{Endpoint: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	return c, &requests
}

// The start options use the Server's start API field names and are sent
// only when set (#448).
func TestStartSendsTheStartOptionsOnlyWhenSet(t *testing.T) {
	c, requests := startServer(t, http.StatusCreated,
		`{"workflow_id":"order-42","run_id":"run-1","outcome":"started_new"}`)
	handle, err := c.StartNamed(t.Context(), "orders.process", StartOptions{WorkflowID: "order-42", TaskQueue: "orders"})
	if err != nil || handle.StartOutcome != StartOutcomeStartedNew {
		t.Fatalf("start = %+v, %v", handle, err)
	}
	for _, field := range []string{"duplicate_policy", "execution_timeout_seconds", "run_timeout_seconds", "memo", "search_attributes"} {
		if _, sent := (*requests)[0][field]; sent {
			t.Errorf("an unset option sent %s", field)
		}
	}
	options := StartOptions{
		WorkflowID: "order-42", TaskQueue: "orders", DuplicatePolicy: DuplicatePolicyFail,
		ExecutionTimeout: time.Hour, RunTimeout: 90 * time.Second,
		Memo:             map[string]any{"customer": "acme", "lines": []any{1, 2}},
		SearchAttributes: map[string]any{"Region": "eu", "Priority": 3},
	}
	if _, err := c.StartNamed(t.Context(), "orders.process", options); err != nil {
		t.Fatal(err)
	}
	want := map[string]string{
		"duplicate_policy": `"fail"`, "execution_timeout_seconds": `3600`, "run_timeout_seconds": `90`,
		"memo": `{"customer":"acme","lines":[1,2]}`, "search_attributes": `{"Priority":3,"Region":"eu"}`,
	}
	for field, value := range want {
		if got := string((*requests)[1][field]); got != value {
			t.Errorf("%s = %s, want %s", field, got, value)
		}
	}
	if _, err := c.StartNamed(t.Context(), "orders.process", StartOptions{
		WorkflowID: "order-42", TaskQueue: "orders", Memo: map[string]any{}, SearchAttributes: map[string]any{},
	}); err != nil {
		t.Fatal(err)
	}
	if _, sent := (*requests)[2]["memo"]; sent {
		t.Error("an empty memo was sent")
	}
}

// use-existing returns the open run and reports the Server's outcome.
func TestStartReportsTheReturnedExistingRun(t *testing.T) {
	c, requests := startServer(t, http.StatusOK,
		`{"workflow_id":"order-42","run_id":"run-1","outcome":"returned_existing_active","command_status":"accepted"}`)
	handle, err := c.StartNamed(t.Context(), "orders.process",
		StartOptions{WorkflowID: "order-42", TaskQueue: "orders", DuplicatePolicy: DuplicatePolicyUseExisting})
	if err != nil || handle.RunID != "run-1" || handle.StartOutcome != StartOutcomeReturnedExistingActive {
		t.Fatalf("start = %+v, %v", handle, err)
	}
	if got := string((*requests)[0]["duplicate_policy"]); got != `"use-existing"` {
		t.Errorf("duplicate_policy = %s", got)
	}
	// Only use-existing can return an existing run.
	_, err = c.StartNamed(t.Context(), "orders.process", StartOptions{WorkflowID: "order-42", TaskQueue: "orders"})
	var refusal *Error
	if !errors.As(err, &refusal) || refusal.Code != "invalid_start_outcome" {
		t.Fatalf("an unrequested existing run = %v", err)
	}
}

func TestStartRefusesAnUnknownOutcome(t *testing.T) {
	c, _ := startServer(t, http.StatusCreated, `{"workflow_id":"order-42","run_id":"run-1","outcome":"redriven"}`)
	_, err := c.StartNamed(t.Context(), "orders.process", StartOptions{WorkflowID: "order-42", TaskQueue: "orders"})
	var refusal *Error
	if !errors.As(err, &refusal) || refusal.Code != "invalid_start_outcome" {
		t.Fatalf("unknown outcome = %v", err)
	}
}

// The Server's refusals keep their reason as the error code.
func TestStartReportsTheServersRefusals(t *testing.T) {
	for _, test := range []struct {
		status     int
		body, code string
	}{
		{http.StatusConflict, `{"reason":"instance_already_started","outcome":"rejected_duplicate"}`, "instance_already_started"},
		{http.StatusUnprocessableEntity, `{"reason":"workflow_memo_validation_failed"}`, "workflow_memo_validation_failed"},
		{http.StatusUnprocessableEntity, `{"reason":"validation_failed","errors":{"search_attributes":["x"]}}`, "validation_failed"},
	} {
		c, _ := startServer(t, test.status, test.body)
		_, err := c.StartNamed(t.Context(), "orders.process", StartOptions{WorkflowID: "order-42", TaskQueue: "orders"})
		var refusal *Error
		if !errors.As(err, &refusal) || refusal.StatusCode != test.status || refusal.Code != test.code {
			t.Errorf("%s: %v", test.code, err)
		}
	}
}

func TestStartOptionsAreCheckedBeforeAnyRequest(t *testing.T) {
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { requests.Add(1) }))
	t.Cleanup(server.Close)
	c, err := New(Config{Endpoint: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	for name, options := range map[string]StartOptions{
		"policy":           {DuplicatePolicy: "reject"},
		"policy case":      {DuplicatePolicy: "Use-Existing"},
		"negative":         {ExecutionTimeout: -time.Second},
		"sub-second":       {RunTimeout: 500 * time.Millisecond},
		"fraction":         {ExecutionTimeout: 1500 * time.Millisecond},
		"beyond the limit": {RunTimeout: (maxWorkflowTimeout + 1) * time.Second},
		"cleanup fraction": {RunTimeout: time.Minute, TimeoutCleanup: 1500 * time.Millisecond},
		"cleanup too long": {RunTimeout: 48 * time.Hour, TimeoutCleanup: (maxTimeoutCleanup + 1) * time.Second},
		"cleanup = run":    {RunTimeout: time.Minute, TimeoutCleanup: time.Minute},
		"cleanup > exec":   {ExecutionTimeout: time.Minute, RunTimeout: time.Hour, TimeoutCleanup: 2 * time.Minute},
	} {
		options.WorkflowID, options.TaskQueue = "order-42", "orders"
		if _, err := c.StartNamed(t.Context(), "orders.process", options); err == nil {
			t.Errorf("%s: accepted %+v", name, options)
		}
		_, _, err := SignalWithStart(t.Context(), c, swsWorkflow, SignalWithStartOptions{StartOptions: options},
			swsOrder{}, swsSignal, swsNote{})
		if err == nil {
			t.Errorf("%s: signal-with-start accepted %+v", name, options)
		}
	}
	if requests.Load() != 0 {
		t.Fatalf("invalid options sent %d requests", requests.Load())
	}
	if _, err := (StartOptions{RunTimeout: maxWorkflowTimeout * time.Second}).fields(); err != nil {
		t.Errorf("the Server's maximum timeout was refused: %v", err)
	}
}

// Signal-with-start takes the same start options. They apply when the call
// starts a run, and the duplicate policy is the open-run policy.
func TestSignalWithStartSendsTheStartOptions(t *testing.T) {
	var raw map[string]json.RawMessage
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			_, _ = io.WriteString(w, `{"capabilities":{"signal_with_start":true}}`)
			return
		}
		raw = nil
		if err := json.NewDecoder(r.Body).Decode(&raw); err != nil {
			t.Error(err)
		}
		var requestID string
		_ = json.Unmarshal(raw["request_id"], &requestID)
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"workflow_id": "order-42", "run_id": "run-1", "signal_name": "note", "command_id": "command-1",
			"request_id": requestID, "intent_verified": true, "start_outcome": StartOutcomeStartedNew,
		})
	}))
	t.Cleanup(server.Close)
	c, err := New(Config{Endpoint: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	start := StartOptions{
		WorkflowID: "order-42", TaskQueue: "orders", ExecutionTimeout: time.Minute, RunTimeout: 30 * time.Second,
		Memo: map[string]any{"source": "inbox"}, SearchAttributes: map[string]any{"Region": "eu"},
	}
	for _, test := range []struct {
		duplicate DuplicatePolicy
		open      OpenRunPolicy
		want      string
	}{
		{"", "", `"use-existing"`},
		{DuplicatePolicyFail, "", `"fail"`},
		{DuplicatePolicyUseExisting, OpenRunUseExisting, `"use-existing"`},
		{"", OpenRunFail, `"fail"`},
	} {
		start.DuplicatePolicy = test.duplicate
		handle, _, err := SignalWithStart(t.Context(), c, swsWorkflow,
			SignalWithStartOptions{StartOptions: start, OpenRunPolicy: test.open}, swsOrder{}, swsSignal, swsNote{})
		if err != nil || handle.StartOutcome != StartOutcomeStartedNew {
			t.Fatalf("%+v: %+v, %v", test, handle, err)
		}
		got := map[string]string{}
		for _, field := range []string{"duplicate_policy", "execution_timeout_seconds", "run_timeout_seconds", "memo", "search_attributes"} {
			got[field] = string(raw[field])
		}
		want := map[string]string{
			"duplicate_policy": test.want, "execution_timeout_seconds": "60", "run_timeout_seconds": "30",
			"memo": `{"source":"inbox"}`, "search_attributes": `{"Region":"eu"}`,
		}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("%+v: request fields %v, want %v", test, got, want)
		}
	}
	start.DuplicatePolicy = DuplicatePolicyFail
	_, _, err = SignalWithStart(t.Context(), c, swsWorkflow,
		SignalWithStartOptions{StartOptions: start, OpenRunPolicy: OpenRunUseExisting}, swsOrder{}, swsSignal, swsNote{})
	if err == nil || !strings.Contains(err.Error(), "disagree") {
		t.Fatalf("conflicting policies = %v", err)
	}
}

// TimeoutCleanup is sent as timeout_cleanup_seconds only where the Server
// advertises timeout_cleanup, and the Server's refusal keeps its reason
// (sdk-go#449).
func TestStartReservesTimeoutCleanup(t *testing.T) {
	var advertised atomic.Bool
	var started []map[string]json.RawMessage
	refuse := atomic.Bool{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && r.URL.Path == "/api/cluster/info" {
			capabilities := map[string]any{}
			if advertised.Load() {
				capabilities["timeout_cleanup"] = map[string]any{"supported": true, "version": 1}
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"capabilities": capabilities})
			return
		}
		var fields map[string]json.RawMessage
		if err := json.NewDecoder(r.Body).Decode(&fields); err != nil {
			t.Error(err)
		}
		started = append(started, fields)
		if refuse.Load() {
			w.WriteHeader(http.StatusUnprocessableEntity)
			_, _ = io.WriteString(w, `{"reason":"timeout_cleanup_not_supported","task_queue":"orders","message":"No live worker on task queue [orders] advertises timeout cleanup."}`)
			return
		}
		w.WriteHeader(http.StatusCreated)
		_, _ = io.WriteString(w, `{"workflow_id":"order-42","run_id":"run-1","outcome":"started_new"}`)
	}))
	defer server.Close()
	c, err := New(Config{Endpoint: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	options := StartOptions{WorkflowID: "order-42", TaskQueue: "orders", RunTimeout: time.Hour, TimeoutCleanup: 5 * time.Minute}
	var refusal *Error
	if _, err := c.StartNamed(t.Context(), "orders.process", options); !errors.As(err, &refusal) || refusal.Code != "timeout_cleanup_unavailable" || len(started) != 0 {
		t.Fatalf("start without the capability = %v after %d starts", err, len(started))
	}
	advertised.Store(true)
	if _, err := c.StartNamed(t.Context(), "orders.process", options); err != nil {
		t.Fatal(err)
	}
	if got := string(started[0]["timeout_cleanup_seconds"]); got != "300" {
		t.Fatalf("timeout_cleanup_seconds = %s", got)
	}
	refuse.Store(true)
	if _, err := c.StartNamed(t.Context(), "orders.process", options); !errors.As(err, &refusal) ||
		refusal.StatusCode != http.StatusUnprocessableEntity || refusal.Code != "timeout_cleanup_not_supported" {
		t.Fatalf("refused start = %v", err)
	}
}
