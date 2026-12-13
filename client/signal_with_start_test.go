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
	"go.durable-workflow.com/sdk/payload"
)

type swsOrder struct {
	ID string `json:"id"`
}

type swsNote struct {
	Text string `json:"text"`
}

var (
	swsWorkflow = dw.Workflow[swsOrder, string]("orders.inbox")
	swsSignal   = dw.Signal[swsNote]("note")
)

type swsRequest struct {
	WorkflowType    string          `json:"workflow_type"`
	TaskQueue       string          `json:"task_queue"`
	Input           payloadEnvelope `json:"input"`
	SignalInput     payloadEnvelope `json:"signal_input"`
	RequestID       string          `json:"request_id"`
	DuplicatePolicy string          `json:"duplicate_policy"`
	ClosedRunPolicy string          `json:"closed_run_policy"`
}

func swsServer(t *testing.T, capability bool, respond func(swsRequest) (int, map[string]any)) (*Client, *atomic.Int32) {
	t.Helper()
	var posts atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && r.URL.Path == "/api/cluster/info" {
			_ = json.NewEncoder(w).Encode(map[string]any{"capabilities": map[string]bool{"signal_with_start": capability}})
			return
		}
		if r.Method != http.MethodPost || r.URL.Path != "/api/workflows/order-42/signal-with-start/note" ||
			r.Header.Get("X-Durable-Workflow-Control-Plane-Version") != "2" {
			t.Errorf("unexpected signal-with-start request %s %s", r.Method, r.URL.Path)
		}
		posts.Add(1)
		var body swsRequest
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Error(err)
		}
		status, receipt := respond(body)
		w.WriteHeader(status)
		_ = json.NewEncoder(w).Encode(receipt)
	}))
	t.Cleanup(server.Close)
	c, err := New(Config{Endpoint: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	return c, &posts
}

func swsReceipt(body swsRequest, outcome string) map[string]any {
	return map[string]any{
		"workflow_id": "order-42", "run_id": "run-1", "signal_name": "note", "command_id": "command-1",
		"request_id": body.RequestID, "retained": false, "intent_verified": true, "start_outcome": outcome,
	}
}

func decodeOne[T any](t *testing.T, envelope payloadEnvelope) T {
	t.Helper()
	var values []T
	value, err := avro.DecodeBlob(envelope.Blob)
	if err == nil {
		err = value.Decode(&values)
	}
	if err != nil || envelope.Codec != "avro" || len(values) != 1 {
		t.Fatalf("envelope %+v decoded to %+v, %v", envelope, values, err)
	}
	return values[0]
}

func TestSignalWithStartSendsBothInputsAndThePolicies(t *testing.T) {
	var seen swsRequest
	c, _ := swsServer(t, true, func(body swsRequest) (int, map[string]any) {
		seen = body
		receipt := swsReceipt(body, StartOutcomeStartedNew)
		receipt["closed_run_id"] = "closed-run"
		return http.StatusAccepted, receipt
	})
	handle, receipt, err := SignalWithStart(t.Context(), c, swsWorkflow,
		SignalWithStartOptions{StartOptions: StartOptions{WorkflowID: "order-42", TaskQueue: " orders "}, ClosedRunPolicy: ClosedRunStartNew},
		swsOrder{ID: "42"}, swsSignal, swsNote{Text: "hello"})
	if err != nil {
		t.Fatal(err)
	}
	if handle.WorkflowID != "order-42" || handle.RunID != "run-1" || handle.client != c {
		t.Errorf("handle = %+v", handle)
	}
	if seen.WorkflowType != "orders.inbox" || seen.TaskQueue != "orders" || seen.DuplicatePolicy != "use-existing" ||
		seen.ClosedRunPolicy != "start_new_run" || !strings.HasPrefix(seen.RequestID, "sdk-go-signal-with-start-") {
		t.Errorf("request = %+v", seen)
	}
	if got := decodeOne[swsOrder](t, seen.Input); got.ID != "42" {
		t.Errorf("workflow input = %+v", got)
	}
	if got := decodeOne[swsNote](t, seen.SignalInput); got.Text != "hello" {
		t.Errorf("signal input = %+v", got)
	}
	want := SignalWithStartReceipt{CommandID: "command-1", RequestID: seen.RequestID, StartOutcome: StartOutcomeStartedNew, ClosedRunID: "closed-run"}
	if receipt != want {
		t.Errorf("receipt = %+v, want %+v", receipt, want)
	}
}

func TestSignalWithStartKeepsACallerKeyAndReportsARetainedReceipt(t *testing.T) {
	c, _ := swsServer(t, true, func(body swsRequest) (int, map[string]any) {
		if body.RequestID != "inbox-key" || body.DuplicatePolicy != "fail" || body.ClosedRunPolicy != "reject" {
			t.Errorf("request = %+v", body)
		}
		receipt := swsReceipt(body, StartOutcomeReturnedExistingActive)
		receipt["retained"] = true
		return http.StatusOK, receipt
	})
	_, receipt, err := SignalWithStart(t.Context(), c, swsWorkflow,
		SignalWithStartOptions{StartOptions: StartOptions{WorkflowID: "order-42", TaskQueue: "orders"}, OpenRunPolicy: OpenRunFail, RequestID: "inbox-key"},
		swsOrder{}, swsSignal, swsNote{})
	if err != nil {
		t.Fatal(err)
	}
	if !receipt.Retained || receipt.RequestID != "inbox-key" || receipt.StartOutcome != StartOutcomeReturnedExistingActive {
		t.Errorf("receipt = %+v", receipt)
	}
}

func TestSignalWithStartRefusals(t *testing.T) {
	options := SignalWithStartOptions{StartOptions: StartOptions{WorkflowID: "order-42", TaskQueue: "orders"}}
	t.Run("capability", func(t *testing.T) {
		c, posts := swsServer(t, false, nil)
		_, _, err := SignalWithStart(t.Context(), c, swsWorkflow, options, swsOrder{}, swsSignal, swsNote{})
		var refusal *Error
		if !errors.As(err, &refusal) || refusal.Code != "signal_with_start_unavailable" || posts.Load() != 0 {
			t.Fatalf("error = %v after %d posts", err, posts.Load())
		}
	})
	t.Run("server", func(t *testing.T) {
		c, _ := swsServer(t, true, func(swsRequest) (int, map[string]any) {
			return http.StatusConflict, map[string]any{"reason": "run_not_active", "message": "closed"}
		})
		_, _, err := SignalWithStart(t.Context(), c, swsWorkflow, options, swsOrder{}, swsSignal, swsNote{})
		var refusal *Error
		if !errors.As(err, &refusal) || refusal.Code != "run_not_active" || refusal.StatusCode != http.StatusConflict {
			t.Fatalf("error = %v", err)
		}
	})
	for name, change := range map[string]func(map[string]any){
		"workflow":        func(r map[string]any) { r["workflow_id"] = "order-43" },
		"run":             func(r map[string]any) { r["run_id"] = "" },
		"command":         func(r map[string]any) { delete(r, "command_id") },
		"signal":          func(r map[string]any) { r["signal_name"] = "other" },
		"request":         func(r map[string]any) { r["request_id"] = "other" },
		"intent":          func(r map[string]any) { r["intent_verified"] = false },
		"outcome":         func(r map[string]any) { r["start_outcome"] = "" },
		"closed run":      func(r map[string]any) { r["closed_run_id"] = "closed" },
		"unknown outcome": func(r map[string]any) { r["start_outcome"] = "reused" },
	} {
		t.Run("receipt "+name, func(t *testing.T) {
			c, _ := swsServer(t, true, func(body swsRequest) (int, map[string]any) {
				receipt := swsReceipt(body, StartOutcomeReturnedExistingActive)
				change(receipt)
				return http.StatusOK, receipt
			})
			_, _, err := SignalWithStart(t.Context(), c, swsWorkflow, options, swsOrder{}, swsSignal, swsNote{})
			var refusal *Error
			if !errors.As(err, &refusal) || refusal.Code != "invalid_signal_with_start_receipt" {
				t.Fatalf("error = %v", err)
			}
		})
	}
}

func TestSignalWithStartValidatesBeforeAnyRequest(t *testing.T) {
	c, posts := swsServer(t, true, nil)
	valid := SignalWithStartOptions{StartOptions: StartOptions{WorkflowID: "order-42", TaskQueue: "orders"}}
	for name, options := range map[string]SignalWithStartOptions{
		"workflow ID":   {StartOptions: StartOptions{WorkflowID: "order/42", TaskQueue: "orders"}},
		"task queue":    {StartOptions: StartOptions{WorkflowID: "order-42", TaskQueue: " "}},
		"open policy":   {StartOptions: valid.StartOptions, OpenRunPolicy: "terminate-existing"},
		"closed policy": {StartOptions: valid.StartOptions, ClosedRunPolicy: "reopen"},
		"request ID":    {StartOptions: valid.StartOptions, RequestID: "workflow-signal:1"},
	} {
		if _, _, err := SignalWithStart(t.Context(), c, swsWorkflow, options, swsOrder{}, swsSignal, swsNote{}); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	if _, _, err := SignalWithStart(t.Context(), c, swsWorkflow, valid, swsOrder{}, dw.Signal[swsNote](" "), swsNote{}); err == nil {
		t.Error("accepted an empty signal name")
	}
	if _, _, err := SignalWithStart(t.Context(), c, dw.Workflow[swsOrder, string](""), valid, swsOrder{}, swsSignal, swsNote{}); err == nil {
		t.Error("accepted an empty workflow type")
	}
	if _, _, err := SignalWithStart(t.Context(), nil, swsWorkflow, valid, swsOrder{}, swsSignal, swsNote{}); err == nil {
		t.Error("accepted a nil client")
	}
	protected := *c
	protected.payloadCodec = payload.Codec{Protector: testPayloadProtector{}}
	keyed := valid
	keyed.RequestID = "inbox-key"
	if _, _, err := SignalWithStart(t.Context(), &protected, swsWorkflow, keyed, swsOrder{}, swsSignal, swsNote{}); !errors.Is(err, ErrPreparedCommandRequired) {
		t.Errorf("keyed protected request = %v", err)
	}
	if posts.Load() != 0 {
		t.Fatalf("invalid requests reached the Server %d times", posts.Load())
	}
}
