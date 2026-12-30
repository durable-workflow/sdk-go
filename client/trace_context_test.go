package client

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/tracecontext"
)

const traceParent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"

func TestTraceParentUsesOnlyAdvertisedControlPlaneOperations(t *testing.T) {
	const native = `{"supported":true,"schema":"durable-workflow.trace-context","version":1,"max_context_bytes":4096,"operations":["start","signal","update"],"carrier_fields":["traceparent"]}`
	const withCancel = `{"supported":true,"schema":"durable-workflow.trace-context","version":1,"max_context_bytes":4096,"operations":["start","signal","update","cancel"],"carrier_fields":["traceparent"]}`
	const legacyPHP = `{"supported":true,"schema":"durable-workflow.trace-context","version":1,"max_context_bytes":4096,"dispatch_schema":"durable-workflow.queue-trace"}`
	for _, test := range []struct {
		name, capability, parent string
		failDiscovery            bool
		sendTrace, traceCancel   bool
	}{
		{name: "native", capability: native, parent: traceParent, sendTrace: true},
		{name: "with cancel", capability: withCancel, parent: traceParent, sendTrace: true, traceCancel: true},
		{name: "missing operations", capability: legacyPHP, parent: traceParent},
		{name: "disabled", capability: "null", parent: traceParent},
		{name: "malformed", capability: `{"supported":"true"}`, parent: traceParent},
		{name: "unknown version", capability: strings.Replace(native, `"version":1`, `"version":2`, 1), parent: traceParent},
		{name: "too small", capability: strings.Replace(native, "4096", "100", 1), parent: traceParent},
		{name: "discovery failure", parent: traceParent, failDiscovery: true},
		{name: "no trace requested", capability: native},
		{name: "invalid trace", capability: native, parent: strings.ToUpper(traceParent)},
	} {
		t.Run(test.name, func(t *testing.T) {
			type Input struct{ Value int }
			var discoveryCalls, businessCalls atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/api/cluster/info" {
					discoveryCalls.Add(1)
					if test.failDiscovery {
						http.Error(w, "unavailable", http.StatusServiceUnavailable)
						return
					}
					fmt.Fprintf(w, `{"worker_protocol":{"server_capabilities":{"observability_context":%s}}}`, test.capability)
					return
				}
				businessCalls.Add(1)
				var body map[string]any
				if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
					t.Errorf("decode %s: %v", r.URL.Path, err)
				}
				wantTrace := test.sendTrace
				var response string
				switch r.URL.Path {
				case "/api/workflows":
					response = `{"workflow_id":"order","run_id":"run"}`
				case "/api/workflows/order/runs/run/signal/approve":
					response = `{"workflow_id":"order","run_id":"run","signal_name":"approve","command_id":"signal"}`
				case "/api/workflows/order/runs/run/update/approve":
					if body["request_id"] != "update-key" {
						t.Error("trace changed the update admission key")
					}
					response = `{"workflow_id":"order","run_id":"run","update_id":"update","update_name":"approve","request_id":"update-key","update_status":"accepted"}`
				case "/api/workflows/order/runs/run/cancel":
					wantTrace = test.traceCancel
					response = `{"accepted":true,"workflow_id":"order","run_id":"run","cancellation_request":{
						"request_id":"cancel","requested_at":"2026-12-06T13:00:00Z","cleanup_deadline_at":"2026-12-06T13:00:01Z"}}`
				default:
					t.Errorf("unexpected request %s", r.URL.Path)
				}
				context, present := body["observability_context"]
				if wantTrace {
					want := map[string]any{"schema": "durable-workflow.trace-context", "version": float64(1),
						"carrier": map[string]any{"traceparent": traceParent}}
					if !reflect.DeepEqual(context, want) {
						t.Errorf("trace context for %s = %#v", r.URL.Path, context)
					}
				} else if present {
					t.Errorf("unexpected trace context for %s", r.URL.Path)
				}
				fmt.Fprint(w, response)
			}))
			defer server.Close()
			c, err := New(Config{Endpoint: server.URL})
			if err != nil {
				t.Fatal(err)
			}
			ctx := tracecontext.WithTraceParent(t.Context(), test.parent)
			run, err := c.StartNamed(ctx, "test", StartOptions{WorkflowID: "order", TaskQueue: "queue"}, Input{1})
			if err != nil {
				t.Fatal(err)
			}
			if err := Signal(ctx, run, dw.Signal[Input]("approve"), Input{2}); err != nil {
				t.Fatal(err)
			}
			if _, err := StartUpdate(ctx, run, dw.Update[Input, int]("approve"), Input{3}, UpdateOptions{RequestID: "update-key"}); err != nil {
				t.Fatal(err)
			}
			if _, err := run.Cancel(ctx, CancelOptions{}); err != nil {
				t.Fatal(err)
			}
			// The client asks for the payload storage once, and again after a
			// failure. A trace asks with each request.
			wantDiscoveries := int32(1)
			if test.failDiscovery {
				wantDiscoveries = 3
			}
			if test.parent == traceParent {
				wantDiscoveries += 4
			}
			if discoveryCalls.Load() != wantDiscoveries || businessCalls.Load() != 4 {
				t.Errorf("discovery calls = %d, business calls = %d", discoveryCalls.Load(), businessCalls.Load())
			}
		})
	}
}

func TestInvalidTraceParentClearsAnInheritedParent(t *testing.T) {
	ctx := tracecontext.WithTraceParent(context.Background(), traceParent)
	for _, parent := range []string{"", "01" + traceParent[2:], "00-" + strings.Repeat("0", 32) + traceParent[35:]} {
		if actual := tracecontext.TraceParent(tracecontext.WithTraceParent(ctx, parent)); actual != "" {
			t.Errorf("invalid trace parent preserved an inherited parent: %q", actual)
		}
	}
}

func TestTraceDiscoveryTimeoutPreservesWorkflowAdmission(t *testing.T) {
	var discoveryEnded atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/cluster/info" {
			<-r.Context().Done()
			discoveryEnded.Store(true)
			return
		}
		if r.Method != http.MethodPost || r.URL.Path != "/api/workflows" {
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
		}
		var body map[string]any
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body["observability_context"] != nil {
			t.Errorf("failed discovery changed the start body: %v", err)
		}
		fmt.Fprint(w, `{"workflow_id":"order","run_id":"run"}`)
	}))
	defer server.Close()
	c, err := New(Config{Endpoint: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	ctx := tracecontext.WithTraceParent(t.Context(), traceParent)
	run, err := c.StartNamed(ctx, "test", StartOptions{WorkflowID: "order", TaskQueue: "queue"})
	if err != nil || run.RunID != "run" {
		t.Fatalf("start after trace discovery returned %v, %v", run, err)
	}
	server.Close()
	if !discoveryEnded.Load() {
		t.Error("the trace discovery request kept running")
	}
}

func TestTraceDiscoveryYieldsToAShortOperationDeadline(t *testing.T) {
	var discoveries atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/cluster/info" && discoveries.Add(1) == 1 {
			fmt.Fprint(w, `{}`) // for the payload storage
			return
		}
		if r.Method != http.MethodPost || r.URL.Path != "/api/workflows" {
			t.Errorf("request under a short deadline was %s %s", r.Method, r.URL.Path)
		}
		fmt.Fprint(w, `{"workflow_id":"order","run_id":"run"}`)
	}))
	defer server.Close()
	c, err := New(Config{Endpoint: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 400*time.Millisecond)
	defer cancel()
	ctx = tracecontext.WithTraceParent(ctx, traceParent)
	if _, err := c.StartNamed(ctx, "test", StartOptions{WorkflowID: "order", TaskQueue: "queue"}); err != nil {
		t.Fatal(err)
	}
}
