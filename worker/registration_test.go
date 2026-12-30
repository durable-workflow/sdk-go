package worker

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/internal/transport"
	"go.durable-workflow.com/sdk/payload"
	"go.durable-workflow.com/sdk/worker/internal/registrationtest/alpha"
)

const fixtureFence = "00112233445566778899aabbccddeeff"

func TestRegisterAndDeregisterTheSameIncarnation(t *testing.T) {
	t.Parallel()

	var shutdownRequests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Namespace") != "billing" {
			t.Error("worker sent the wrong namespace")
		}
		if r.URL.Path != "/api/cluster/info" && r.Header.Get(protocolHeader) != protocolVersion {
			t.Error("worker sent the wrong protocol version")
		}

		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/cluster/info":
			_, _ = io.WriteString(w, `{"version":"`+minimumServerVersion+`","limits":{"max_payload_bytes":2048,"max_workflow_task_completion_bytes":8192},"worker_protocol":{
				"version":"1.23",
				"server_capabilities":{"query_tasks":true,"unrelated":{"version":1},
					"cooperative_cancellation":true,"activity_cancellation_acknowledgement":true}
			}}`)
		case r.Method == http.MethodPost && r.URL.Path == "/api/worker/register":
			var declaration struct {
				WorkerID   string                           `json:"worker_id"`
				Runtime    string                           `json:"runtime"`
				Queue      string                           `json:"task_queue"`
				Names      []string                         `json:"supported_activity_types"`
				WorkSlots  *int                             `json:"max_concurrent_workflow_tasks"`
				ActSlots   *int                             `json:"max_concurrent_activity_tasks"`
				Affinities map[string]capabilityDeclaration `json:"capability_manifest"`
				Workflows  []string                         `json:"supported_workflow_types"`
				Commands   map[string]commandContract       `json:"workflow_command_contracts"`
			}
			if err := json.NewDecoder(r.Body).Decode(&declaration); err != nil {
				t.Error("worker sent an invalid registration body")
			}
			if declaration.WorkerID != "go-probe" || declaration.Runtime != "go" || declaration.Queue != "billing-worker" || !slices.Equal(declaration.Names, []string{"billing.charge", "billing.legacy"}) {
				t.Errorf("worker declared unexpected activity settings: %+v", declaration)
			}
			if !slices.Equal(declaration.Workflows, []string{"billing.invoice", "billing.invoice.legacy"}) {
				t.Errorf("unexpected workflow types: %v", declaration.Workflows)
			}
			if declaration.WorkSlots == nil || *declaration.WorkSlots != 10 || declaration.ActSlots == nil || *declaration.ActSlots != 10 {
				t.Error("registration did not declare the default ten slots for each supported task family")
			}
			for _, name := range declaration.Workflows {
				commands := declaration.Commands[name]
				if !slices.Equal(commands.Signals, []string{"approve"}) ||
					!slices.Equal(commands.Queries, []string{"status"}) ||
					!slices.Equal(commands.Updates, []string{"address"}) {
					t.Errorf("unexpected %s commands: %+v", name, commands)
				}
				if commands.UpdateValidators == nil || len(commands.UpdateValidators) != 0 ||
					len(commands.UpdateContracts) != 1 || commands.UpdateContracts[0].Name != "address" ||
					!slices.Equal(commands.UpdateContracts[0].Parameters, []updateParameter{{Name: "input", Type: "array", Required: true}}) {
					t.Errorf("workflow %s update parameter contract = %+v", name, commands.UpdateContracts)
				}
				// Native treats a contract as durable, and so runs update
				// validators, only when every declared query has a contract.
				if len(commands.QueryContracts) != 1 || !commands.QueryContracts[0].matches(goOpenQueryContract("status")) {
					t.Errorf("workflow %s query contract = %+v", name, commands.QueryContracts)
				}
				if len(commands.SignalContracts) != 0 {
					t.Errorf("workflow %s declared protected signal contracts without a protector: %+v", name, commands.SignalContracts)
				}
			}
			for name, supported := range map[string]bool{"local_activities": true, "sticky_execution": false, "worker_sessions": true} {
				if got := declaration.Affinities[name]; got.Supported != supported || got.MinimumProtocolVersion != "1.18" {
					t.Errorf("worker declared unexpected %s capability: %+v", name, got)
				}
			}
			w.WriteHeader(http.StatusCreated)
			_, _ = io.WriteString(w, `{"registered":true,"worker_id":"go-probe","task_queue":"billing-worker","namespace":"billing","runtime":"go","registration_token":"`+fixtureFence+`"}`)
		case r.Method == http.MethodPost && r.URL.Path == "/api/worker/registrations/go-probe/deregister":
			shutdownRequests.Add(1)
			var body struct {
				Token string `json:"registration_token"`
			}
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.Token != fixtureFence {
				t.Error("worker did not retain its incarnation fence")
			}
			_, _ = io.WriteString(w, `{"outcome":"deregistered","worker_id":"go-probe","registration_token":"`+fixtureFence+`","recovered_workflow_task_count":0}`)
		default:
			t.Errorf("unexpected worker request %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()

	var registry Registry
	if err := RegisterActivityWithOptions(&registry, durableworkflow.Activity[input, string]("billing.charge"), alpha.Run, ActivityRegistrationOptions{Aliases: []string{"billing.legacy"}}); err != nil {
		t.Fatal(err)
	}
	registerInvoiceWorkflow(t, &registry)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	registration, err := Register(ctx, &registry, Config{
		Endpoint: server.URL, Namespace: "billing", WorkerID: "\u200bgo-probe ", TaskQueue: "billing-worker",
	})
	if err != nil || registration.WorkerID() != "go-probe" {
		t.Fatalf("register worker: %v", err)
	}
	if registration.payloadLimits.payload() != 2048 || registration.payloadLimits.completion() != 8192 {
		t.Errorf("registration did not retain advertised payload limits: %+v", registration.payloadLimits)
	}
	for range 2 {
		if err := registration.Deregister(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if shutdownRequests.Load() != 2 {
		t.Fatalf("deregistration requests = %d, want 2", shutdownRequests.Load())
	}
}

func TestRegistryFailurePreventsWorkerDiscovery(t *testing.T) {
	t.Parallel()

	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		w.WriteHeader(http.StatusBadRequest)
	}))
	defer server.Close()

	var registry Registry
	want := RegisterActivity(&registry, durableworkflow.Activity[input, string](""), alpha.Run)
	_, err := Register(context.Background(), &registry, Config{
		Endpoint: server.URL, WorkerID: "go-probe", TaskQueue: "billing-worker",
	})
	if !errors.Is(err, want) || requests.Load() != 0 {
		t.Fatalf("invalid worker registry made %d requests and returned %v", requests.Load(), err)
	}
}

func workerReceipt() map[string]any {
	return map[string]any{
		"registered": true, "worker_id": "fixture-worker", "task_queue": "queue",
		"namespace": "default", "runtime": "go", "registration_token": fixtureFence,
	}
}

func TestRegistrationAppliesPollTimeoutToAllTaskFamilies(t *testing.T) {
	for _, tc := range []struct {
		name    string
		timeout time.Duration
		want    int
	}{
		{"default", 0, 1},
		{"immediate", -1, 0},
		{"explicit", 5 * time.Second, 5},
		{"maximum", time.Minute, 60},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var accepted atomic.Bool
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/api/cluster/info":
					_, _ = io.WriteString(w, clusterInfo)
				case "/api/worker/register":
					accepted.Store(true)
					_ = json.NewEncoder(w).Encode(workerReceipt())
				case "/api/worker/workflow-tasks/poll", "/api/worker/activity-tasks/poll", "/api/worker/query-tasks/poll":
					var body struct {
						Timeout *int `json:"timeout_seconds"`
					}
					if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.Timeout == nil || *body.Timeout != tc.want {
						t.Errorf("poll %s timeout = %v, error = %v, want %d", r.URL.Path, body.Timeout, err, tc.want)
					}
					_, _ = io.WriteString(w, `{"task":null}`)
				default:
					t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
					w.WriteHeader(http.StatusNotFound)
				}
			}))
			defer server.Close()

			var registry Registry
			if err := RegisterActivity(&registry, durableworkflow.Activity[input, string]("billing.charge"), alpha.Run); err != nil {
				t.Fatal(err)
			}
			registerInvoiceWorkflow(t, &registry)
			names, err := registry.HandlerTypes()
			if err != nil || !slices.Equal(names.Workflows, []string{"billing.invoice", "billing.invoice.legacy"}) ||
				!slices.Equal(names.Activities, []string{"billing.charge"}) {
				t.Fatalf("declared handler names = %+v, %v", names, err)
			}
			calls := 0
			client := &http.Client{Timeout: 2 * time.Second}
			registered, err := Register(t.Context(), &registry, Config{
				Endpoint: server.URL, WorkerID: "fixture-worker", TaskQueue: "queue", PollTimeout: tc.timeout,
				HTTPClient: client,
				OnRegistered: func(got HandlerTypes) {
					calls++
					if !accepted.Load() || !slices.Equal(got.Workflows, names.Workflows) || !slices.Equal(got.Activities, names.Activities) {
						t.Errorf("registration callback received %+v before or without matching registration", got)
					}
				},
			})
			if err != nil || calls != 1 {
				t.Fatalf("register worker = %v with %d confirmations", err, calls)
			}
			if (registered.pollTransport() != registered.http) != (tc.timeout != 0) || client.Timeout != 2*time.Second {
				t.Fatal("the caller's HTTP timeout must stay unchanged outside an explicit poll")
			}
			for _, poll := range []func(context.Context) (bool, error){registered.RunOneWorkflow, registered.RunOneActivity, registered.RunOneQuery} {
				if worked, err := poll(t.Context()); worked || err != nil {
					t.Fatalf("empty poll = %v, %v", worked, err)
				}
			}
		})
	}
}

func TestRegistrationCallbackPanicDeregistersTheIncarnation(t *testing.T) {
	var deregistered atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/cluster/info":
			_, _ = io.WriteString(w, clusterInfo)
		case "/api/worker/register":
			_ = json.NewEncoder(w).Encode(workerReceipt())
		case "/api/worker/registrations/fixture-worker/deregister":
			var body struct {
				Token string `json:"registration_token"`
			}
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.Token != fixtureFence {
				t.Error("callback cleanup did not use the registered fence")
			}
			deregistered.Add(1)
			_, _ = io.WriteString(w, `{"outcome":"deregistered","worker_id":"fixture-worker","registration_token":"`+fixtureFence+`","recovered_workflow_task_count":0}`)
		default:
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()

	registration, err := Register(t.Context(), &Registry{}, Config{
		Endpoint: server.URL, WorkerID: "fixture-worker", TaskQueue: "queue",
		OnRegistered: func(HandlerTypes) { panic("callback diagnostic") },
	})
	if registration != nil || err == nil || err.Error() != "worker registration callback panicked" || deregistered.Load() != 1 {
		t.Fatalf("register = %v, %v, deregistered %d times", registration, err, deregistered.Load())
	}
}

func TestRegistrationRefusesPollTimeoutOutsideTheServerRange(t *testing.T) {
	for _, timeout := range []time.Duration{61 * time.Second, 1500 * time.Millisecond, time.Millisecond} {
		_, err := Register(t.Context(), &Registry{}, Config{
			WorkerID: "fixture-worker", TaskQueue: "queue", PollTimeout: timeout,
			OnRegistered: func(HandlerTypes) { t.Error("invalid settings reported successful registration") },
		})
		if err == nil || !strings.Contains(err.Error(), "whole seconds up to one minute") {
			t.Errorf("register with poll timeout %d = %v", timeout, err)
		}
	}
}

func expectTransportCode(t *testing.T, err error, code string, status int) {
	t.Helper()
	var got *transport.Error
	if !errors.As(err, &got) || got.Code != code || got.StatusCode != status {
		t.Fatalf("error = %v, want %q and status %d", err, code, status)
	}
}

func TestWorkerRejectsMismatchedRegistrationReceipts(t *testing.T) {
	for _, tc := range []struct {
		name  string
		field string
		value any
	}{
		{"registered flag", "registered", false},
		{"worker ID", "worker_id", "different"},
		{"task queue", "task_queue", "different"},
		{"namespace", "namespace", "different"},
		{"runtime", "runtime", "php"},
		{"missing token", "registration_token", ""},
		{"invalid token format", "registration_token", "fixture-invalid"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			receipt := workerReceipt()
			receipt[tc.field] = tc.value
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/api/cluster/info" {
					_, _ = io.WriteString(w, clusterInfo)
					return
				}
				_ = json.NewEncoder(w).Encode(receipt)
			}))
			defer server.Close()
			_, err := Register(t.Context(), &Registry{}, Config{
				Endpoint: server.URL, WorkerID: "fixture-worker", TaskQueue: "queue",
				OnRegistered: func(HandlerTypes) { t.Error("invalid receipt reported successful registration") },
			})
			expectTransportCode(t, err, "invalid_registration_receipt", 0)
		})
	}
}

func TestProtectedRegistrationRequiresTheExactNamespace(t *testing.T) {
	for _, tc := range []struct {
		name      string
		codec     payload.Codec
		namespace string
		wantError bool
	}{
		{name: "ordinary accepts server spelling", namespace: "default"},
		{name: "protection uses exact spelling", namespace: "Default", codec: payload.Codec{Protector: &commandPayloadProtector{}}},
		{name: "protection refuses a spelling change", namespace: "default", codec: payload.Codec{Protector: &commandPayloadProtector{}}, wantError: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var cleanup, notified atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/api/cluster/info":
					_, _ = io.WriteString(w, clusterInfo)
				case "/api/worker/register":
					receipt := workerReceipt()
					receipt["namespace"] = "Default"
					_ = json.NewEncoder(w).Encode(receipt)
				case "/api/worker/registrations/fixture-worker/deregister":
					var body struct {
						Token string `json:"registration_token"`
					}
					if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.Token != fixtureFence ||
						r.Header.Get("X-Namespace") != tc.namespace {
						t.Error("cleanup did not use its original registration fence")
					}
					cleanup.Add(1)
					_, _ = io.WriteString(w, `{"worker_id":"fixture-worker","registration_token":"`+fixtureFence+`","outcome":"deregistered","recovered_workflow_task_count":0}`)
				default:
					t.Errorf("unexpected route %s", r.URL.Path)
					w.WriteHeader(http.StatusNotFound)
				}
			}))
			defer server.Close()
			registration, err := Register(t.Context(), &Registry{}, Config{
				Endpoint: server.URL, WorkerID: "fixture-worker", TaskQueue: "queue", Namespace: tc.namespace,
				PayloadCodec: tc.codec, OnRegistered: func(HandlerTypes) { notified.Add(1) },
			})
			if tc.wantError {
				expectTransportCode(t, err, "protected_payload_namespace_mismatch", 0)
				if registration != nil || cleanup.Load() != 1 || notified.Load() != 0 {
					t.Fatal("a mismatched registration skipped cleanup or entered the callback")
				}
				return
			}
			if err != nil || registration == nil || cleanup.Load() != 0 || notified.Load() != 1 ||
				registration.payloadCodec.Protector != tc.codec.Protector || registration.namespace != "Default" {
				t.Fatalf("unexpected registration for namespace %q: %v", tc.namespace, err)
			}
		})
	}
}

func TestDeregisterRejectsMismatchedReceiptsAndPreservesRefusals(t *testing.T) {
	for _, tc := range []struct {
		name   string
		field  string
		value  any
		status int
		code   string
	}{
		{"worker ID", "worker_id", "different", 0, "invalid_deregistration_receipt"},
		{"outcome", "outcome", "unknown", 0, "invalid_deregistration_receipt"},
		{"token", "registration_token", "different", 0, "invalid_deregistration_receipt"},
		{"missing count", "recovered_workflow_task_count", nil, 0, "invalid_deregistration_receipt"},
		{"negative count", "recovered_workflow_task_count", -1, 0, "invalid_deregistration_receipt"},
		{"server refused deregistration", "", nil, http.StatusServiceUnavailable, "backend_lock_pressure"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				if tc.status != 0 {
					w.WriteHeader(tc.status)
					_ = json.NewEncoder(w).Encode(map[string]string{"reason": tc.code})
					return
				}
				receipt := map[string]any{
					"worker_id": "fixture-worker", "registration_token": fixtureFence,
					"outcome": "deregistered", "recovered_workflow_task_count": 0,
				}
				receipt[tc.field] = tc.value
				_ = json.NewEncoder(w).Encode(receipt)
			}))
			defer server.Close()
			httpClient, err := transport.New(transport.Config{Endpoint: server.URL})
			if err != nil {
				t.Fatal(err)
			}
			registration := &Registration{
				http: httpClient, workerID: "fixture-worker", token: fixtureFence,
				activitySlot: make(chan struct{}, 1), workflowSlot: make(chan struct{}, 1), activityPoll: make(chan struct{}, 1), workflowPoll: make(chan struct{}, 1), querySlot: make(chan struct{}, 1),
			}
			expectTransportCode(t, registration.Deregister(t.Context()), tc.code, tc.status)
		})
	}
}

func TestRegisterPreservesTheServerRefusal(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/cluster/info" {
			_, _ = io.WriteString(w, clusterInfo)
			return
		}
		w.WriteHeader(http.StatusConflict)
		_, _ = io.WriteString(w, `{"reason":"worker_capability_manifest_mismatch"}`)
	}))
	defer server.Close()
	_, err := Register(t.Context(), &Registry{}, Config{
		Endpoint: server.URL, WorkerID: "fixture-worker", TaskQueue: "queue",
	})
	expectTransportCode(t, err, "worker_capability_manifest_mismatch", http.StatusConflict)
}

func TestInvalidWorkerConfigDoesNotContactServer(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		t.Error("invalid worker config reached the server")
		w.WriteHeader(http.StatusBadRequest)
	}))
	defer server.Close()

	for _, values := range [][2]string{
		{strings.Repeat("w", 256), "queue"},
		{"worker", strings.Repeat("q", 256)},
		{string([]byte{255}), "queue"},
		{"\u00a0 ", "queue"},
		{"worker", ""},
	} {
		_, err := Register(t.Context(), &Registry{}, Config{
			Endpoint: server.URL, WorkerID: values[0], TaskQueue: values[1],
		})
		if err == nil {
			t.Error("invalid worker configuration was accepted")
		}
	}
}

func TestDeregisterOnNilAndZeroRegistrationReturnsError(t *testing.T) {
	for _, registration := range []*Registration{nil, {}} {
		if registration.WorkerID() != "" {
			t.Fatal("empty registration returned a worker ID")
		}
		if registration.Deregister(t.Context()) == nil {
			t.Fatal("empty registration returned a success")
		}
	}
}
