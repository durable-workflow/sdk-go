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
	"go.durable-workflow.com/sdk/workflow"
)

const fixtureFence = "00112233445566778899aabbccddeeff"

func TestWorkflowTurnProtocolRequiresRegistrationAcknowledgement(t *testing.T) {
	for _, test := range []struct {
		name                       string
		discovery, acknowledgement bool
		selected                   string
		childDiscovery, childAck   bool
		flagDiscovery, flagAck     bool
		outcomeDiscovery           bool
		registrationMismatch       bool
	}{
		{name: "confirmed", discovery: true, acknowledgement: true, selected: workflowTurnsProtocol},
		{name: "unconfirmed", discovery: true, selected: protocolVersion},
		{name: "unsolicited acknowledgement", acknowledgement: true, selected: protocolVersion},
		{name: "child inputs confirmed", discovery: true, acknowledgement: true, selected: workflowTurnsProtocol, childDiscovery: true, childAck: true},
		{name: "child inputs unconfirmed", discovery: true, acknowledgement: true, selected: workflowTurnsProtocol, childDiscovery: true},
		{name: "child inputs unsolicited", discovery: true, acknowledgement: true, selected: workflowTurnsProtocol, childAck: true},
		{name: "child inputs need workflow turns", selected: protocolVersion, childDiscovery: true, childAck: true},
		{name: "flag reader confirmed", discovery: true, acknowledgement: true, selected: workflowTurnsProtocol, flagDiscovery: true, flagAck: true},
		{name: "flag reader unconfirmed", discovery: true, acknowledgement: true, flagDiscovery: true, registrationMismatch: true},
		{name: "flag reader needs turn acknowledgement", discovery: true, flagDiscovery: true, flagAck: true, registrationMismatch: true},
		{name: "flag reader unsolicited", discovery: true, acknowledgement: true, selected: workflowTurnsProtocol, flagAck: true},
		{name: "flag reader cannot negotiate without turns", selected: protocolVersion, flagDiscovery: true, flagAck: true},
		{name: "command outcome inputs offered", discovery: true, acknowledgement: true, selected: workflowTurnsProtocol, outcomeDiscovery: true},
		{name: "command outcome inputs need workflow turns", selected: protocolVersion, outcomeDiscovery: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			var registry Registry
			if err := RegisterWorkflow(&registry, durableworkflow.Workflow[durableworkflow.Unit, durableworkflow.Unit]("fixture.workflow"),
				func(workflow.Context, durableworkflow.Unit) (durableworkflow.Unit, error) {
					return durableworkflow.Unit{}, nil
				}); err != nil {
				t.Fatal(err)
			}
			var deregistered atomic.Int32
			capability := capabilityDeclaration{Supported: true, MinimumProtocolVersion: workflowTurnsProtocol}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/api/cluster/info":
					capabilities := map[string]any{"worker_deregistration_fencing": map[string]bool{"supported": true}}
					if test.discovery {
						capabilities[workflowTurnsCapability] = capability
					}
					if test.childDiscovery {
						capabilities[childTurnInputCapability] = capability
					}
					if test.flagDiscovery {
						capabilities[flagReaderCapability] = capability
					}
					if test.outcomeDiscovery {
						capabilities[outcomeInputCapability] = capability
					}
					_ = json.NewEncoder(w).Encode(map[string]any{"worker_protocol": map[string]any{"version": protocolVersion, "server_capabilities": capabilities}})
				case "/api/worker/register":
					var offer struct {
						Manifest map[string]capabilityDeclaration `json:"capability_manifest"`
					}
					if err := json.NewDecoder(r.Body).Decode(&offer); err != nil || r.Header.Get(protocolHeader) != protocolVersion ||
						offer.Manifest[workflowTurnsCapability].supportsWorkflowTurns() != test.discovery ||
						offer.Manifest[childTurnInputCapability].supportsWorkflowTurns() != (test.discovery && test.childDiscovery) ||
						offer.Manifest[flagReaderCapability].supportsWorkflowTurns() != (test.discovery && test.flagDiscovery) ||
						offer.Manifest[outcomeInputCapability].supportsWorkflowTurns() != (test.discovery && test.outcomeDiscovery) {
						t.Errorf("incorrect turn capability offer: %+v, %v", offer, err)
					}
					receipt := workerReceipt()
					reply := make(map[string]any)
					if test.acknowledgement {
						receipt["protocol_version"] = workflowTurnsProtocol
						reply[workflowTurnsCapability] = capability
					}
					if test.childAck {
						reply[childTurnInputCapability] = capability
					}
					if test.flagAck {
						reply[flagReaderCapability] = capability
					}
					receipt["server_capabilities"] = reply
					w.WriteHeader(http.StatusCreated)
					_ = json.NewEncoder(w).Encode(receipt)
				case "/api/worker/registrations/fixture-worker/deregister":
					var fence struct {
						Token string `json:"registration_token"`
					}
					if err := json.NewDecoder(r.Body).Decode(&fence); err != nil || fence.Token != fixtureFence {
						t.Error("mismatch cleanup did not prove the registration")
					}
					deregistered.Add(1)
					_ = json.NewEncoder(w).Encode(map[string]any{
						"outcome": "deregistered", "worker_id": "fixture-worker", "registration_token": fixtureFence,
						"recovered_workflow_task_count": 0,
					})
				default:
					t.Errorf("unexpected worker route %s", r.URL.Path)
					w.WriteHeader(http.StatusNotFound)
				}
			}))
			defer server.Close()
			registration, err := Register(t.Context(), &registry, Config{
				Endpoint: server.URL, WorkerID: "fixture-worker", TaskQueue: "queue",
			})
			if test.registrationMismatch {
				expectTransportCode(t, err, "sdk_behavior_flags_reader_registration_mismatch", 0)
				if registration != nil || deregistered.Load() != 1 {
					t.Fatal("unacknowledged reader registration remained active")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if want := test.discovery && test.acknowledgement && test.flagDiscovery && test.flagAck; registration.flagReader != want || deregistered.Load() != 0 {
				t.Fatalf("flag reader acknowledgement = %v, want %v", registration.flagReader, want)
			}
			if got := registration.workflowProtocol(); got != test.selected {
				t.Fatalf("registration selected protocol %s, want %s", got, test.selected)
			}
			if want := test.discovery && test.acknowledgement && test.childDiscovery && test.childAck; registration.childTurnInputs != want {
				t.Fatalf("child input acknowledgement = %v, want %v", registration.childTurnInputs, want)
			}
		})
	}
}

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
			_, _ = io.WriteString(w, `{"limits":{"max_payload_bytes":2048,"max_workflow_task_completion_bytes":8192},"worker_protocol":{
				"version":"1.23",
				"server_capabilities":{"query_tasks":true,"worker_deregistration_fencing":{"supported":true},"unrelated":{"version":1},
					"cooperative_cancellation":true,"activity_cancellation_acknowledgement":true}
			}}`)
		case r.Method == http.MethodPost && r.URL.Path == "/api/worker/register":
			var declaration struct {
				WorkerID   string                           `json:"worker_id"`
				Runtime    string                           `json:"runtime"`
				Queue      string                           `json:"task_queue"`
				Names      []string                         `json:"supported_activity_types"`
				Features   []string                         `json:"capabilities"`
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
			if !slices.Equal(declaration.Features, []string{"query_tasks", "activity_failure_cause_chain_reader"}) {
				t.Errorf("unexpected worker capabilities %v", declaration.Features)
			}
			if declaration.WorkSlots == nil || *declaration.WorkSlots != 10 || declaration.ActSlots == nil || *declaration.ActSlots != 10 {
				t.Error("registration did not declare the default ten slots for each supported task family")
			}
			if slices.Contains(declaration.Features, "cooperative_cancellation") {
				t.Error("mixed registration advertised cancellation before workflow-side support")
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
			for _, name := range []string{"local_activities", "sticky_execution", "worker_sessions"} {
				if got := declaration.Affinities[name]; got.Supported || got.MinimumProtocolVersion != "1.18" {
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

func TestActivityOnlyWorkerNegotiatesCooperativeCancellation(t *testing.T) {
	for _, acknowledge := range []bool{true, false} {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/api/cluster/info":
				_ = json.NewEncoder(w).Encode(map[string]any{"worker_protocol": map[string]any{
					"version": "1.20", "server_capabilities": map[string]any{
						"worker_deregistration_fencing":         map[string]bool{"supported": true},
						"cooperative_cancellation":              true,
						"activity_cancellation_acknowledgement": acknowledge,
					},
				}})
			case "/api/worker/register":
				var request struct {
					Capabilities []string `json:"capabilities"`
				}
				if err := json.NewDecoder(r.Body).Decode(&request); err != nil ||
					slices.Contains(request.Capabilities, "cooperative_cancellation") != acknowledge {
					t.Error("activity worker ignored the discovered acknowledgement capability")
				}
				w.WriteHeader(http.StatusCreated)
				_ = json.NewEncoder(w).Encode(workerReceipt())
			default:
				t.Errorf("unexpected request %s", r.URL.Path)
				w.WriteHeader(http.StatusNotFound)
			}
		}))
		t.Cleanup(server.Close)
		var registry Registry
		if err := RegisterActivity(&registry, durableworkflow.Activity[input, string]("billing.charge"), alpha.Run); err != nil {
			t.Fatal(err)
		}
		registration, err := Register(t.Context(), &registry, Config{
			Endpoint: server.URL, WorkerID: "fixture-worker", TaskQueue: "queue",
		})
		if err != nil {
			t.Fatal(err)
		}
		if registration.observeActivity != acknowledge {
			t.Fatalf("activity registration acknowledgement availability = %t, want %t", registration.observeActivity, acknowledge)
		}
	}
}

func TestWorkflowRegistrationNegotiatesCooperativeCancellation(t *testing.T) {
	for _, test := range []struct {
		name         string
		mixed        bool
		discovery    workerCancellationCapabilities
		receipt      workerCancellationCapabilities
		omitEcho     bool
		offer        bool
		wantMismatch bool
	}{
		{
			name:      "workflow only",
			discovery: workerCancellationCapabilities{CooperativeCancellation: true, WorkflowCancellationTurnRelease: true},
			receipt:   workerCancellationCapabilities{CooperativeCancellation: true, WorkflowCancellationTurnRelease: true},
			offer:     true,
		},
		{
			name: "mixed with both capabilities", mixed: true,
			discovery: workerCancellationCapabilities{CooperativeCancellation: true, CancellationAcknowledgement: true, WorkflowCancellationTurnRelease: true},
			receipt:   workerCancellationCapabilities{CooperativeCancellation: true, CancellationAcknowledgement: true, WorkflowCancellationTurnRelease: true},
			offer:     true,
		},
		{
			name: "mixed without activity stop receipts", mixed: true,
			discovery: workerCancellationCapabilities{CooperativeCancellation: true, WorkflowCancellationTurnRelease: true},
		},
		{
			name: "older runtime", mixed: true,
			discovery: workerCancellationCapabilities{CooperativeCancellation: true, CancellationAcknowledgement: true},
		},
		{
			name:      "receipt drops the release capability",
			discovery: workerCancellationCapabilities{CooperativeCancellation: true, WorkflowCancellationTurnRelease: true},
			receipt:   workerCancellationCapabilities{CooperativeCancellation: true},
			offer:     true, wantMismatch: true,
		},
		{
			name:      "receipt drops the worker offer",
			discovery: workerCancellationCapabilities{CooperativeCancellation: true, WorkflowCancellationTurnRelease: true},
			receipt:   workerCancellationCapabilities{CooperativeCancellation: true, WorkflowCancellationTurnRelease: true},
			offer:     true, omitEcho: true, wantMismatch: true,
		},
		{
			name: "mixed receipt drops activity stop receipts", mixed: true,
			discovery: workerCancellationCapabilities{CooperativeCancellation: true, CancellationAcknowledgement: true, WorkflowCancellationTurnRelease: true},
			receipt:   workerCancellationCapabilities{CooperativeCancellation: true, WorkflowCancellationTurnRelease: true},
			offer:     true, wantMismatch: true,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			var deregistered atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/api/cluster/info":
					capabilities := struct {
						workerCancellationCapabilities
						FencedDeregistration map[string]bool `json:"worker_deregistration_fencing"`
					}{test.discovery, map[string]bool{"supported": true}}
					_ = json.NewEncoder(w).Encode(map[string]any{"worker_protocol": map[string]any{
						"version": protocolVersion, "server_capabilities": capabilities,
					}})
				case "/api/worker/register":
					var request struct {
						Capabilities []string `json:"capabilities"`
					}
					if err := json.NewDecoder(r.Body).Decode(&request); err != nil ||
						slices.Contains(request.Capabilities, "cooperative_cancellation") != test.offer {
						t.Error("registration offered the wrong cooperative capability")
					}
					receipt := workerReceipt()
					receipt["protocol_version"] = protocolVersion
					receipt["server_capabilities"] = test.receipt
					if !test.omitEcho {
						receipt["capabilities"] = request.Capabilities
					}
					w.WriteHeader(http.StatusCreated)
					_ = json.NewEncoder(w).Encode(receipt)
				case "/api/worker/registrations/fixture-worker/deregister":
					var body struct {
						Token string `json:"registration_token"`
					}
					if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.Token != fixtureFence {
						t.Error("registration cleanup did not use the confirmed fence")
					}
					deregistered.Add(1)
					_ = json.NewEncoder(w).Encode(map[string]any{
						"outcome": "deregistered", "worker_id": "fixture-worker", "registration_token": fixtureFence,
						"recovered_workflow_task_count": 0,
					})
				default:
					t.Errorf("unexpected request %s", r.URL.Path)
					w.WriteHeader(http.StatusNotFound)
				}
			}))
			defer server.Close()
			var registry Registry
			if err := RegisterWorkflow(&registry, durableworkflow.Workflow[durableworkflow.Unit, durableworkflow.Unit]("test.workflow"),
				func(workflow.Context, durableworkflow.Unit) (durableworkflow.Unit, error) {
					return durableworkflow.Unit{}, nil
				}); err != nil {
				t.Fatal(err)
			}
			if test.mixed {
				if err := RegisterActivity(&registry, durableworkflow.Activity[input, string]("billing.charge"), alpha.Run); err != nil {
					t.Fatal(err)
				}
			}
			registered := false
			registration, err := Register(t.Context(), &registry, Config{
				Endpoint: server.URL, WorkerID: "fixture-worker", TaskQueue: "queue",
				OnRegistered: func(HandlerTypes) { registered = true },
			})
			if test.wantMismatch {
				expectTransportCode(t, err, "workflow_cancellation_registration_mismatch", 0)
				if registered || registration != nil || deregistered.Load() != 1 {
					t.Fatal("incompatible registration was not retired before the callback")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if !registered || registration.workflowCancellation != test.offer || registration.observeActivity != (test.offer && test.mixed) {
				t.Fatal("worker cancellation behavior differs from the confirmed registration")
			}
		})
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

func serveProtocolDiscovery(w http.ResponseWriter, version string, fencing bool) {
	protocol := map[string]any{
		"server_capabilities": map[string]any{"worker_deregistration_fencing": map[string]bool{"supported": fencing}},
	}
	if version != "" {
		protocol["version"] = version
	}
	_ = json.NewEncoder(w).Encode(map[string]any{"worker_protocol": protocol})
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
					_, _ = io.WriteString(w, `{"worker_protocol":{"version":"1.20","server_capabilities":{"query_tasks":true,"worker_deregistration_fencing":{"supported":true}}}}`)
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
			serveProtocolDiscovery(w, "1.20", true)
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

func TestWorkerNegotiatesAgainstTheAdvertisedVersion(t *testing.T) {
	for _, tc := range []struct {
		version string
		fenced  bool
		code    string
	}{
		{"1.20", true, ""},
		{"1.21", true, ""},
		{"1.23", true, ""},
		{"1.19", true, "unsupported_protocol_version"},
		{"2.0", true, "unsupported_protocol_version"},
		{"1.x", true, "unsupported_protocol_version"},
		{"", true, "unsupported_protocol_version"},
		{"1.20", false, "worker_deregistration_fencing_unavailable"},
	} {
		t.Run(tc.version+"/"+tc.code, func(t *testing.T) {
			var registrations atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/api/cluster/info" {
					serveProtocolDiscovery(w, tc.version, tc.fenced)
					return
				}
				registrations.Add(1)
				if r.URL.Path != "/api/worker/register" || r.Header.Get(protocolHeader) != "1.20" {
					t.Error("worker changed the requested protocol or register path")
				}
				w.WriteHeader(http.StatusCreated)
				_ = json.NewEncoder(w).Encode(workerReceipt())
			}))
			defer server.Close()
			got, err := Register(t.Context(), &Registry{}, Config{
				Endpoint: server.URL, WorkerID: "fixture-worker", TaskQueue: "queue",
			})
			if tc.code == "" {
				if err != nil || got.WorkerID() != "fixture-worker" || registrations.Load() != 1 {
					t.Fatalf("registration = %v, count %d", err, registrations.Load())
				}
				return
			}
			expectTransportCode(t, err, tc.code, 0)
			if got != nil || registrations.Load() != 0 {
				t.Fatal("an unsupported discovery response reached the registration route")
			}
		})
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
					serveProtocolDiscovery(w, "1.20", true)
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
					serveProtocolDiscovery(w, "1.20", true)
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

func TestQueryRegistrationRequiresTheAdvertisedCapability(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		if request.URL.Path != "/api/cluster/info" {
			t.Error("worker attempted registration without the query capability")
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		serveProtocolDiscovery(w, "1.20", true)
	}))
	defer server.Close()
	var registry Registry
	registerInvoiceWorkflow(t, &registry)
	_, err := Register(t.Context(), &registry, Config{Endpoint: server.URL, WorkerID: "owner", TaskQueue: "queue"})
	expectTransportCode(t, err, "query_tasks_unavailable", 0)
}

func TestRegisterPreservesTheServerRefusal(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/cluster/info" {
			serveProtocolDiscovery(w, "1.20", true)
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
