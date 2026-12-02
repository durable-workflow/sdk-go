package worker

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/durable-workflow/sdk-go"
	"github.com/durable-workflow/sdk-go/worker/internal/registrationtest/alpha"
)

func TestRegisterAndDeregisterTheSameIncarnation(t *testing.T) {
	t.Parallel()

	const fixtureFence = "00112233445566778899aabbccddeeff"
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
			_, _ = io.WriteString(w, `{"worker_protocol":{
				"version":"1.23",
				"negotiation":{"accepted_request_versions_by_default":["1.20","1.23"]},
				"server_capabilities":{"worker_deregistration_fencing":{"supported":true},"unrelated":{"version":1}}
			}}`)
		case r.Method == http.MethodPost && r.URL.Path == "/api/worker/register":
			var declaration struct {
				Runtime    string                           `json:"runtime"`
				Queue      string                           `json:"task_queue"`
				Names      []string                         `json:"supported_activity_types"`
				Affinities map[string]capabilityDeclaration `json:"capability_manifest"`
				Workflows  []string                         `json:"supported_workflow_types"`
				Commands   map[string]commandContract       `json:"workflow_command_contracts"`
			}
			if err := json.NewDecoder(r.Body).Decode(&declaration); err != nil {
				t.Error("worker sent an invalid registration body")
			}
			if declaration.Runtime != "go" || declaration.Queue != "billing-worker" || !slices.Equal(declaration.Names, []string{"billing.charge", "billing.legacy"}) {
				t.Errorf("worker declared unexpected activity settings: %+v", declaration)
			}
			if !slices.Equal(declaration.Workflows, []string{"billing.invoice", "billing.invoice.legacy"}) {
				t.Errorf("unexpected workflow types: %v", declaration.Workflows)
			}
			for _, name := range declaration.Workflows {
				commands := declaration.Commands[name]
				if !slices.Equal(commands.Signals, []string{"approve"}) ||
					!slices.Equal(commands.Queries, []string{"status"}) ||
					!slices.Equal(commands.Updates, []string{"address"}) {
					t.Errorf("unexpected %s commands: %+v", name, commands)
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
			_, _ = io.WriteString(w, `{"outcome":"deregistered","worker_id":"go-probe","registration_token":"`+fixtureFence+`"}`)
		default:
			t.Errorf("unexpected worker request %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()

	var registry Registry
	if err := RegisterActivity(&registry, durableworkflow.Activity[input, string]("billing.charge"), alpha.Run, "billing.legacy"); err != nil {
		t.Fatal(err)
	}
	registerInvoiceWorkflow(t, &registry)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	registration, err := Register(ctx, &registry, RegistrationConfig{
		Endpoint: server.URL, Namespace: "billing", WorkerID: "go-probe", TaskQueue: "billing-worker",
	})
	if err != nil || registration.WorkerID() != "go-probe" {
		t.Fatalf("register worker: %v", err)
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
	_, err := Register(context.Background(), &registry, RegistrationConfig{
		Endpoint: server.URL, WorkerID: "go-probe", TaskQueue: "billing-worker",
	})
	if !errors.Is(err, want) || requests.Load() != 0 {
		t.Fatalf("invalid worker registry made %d requests and returned %v", requests.Load(), err)
	}
}
