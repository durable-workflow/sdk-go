package client

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestClusterInfoReadsDiscoveryMetadata(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/api/cluster/info" ||
			r.Header.Get("X-Durable-Workflow-Control-Plane-Version") != "2" ||
			r.Header.Get("X-Namespace") != "ops" {
			t.Errorf("unexpected request %s %s namespace=%q", r.Method, r.URL.Path, r.Header.Get("X-Namespace"))
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{
			"version": "3.73.0",
			"implementation": "rust",
			"development": false,
			"server_id": "srv-1",
			"default_namespace": "default",
			"namespace": {"name": "ops", "exists": false, "status": null},
			"payload_codec": "avro",
			"capabilities": {
				"workflow_tasks": true,
				"targeted_workflow_retry_repair": true,
				"timeout_cleanup": {"supported": true, "version": 1},
				"payload_codecs": ["avro"],
				"unsupported_flag": false,
				"unsupported_object": {"supported": false}
			},
			"discovery": {
				"mode": "compatibility",
				"task_repair_path": "/api/system/repair",
				"nested": {"ignored": true}
			},
			"control_plane": {"version": "2"},
			"worker_protocol": {
				"version": "1.20",
				"server_capabilities": {
					"worker_sessions": {"supported": true},
					"sticky_history_suffix": {"supported": true, "version": 1}
				}
			}
		}`))
	}))
	defer server.Close()

	c, err := New(Config{Endpoint: server.URL, Namespace: "ops", Token: "secret"})
	if err != nil {
		t.Fatal(err)
	}
	info, err := c.ClusterInfo(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if info.Version != "3.73.0" || info.Implementation != "rust" || info.Development ||
		info.ServerID != "srv-1" || info.DefaultNamespace != "default" || info.PayloadCodec != "avro" ||
		info.ControlPlaneVersion != "2" || info.WorkerProtocolVersion != "1.20" {
		t.Fatalf("unexpected cluster info: %+v", info)
	}
	if !info.HasCapability("workflow_tasks") || !info.HasCapability("targeted_workflow_retry_repair") ||
		!info.HasCapability("timeout_cleanup") || info.HasCapability("unsupported_flag") ||
		info.HasCapability("unsupported_object") || info.HasCapability("payload_codecs") ||
		info.HasCapability("missing") {
		t.Fatalf("unexpected capabilities: %+v", info.Capabilities)
	}
	if info.Namespace != (ClusterNamespace{Name: "ops"}) {
		t.Fatalf("unexpected namespace: %+v", info.Namespace)
	}
	if len(info.Discovery) != 2 || info.Discovery["task_repair_path"] != "/api/system/repair" {
		t.Fatalf("unexpected discovery map: %+v", info.Discovery)
	}
	if len(info.WorkerCapabilities["worker_sessions"]) == 0 || len(info.Raw) == 0 {
		t.Fatalf("expected worker capabilities and raw body, got %+v", info)
	}
}

func TestClusterInfoRefusesMalformedResponsesAndUnconfiguredClients(t *testing.T) {
	if _, err := (*Client)(nil).ClusterInfo(t.Context()); err == nil {
		t.Fatal("expected error for nil client")
	}

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"implementation":"rust"}`))
	}))
	defer server.Close()

	c, err := New(Config{Endpoint: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	_, err = c.ClusterInfo(t.Context())
	var failure *Error
	if !errors.As(err, &failure) || failure.Code != "invalid_cluster_info" {
		t.Fatalf("expected invalid_cluster_info, got %v", err)
	}

	unauthorized := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte(`{"reason":"unauthorized","message":"bad token"}`))
	}))
	defer unauthorized.Close()
	c2, err := New(Config{Endpoint: unauthorized.URL})
	if err != nil {
		t.Fatal(err)
	}
	_, err = c2.ClusterInfo(t.Context())
	if !errors.As(err, &failure) || failure.StatusCode != http.StatusUnauthorized || failure.Code != "unauthorized" {
		t.Fatalf("expected 401 unauthorized, got %v", err)
	}
}
