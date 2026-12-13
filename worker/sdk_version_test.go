package worker

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"runtime/debug"
	"strings"
	"testing"

	"go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/worker/internal/registrationtest/alpha"
)

func TestSDKRegistrationVersionReadsTheModuleVersion(t *testing.T) {
	sdk := func(version string, replace *debug.Module) *debug.BuildInfo {
		return &debug.BuildInfo{
			Main: debug.Module{Path: "example.com/app", Version: "(devel)"},
			Deps: []*debug.Module{
				{Path: "example.com/other", Version: "v9.9.9"},
				{Path: sdkModulePath, Version: version, Replace: replace},
			},
		}
	}
	for _, test := range []struct {
		name string
		info *debug.BuildInfo
		want string
	}{
		{name: "dependency", info: sdk("v1.1.0", nil), want: "durable-workflow-go/1.1.0"},
		{name: "pseudo-version", info: sdk("v1.1.1-0.20261213120000-abcdef123456", nil),
			want: "durable-workflow-go/1.1.1-0.20261213120000-abcdef123456"},
		{name: "versioned replacement", info: sdk("v1.0.0", &debug.Module{Path: "example.com/fork", Version: "v1.0.1"}),
			want: "durable-workflow-go/1.0.1"},
		{name: "directory replacement", info: sdk("v1.0.0", &debug.Module{Path: "../sdk"}),
			want: "durable-workflow-go/0.0.0+unknown"},
		{name: "main module", info: &debug.BuildInfo{Main: debug.Module{Path: sdkModulePath, Version: "v1.2.0"}},
			want: "durable-workflow-go/1.2.0"},
		{name: "development build", info: &debug.BuildInfo{Main: debug.Module{Path: sdkModulePath, Version: "(devel)"}},
			want: "durable-workflow-go/0.0.0+unknown"},
		{name: "no build information", want: "durable-workflow-go/0.0.0+unknown"},
		{name: "too long", info: sdk("v1.0.0-"+strings.Repeat("x", 64), nil), want: "durable-workflow-go/0.0.0+unknown"},
	} {
		t.Run(test.name, func(t *testing.T) {
			if got := sdkRegistrationVersion(test.info); got != test.want {
				t.Fatalf("SDK version = %q, want %q", got, test.want)
			}
		})
	}
	if got := sdkVersion(); !strings.HasPrefix(got, sdkRegistrationName) || len(got) > maxSDKVersionLength {
		t.Fatalf("test binary SDK version = %q", got)
	}
}

func TestRegistrationSendsSDKVersionAndBuildID(t *testing.T) {
	for _, test := range []struct {
		name, buildID, want string
		sent                bool
	}{
		{name: "unversioned"},
		{name: "build", buildID: " checkout-2026.12.13 ", want: "checkout-2026.12.13", sent: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/api/cluster/info":
					_ = json.NewEncoder(w).Encode(map[string]any{"worker_protocol": map[string]any{
						"version": "1.20", "server_capabilities": map[string]any{
							"worker_deregistration_fencing": map[string]bool{"supported": true},
						},
					}})
				case "/api/worker/register":
					body, _ := io.ReadAll(r.Body)
					var request map[string]any
					if err := json.Unmarshal(body, &request); err != nil {
						t.Error(err)
					}
					if request["sdk_version"] != sdkVersion() {
						t.Errorf("sdk_version = %v, want %q", request["sdk_version"], sdkVersion())
					}
					build, sent := request["build_id"]
					if sent != test.sent || (sent && build != test.want) {
						t.Errorf("build_id = %v (sent %t), want %q (sent %t)", build, sent, test.want, test.sent)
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
			if _, err := Register(t.Context(), &registry, Config{
				Endpoint: server.URL, WorkerID: "fixture-worker", TaskQueue: "queue", BuildID: test.buildID,
			}); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestRegistrationRefusesAnInvalidBuildID(t *testing.T) {
	var registry Registry
	if err := RegisterActivity(&registry, durableworkflow.Activity[input, string]("billing.charge"), alpha.Run); err != nil {
		t.Fatal(err)
	}
	for _, buildID := range []string{" \t ", strings.Repeat("b", 256), "\xff"} {
		_, err := Register(t.Context(), &registry, Config{
			Endpoint: "http://127.0.0.1:1", WorkerID: "fixture-worker", TaskQueue: "queue", BuildID: buildID,
		})
		if err == nil || !strings.Contains(err.Error(), "build ID") {
			t.Fatalf("build ID %q: error = %v", buildID, err)
		}
	}
}
