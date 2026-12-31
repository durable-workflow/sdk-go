package transport

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"
)

// The worker asks with the digest of the last answer, also after it changes,
// and a registration always asks for the capabilities in full, also when the
// Server is behind a path of its own.
func TestWorkerRequestsNameTheServersLastDigest(t *testing.T) {
	const control = "X-Durable-Workflow-Control-Plane-Version"
	current := "sha256:one"
	var asked []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		held := r.Header.Get(CapabilitiesDigestHeader)
		asked = append(asked, held)
		var capabilities any = map[string]any{"digest": current, "poll": true}
		if held == current {
			capabilities = current
		}
		if held != "" {
			w.Header().Set(CapabilitiesDigestHeader, current)
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"recorded": true, "server_capabilities": capabilities,
			"workflow_poll": map[string]any{"answer": map[string]any{"server_capabilities": capabilities}},
		})
	}))
	defer server.Close()
	sdk, err := New(Config{Endpoint: server.URL + "/workflows", Plane: "worker"})
	if err != nil {
		t.Fatal(err)
	}
	for _, step := range []struct{ path, header, changesTo string }{
		{path: "/api/workflows", header: control},
		{path: registerPath, header: workerProtocolHeader},
		{path: "/api/worker/workflow-tasks/poll", header: workerProtocolHeader, changesTo: "sha256:two"},
		{path: "/api/worker/workflow-tasks/poll", header: workerProtocolHeader},
		{path: "/api/worker/workflow-tasks/poll", header: workerProtocolHeader},
		{path: registerPath, header: workerProtocolHeader},
	} {
		var answer struct {
			Recorded bool `json:"recorded"`
		}
		if err := sdk.Request(t.Context(), "fixture", http.MethodPost, step.path, step.header, "1", map[string]any{}, &answer); err != nil || !answer.Recorded {
			t.Fatalf("%s: %+v, %v", step.path, answer, err)
		}
		if step.changesTo != "" {
			current = step.changesTo
		}
	}
	if want := []string{"", "none", "sha256:one", "sha256:one", "sha256:two", "none"}; !slices.Equal(asked, want) {
		t.Fatalf("asked with %q, want %q", asked, want)
	}
}
