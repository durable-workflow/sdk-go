package worker

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	durableworkflow "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/payload"
	"go.durable-workflow.com/sdk/worker/internal/failure"
	"go.durable-workflow.com/sdk/workflow"
)

// clusterInfo is the answer of a Server with its default settings.
const clusterInfo = `{"version":"` + minimumServerVersion + `"}`

func TestServerVersionCheck(t *testing.T) {
	const endpoint = "http://localhost:8080"
	for _, version := range []string{minimumServerVersion, "3.83.1", "3.83.0-rc.1", "3.83.0+build.7", "3.90.0", "4.0.0", "0.0.0", "0.0.0-dev"} {
		if err := checkServerVersion(endpoint, version); err != nil {
			t.Errorf("%s: %v", version, err)
		}
	}
	for _, version := range []string{"3.82.0", "3.82.9", "3.9.0", "2.99.0"} {
		want := "this SDK needs Durable Workflow Server 3.83.0 or later, and the Server at http://localhost:8080 is " + version
		if err := checkServerVersion(endpoint, version); err == nil || err.Error() != want {
			t.Errorf("%s: %v", version, err)
		}
	}
	for _, version := range []string{"", "3.83", "v3.83.0", "latest", "3.83.x", "3.-83.0"} {
		if err := checkServerVersion(endpoint, version); err == nil || !strings.HasSuffix(err.Error(), "didn't say which version it is") {
			t.Errorf("%q: %v", version, err)
		}
	}
}

func TestWorkerDoesNotRegisterWithAnOlderServer(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/cluster/info" {
			t.Errorf("unexpected request %s", r.URL.Path)
		}
		_, _ = fmt.Fprint(w, `{"version":"3.82.0"}`)
	}))
	defer server.Close()
	var registry Registry
	offerActivity(t, &registry)
	registration, err := Register(t.Context(), &registry, Config{Endpoint: server.URL, WorkerID: "fixture-worker", TaskQueue: "queue"})
	if registration != nil || err == nil || !strings.Contains(err.Error(), "or later, and the Server at "+server.URL+" is 3.82.0") {
		t.Fatalf("registration = %v, err = %v", registration, err)
	}
}

func offerActivity(t *testing.T, registry *Registry) {
	t.Helper()
	if err := RegisterActivity(registry, durableworkflow.Activity[input, string]("example.echo"),
		func(context.Context, input) (string, error) { return "", nil }); err != nil {
		t.Fatal(err)
	}
}

func offerWorkflow(t *testing.T, registry *Registry) {
	t.Helper()
	if err := RegisterWorkflow(registry, durableworkflow.Workflow[durableworkflow.Unit, durableworkflow.Unit]("fixture.workflow"),
		func(workflow.Context, durableworkflow.Unit) (durableworkflow.Unit, error) {
			return durableworkflow.Unit{}, nil
		}); err != nil {
		t.Fatal(err)
	}
}

// Only what the worker runs decides what it offers, apart from the parts that
// depend on the Server's settings.
func TestWorkerOffers(t *testing.T) {
	always := []string{"cooperative_cancellation", "lease_registration_token", workerSessionsCapability}
	activities := []string{activityDeliveryCapability, heartbeatResumeCapability}
	workflows := []string{
		failure.ReaderCapability, groupPoliciesCapability, memoUpsertsCapability, nexusCancellationCapability,
		timeoutCleanupCapability, typedAttributesCapability,
		"local_activities", preparedLocalCapability, preparedLocalGroupsCapability, preparedLocalPoliciesCapability,
	}
	workflowManifest := []string{
		targetBuildCapability, groupPoliciesCapability, timeoutCleanupCapability,
		"local_activities", preparedLocalCapability, preparedLocalGroupsCapability, preparedLocalPoliciesCapability,
	}
	turns := []string{workflowTurnsCapability, flagReaderCapability, childTurnInputCapability, outcomeInputCapability}
	for name, test := range map[string]struct {
		add          []func(*testing.T, *Registry)
		config       Config
		capabilities [][]string
		manifest     []string
	}{
		"activities": {
			add: []func(*testing.T, *Registry){offerActivity}, capabilities: [][]string{always, activities},
		},
		"workflows": {
			add: []func(*testing.T, *Registry){offerWorkflow}, capabilities: [][]string{always, workflows, {messageStreamsCapability}},
			manifest: slices.Concat(workflowManifest, turns),
		},
		"both with a payload protector": {
			add:          []func(*testing.T, *Registry){offerActivity, offerWorkflow},
			config:       Config{PayloadCodec: payload.Codec{Protector: avroJSONProtector{}}},
			capabilities: [][]string{always, activities, workflows},
			manifest:     slices.Concat(workflowManifest, turns),
		},
		"patches and the history cache": {
			add:          []func(*testing.T, *Registry){offerWorkflow},
			config:       Config{SupportedPatchIDs: []string{"new-tax"}, StickyExecution: true},
			capabilities: [][]string{always, workflows, {messageStreamsCapability, stickyCapability, stickySuffixCapability}},
			manifest:     slices.Concat(workflowManifest, turns, []string{stagedPatchesCapability, stickyCapability, stickySuffixCapability}),
		},
	} {
		t.Run(name, func(t *testing.T) {
			var offer struct {
				Capabilities []string                         `json:"capabilities"`
				Manifest     map[string]capabilityDeclaration `json:"capability_manifest"`
			}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/api/cluster/info" {
					_, _ = fmt.Fprint(w, clusterInfo)
					return
				}
				if err := json.NewDecoder(r.Body).Decode(&offer); err != nil {
					t.Error(err)
				}
				w.WriteHeader(http.StatusCreated)
				_ = json.NewEncoder(w).Encode(workerReceipt())
			}))
			defer server.Close()
			var registry Registry
			for _, add := range test.add {
				add(t, &registry)
			}
			config := test.config
			config.Endpoint, config.WorkerID, config.TaskQueue, config.Namespace = server.URL, "fixture-worker", "queue", "default"
			if _, err := Register(t.Context(), &registry, config); err != nil {
				t.Fatal(err)
			}
			want := slices.Sorted(slices.Values(slices.Concat(test.capabilities...)))
			if got := slices.Sorted(slices.Values(offer.Capabilities)); !slices.Equal(got, want) {
				t.Errorf("capabilities\n got %v\nwant %v", got, want)
			}
			var supported []string
			for capability, declaration := range offer.Manifest {
				if declaration.Supported && capability != workerSessionsCapability {
					supported = append(supported, capability)
				}
			}
			slices.Sort(supported)
			slices.Sort(test.manifest)
			if !slices.Equal(supported, test.manifest) {
				t.Errorf("manifest\n got %v\nwant %v", supported, test.manifest)
			}
		})
	}
}
