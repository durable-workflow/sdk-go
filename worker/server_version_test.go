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
	for _, version := range []string{minimumServerVersion, "3.77.1", "3.77.0-rc.1", "3.77.0+build.7", "3.80.0", "4.0.0", "0.0.0", "0.0.0-dev"} {
		if err := checkServerVersion(endpoint, version); err != nil {
			t.Errorf("%s: %v", version, err)
		}
	}
	for _, version := range []string{"3.76.0", "3.76.9", "3.9.0", "2.99.0"} {
		want := "this SDK needs Durable Workflow Server 3.77.0 or later, and the Server at http://localhost:8080 is " + version
		if err := checkServerVersion(endpoint, version); err == nil || err.Error() != want {
			t.Errorf("%s: %v", version, err)
		}
	}
	for _, version := range []string{"", "3.77", "v3.77.0", "latest", "3.77.x", "3.-77.0"} {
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
		_, _ = fmt.Fprint(w, `{"version":"3.76.0"}`)
	}))
	defer server.Close()
	var registry Registry
	offerActivity(t, &registry)
	registration, err := Register(t.Context(), &registry, Config{Endpoint: server.URL, WorkerID: "fixture-worker", TaskQueue: "queue"})
	if registration != nil || err == nil || !strings.Contains(err.Error(), "or later, and the Server at "+server.URL+" is 3.76.0") {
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
	always := []string{"cooperative_cancellation", "lease_registration_token"}
	activities := []string{activityDeliveryCapability, heartbeatResumeCapability}
	workflows := []string{
		failure.ReaderCapability, groupPoliciesCapability, memoUpsertsCapability, nexusCancellationCapability,
		timeoutCleanupCapability, typedAttributesCapability,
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
			manifest: append([]string{targetBuildCapability, groupPoliciesCapability, timeoutCleanupCapability}, turns...),
		},
		"both with a payload protector": {
			add:          []func(*testing.T, *Registry){offerActivity, offerWorkflow},
			config:       Config{PayloadCodec: payload.Codec{Protector: avroJSONProtector{}}},
			capabilities: [][]string{always, activities, workflows},
			manifest:     append([]string{targetBuildCapability, groupPoliciesCapability, timeoutCleanupCapability}, turns...),
		},
		"local activities, patches and the history cache": {
			add:    []func(*testing.T, *Registry){offerWorkflow},
			config: Config{LocalActivities: true, SupportedPatchIDs: []string{"new-tax"}, StickyExecution: true},
			capabilities: [][]string{always, workflows, {messageStreamsCapability, "local_activities", preparedLocalCapability,
				preparedLocalGroupsCapability, preparedLocalPoliciesCapability, stickyCapability, stickySuffixCapability}},
			manifest: append([]string{targetBuildCapability, groupPoliciesCapability, timeoutCleanupCapability, preparedLocalCapability,
				preparedLocalGroupsCapability, preparedLocalPoliciesCapability, stagedPatchesCapability, stickyCapability, stickySuffixCapability}, turns...),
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
				if declaration.Supported && capability != "local_activities" {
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
