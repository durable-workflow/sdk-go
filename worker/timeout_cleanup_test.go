package worker

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/workflow"
)

type timeoutFixtureMode struct {
	Text string `json:"text"`
}

// timeoutCleanupRegistry registers the workflow that recorded the Native
// timeout exports (workflowtest's timeout cleanup test). cleanupFails
// replaces its cleanup outcome: true fails every cleanup, false completes
// every one, and nil keeps the recorded code.
func timeoutCleanupRegistry(t *testing.T, cleanupFails *bool) *Registry {
	t.Helper()
	const queue = "fixture.dev-server-timeout"
	cleanup := durableworkflow.Activity[timeoutFixtureMode, string](queue + ".cleanup")
	var registry Registry
	if err := RegisterWorkflow(&registry, durableworkflow.Workflow[timeoutFixtureMode, string](queue), func(ctx workflow.Context, mode timeoutFixtureMode) (string, error) {
		err := workflow.Sleep(ctx, time.Hour)
		var cancelled *workflow.CancellationError
		if !errors.As(err, &cancelled) || cancelled.Cause != workflow.CancellationTimeout {
			return "", errors.New("the wait did not return timeout cleanup")
		}
		if mode.Text == "expire" {
			return "", workflow.Sleep(ctx, time.Hour)
		}
		released, cleanupErr := workflow.CallActivity(ctx, cleanup, mode)
		if cleanupErr != nil {
			return "", cleanupErr
		}
		if (cleanupFails == nil && mode.Text == "fail") || (cleanupFails != nil && *cleanupFails) {
			return "", errors.New("cleanup " + released)
		}
		return "", err
	}); err != nil {
		t.Fatal(err)
	}
	return &registry
}

// Native 3.71.0 exports of runs that timed out replay: cleanup that the
// workflow completed or failed, cleanup that the hard deadline cut short,
// and a hard timeout without cleanup. v1.19.0 refused every timed-out
// export as an unsupported run outcome (sdk-go#449).
func TestReplayPublishedNativeTimeoutCleanup(t *testing.T) {
	completes, fails := false, true
	for _, name := range []string{"timeout-cleanup-complete", "timeout-cleanup-fail", "timeout-expire", "timeout-hard"} {
		for _, suffix := range []string{"", "-turns"} {
			t.Run(name+suffix, func(t *testing.T) {
				export, err := os.ReadFile("testdata/native-3.71.0-" + name + suffix + "-export.json")
				if err != nil {
					t.Fatal(err)
				}
				if err := ReplayExport(t.Context(), timeoutCleanupRegistry(t, nil), export); err != nil {
					t.Fatalf("replay: %v", err)
				}
				// A changed cleanup outcome fails replay of a worker's outcome.
				changed := map[string]*bool{"timeout-cleanup-complete": &fails, "timeout-cleanup-fail": &completes}[name]
				if changed == nil {
					return
				}
				var mismatch *ShapeMismatch
				err = ReplayExport(t.Context(), timeoutCleanupRegistry(t, changed), export)
				if !errors.As(err, &mismatch) || mismatch.Reason != "recorded_command_mismatch" {
					t.Fatalf("replay with a changed cleanup outcome = %v, want recorded_command_mismatch", err)
				}
			})
		}
	}
}

// The delivered cancellation carries the recorded cause, and a timeout
// cleanup request must follow its WorkflowTimeoutCleanupStarted event.
func TestTimeoutCleanupCauseIsRead(t *testing.T) {
	export, err := os.ReadFile("testdata/native-3.71.0-timeout-cleanup-complete-export.json")
	if err != nil {
		t.Fatal(err)
	}
	edit := func(t *testing.T, change func(events []map[string]any)) []byte {
		t.Helper()
		var bundle map[string]any
		if err := json.Unmarshal(export, &bundle); err != nil {
			t.Fatal(err)
		}
		raw := bundle["history_events"].([]any)
		events := make([]map[string]any, len(raw))
		for i, event := range raw {
			events[i] = event.(map[string]any)
		}
		change(events)
		edited, err := json.Marshal(bundle)
		if err != nil {
			t.Fatal(err)
		}
		return edited
	}
	// setCause changes the cause in the request's context and in the
	// delivery's copy of it.
	setCause := func(cause string) func(events []map[string]any) {
		return func(events []map[string]any) {
			for _, event := range events {
				if context, ok := event["payload"].(map[string]any)["cancellation"].(map[string]any); ok {
					context["cause"] = cause
				}
			}
		}
	}
	for name, test := range map[string]struct {
		change func(events []map[string]any)
		want   string
	}{
		"unknown cause": {setCause("deadline"), "unsupported recorded cause"},
		// An ordinary cause reaches workflow code as CancellationRequested,
		// and its timeout start no longer matches.
		"ordinary cause": {setCause("cancellation"), "timeout cleanup does not match"},
		"no cleanup start": {func(events []map[string]any) {
			for _, event := range events {
				if event["type"] == timeoutCleanupStartedEvent {
					event["workflow_command_id"] = "01MAAE0XAPKAJY604J4FQHS8AX"
				}
			}
		}, "timeout cleanup does not match"},
	} {
		t.Run(name, func(t *testing.T) {
			err := ReplayExport(t.Context(), timeoutCleanupRegistry(t, nil), edit(t, test.change))
			if err == nil || !strings.Contains(err.Error(), test.want) {
				t.Fatalf("replay = %v, want %q", err, test.want)
			}
		})
	}
}

// A cooperative workflow worker declares timeout_cleanup version 1 when the
// Server advertises it, as the PHP, Python and Rust SDKs do.
func TestWorkerDeclaresTimeoutCleanup(t *testing.T) {
	for name, test := range map[string]struct {
		advertised  any
		cooperative bool
		want        bool
	}{
		"advertised":      {map[string]any{"supported": true, "version": 1}, true, true},
		"another version": {map[string]any{"supported": true, "version": 2}, true, false},
		"not advertised":  {nil, true, false},
		"not cooperative": {map[string]any{"supported": true, "version": 1}, false, false},
	} {
		t.Run(name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/api/cluster/info":
					capabilities := map[string]any{"worker_deregistration_fencing": map[string]bool{"supported": true},
						"cooperative_cancellation": test.cooperative, "workflow_cancellation_turn_release": test.cooperative}
					if test.advertised != nil {
						capabilities[timeoutCleanupCapability] = test.advertised
					}
					_ = json.NewEncoder(w).Encode(map[string]any{"worker_protocol": map[string]any{
						"version": protocolVersion, "server_capabilities": capabilities,
					}})
				case "/api/worker/register":
					var request struct {
						Capabilities []string                         `json:"capabilities"`
						Manifest     map[string]capabilityDeclaration `json:"capability_manifest"`
					}
					if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
						t.Error(err)
					}
					entry, declared := request.Manifest[timeoutCleanupCapability]
					if slices.Contains(request.Capabilities, timeoutCleanupCapability) != test.want || declared != test.want ||
						(declared && entry != (capabilityDeclaration{Supported: true, MinimumProtocolVersion: "1.20", Version: 1})) {
						t.Errorf("registration offered %v with manifest entry %+v", request.Capabilities, entry)
					}
					receipt := workerReceipt()
					receipt["protocol_version"] = protocolVersion
					receipt["capabilities"] = request.Capabilities
					receipt["server_capabilities"] = map[string]bool{"cooperative_cancellation": test.cooperative,
						"workflow_cancellation_turn_release": test.cooperative}
					w.WriteHeader(http.StatusCreated)
					_ = json.NewEncoder(w).Encode(receipt)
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
			if _, err := Register(context.Background(), &registry, Config{Endpoint: server.URL, WorkerID: "fixture-worker", TaskQueue: "queue"}); err != nil {
				t.Fatal(err)
			}
		})
	}
}
