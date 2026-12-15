package workflowtest

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/client"
	"go.durable-workflow.com/sdk/worker"
	"go.durable-workflow.com/sdk/workflow"
)

type offloadedState struct{ update int }

type offloadedStateKey struct{}

// With OffloadLargePayloads on a dev server that embeds Native 3.58.0 or
// later, the worker also stores a large update result and a large
// side-effect result by reference. The history replays offline with the
// stored objects (SDK v1.8.0, #343).
func TestPublishedDevServerOffloadsUpdateAndSideEffectResults(t *testing.T) {
	server, _, ctx := requireDevServer(t)
	// The worker stores these results by reference only on a Server that
	// reports Native 3.58.0 or later. The CLI 2.22.0 dev server reports
	// version 0.0.0 (durable-workflow/cli#202), so the results stay inline
	// there.
	if version := clusterVersion(ctx, t, server); !nativeAtLeast358(version) {
		t.Skipf("dev server reports Native version %q; update and side-effect results stay inline before 3.58.0 (durable-workflow/cli#202)", version)
	}
	enableLocalPayloadStorage(ctx, t, server, 4096)
	sdk, err := client.New(client.Config{Endpoint: server.Endpoint(), Token: server.Token(), OffloadLargePayloads: true})
	if err != nil {
		t.Fatal(err)
	}
	const queue = "fixture.dev-server-offload-results"
	flow := dw.Workflow[dw.Unit, string](queue)
	grow := dw.Update[item, item](queue + ".grow")
	finish := dw.Signal[dw.Unit](queue + ".finish")
	var registry worker.Registry
	if err := worker.RegisterWorkflow(&registry, flow, func(ctx workflow.Context, _ dw.Unit) (string, error) {
		state := &offloadedState{}
		ctx = workflow.WithValue(ctx, offloadedStateKey{}, state)
		effect, err := workflow.SideEffect(ctx, func() (item, error) {
			return item{Name: strings.Repeat("e", 6000)}, nil
		})
		if err != nil {
			return "", err
		}
		if _, err := workflow.AwaitSignal(ctx, finish); err != nil {
			return "", err
		}
		return strings.Repeat("x", len(effect.Name)/1000) + strings.Repeat("u", state.update/1000), nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := worker.RegisterUpdate(&registry, flow, grow, func(ctx workflow.Context, in item) (item, error) {
		ctx.Value(offloadedStateKey{}).(*offloadedState).update = len(in.Name)
		return item{Name: strings.Repeat("u", 12000)}, nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := worker.RegisterSignal(&registry, flow, finish, func(workflow.Context, dw.Unit) error { return nil }); err != nil {
		t.Fatal(err)
	}
	running := worker.New(&registry, worker.Config{
		Endpoint: server.Endpoint(), Token: server.Token(), TaskQueue: queue, WorkerID: queue, OffloadLargePayloads: true,
	})
	runCtx, cancel := context.WithCancel(context.Background())
	stopped := make(chan error, 1)
	go func() { stopped <- running.Run(runCtx) }()
	t.Cleanup(func() { cancel(); <-stopped })

	handle, err := client.Start(ctx, sdk, flow, client.StartOptions{WorkflowID: queue, TaskQueue: queue}, dw.Unit{})
	if err != nil {
		t.Fatal(err)
	}
	waitForStatus(ctx, t, handle, dw.RunStatusWaiting)
	update, err := client.StartUpdate(ctx, handle, grow, item{Name: "small"}, client.UpdateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if got, err := update.Result(ctx); err != nil || got.Name != strings.Repeat("u", 12000) {
		t.Fatalf("update = %d bytes, %v", len(got.Name), err)
	}
	if err := client.Signal(ctx, handle, finish, dw.Unit{}); err != nil {
		t.Fatal(err)
	}
	if got, err := handle.Result(ctx); err != nil || got != "xxxxxx" {
		t.Fatalf("result = %q, %v", got, err)
	}
	export, err := server.ExportHistory(ctx, handle.WorkflowID, handle.RunID)
	if err != nil {
		t.Fatal(err)
	}
	for _, kind := range []string{"SideEffectRecorded", "UpdateCompleted"} {
		events := historyEvents(t, export, kind)
		if len(events) == 0 {
			t.Fatalf("history holds no %s event", kind)
		}
		for _, event := range events {
			if !payloadReference.MatchString(event) {
				t.Fatalf("%s result is not stored by reference: %.300s", kind, event)
			}
		}
	}
	objects := map[string][]byte{}
	for _, match := range payloadReference.FindAllStringSubmatch(string(export), -1) {
		objects[match[1]] = fetchPayload(ctx, t, server, match[1:])
	}
	// The side-effect result and the update result. Every other payload is
	// below the threshold.
	if len(objects) != 2 {
		t.Fatalf("history holds %d references, want 2", len(objects))
	}
	if err := worker.ReplayExport(ctx, &registry, export); err == nil {
		t.Fatal("replay without the stored objects succeeded")
	}
	if err := worker.ReplayExportWithOptions(ctx, &registry, export, worker.ReplayOptions{ExternalPayloads: objects}); err != nil {
		t.Fatalf("replay: %v", err)
	}
}

// historyEvents returns each object in the export whose event type is kind,
// re-encoded as JSON.
func historyEvents(t *testing.T, export []byte, kind string) []string {
	t.Helper()
	var root any
	if err := json.Unmarshal(export, &root); err != nil {
		t.Fatal(err)
	}
	var found []string
	var walk func(any)
	walk = func(node any) {
		switch value := node.(type) {
		case map[string]any:
			if value["event_type"] == kind || value["type"] == kind {
				encoded, err := json.Marshal(value)
				if err != nil {
					t.Fatal(err)
				}
				found = append(found, string(encoded))
				return
			}
			for _, child := range value {
				walk(child)
			}
		case []any:
			for _, child := range value {
				walk(child)
			}
		}
	}
	walk(root)
	return found
}

func clusterVersion(ctx context.Context, t *testing.T, server *DevServer) string {
	t.Helper()
	response := controlRequest(ctx, t, server, http.MethodGet, "/api/cluster/info", nil)
	defer response.Body.Close()
	var info struct {
		Version string `json:"version"`
	}
	if response.StatusCode != http.StatusOK {
		t.Fatalf("cluster info: HTTP %d", response.StatusCode)
	}
	if err := json.NewDecoder(response.Body).Decode(&info); err != nil {
		t.Fatal(err)
	}
	return info.Version
}

// nativeAtLeast358 reports whether version is a final release 3.58.0 or
// later, as the worker decides.
func nativeAtLeast358(version string) bool {
	version, _, _ = strings.Cut(version, "+")
	var major, minor, patch int
	var rest string
	if n, _ := fmt.Sscanf(version, "%d.%d.%d%s", &major, &minor, &patch, &rest); n < 3 || rest != "" {
		return false
	}
	return major > 3 || major == 3 && minor >= 58
}
