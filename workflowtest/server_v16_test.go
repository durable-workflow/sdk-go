package workflowtest

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/client"
	"go.durable-workflow.com/sdk/worker"
	"go.durable-workflow.com/sdk/workflow"
)

type noteKey struct{}

// The pinned dev server delivers an update while a Parallel group of timers
// waits. The handler runs at the group, the group then finishes, and the
// history replays (SDK v1.6.0).
func TestPublishedDevServerUpdatesAParallelGroup(t *testing.T) {
	server, sdk, ctx := requireDevServer(t)
	const queue = "fixture.dev-server-group-update"
	flow := dw.Workflow[dw.Unit, string](queue)
	note := dw.Update[item, string](queue + ".note")
	var registry worker.Registry
	if err := worker.RegisterWorkflow(&registry, flow, func(ctx workflow.Context, _ dw.Unit) (string, error) {
		var text string
		ctx = workflow.WithValue(ctx, noteKey{}, &text)
		sleep := func(d time.Duration) func(workflow.Context) (dw.Unit, error) {
			return func(ctx workflow.Context) (dw.Unit, error) { return dw.Unit{}, workflow.Sleep(ctx, d) }
		}
		if _, err := workflow.Parallel(ctx, sleep(3*time.Second), sleep(4*time.Second)); err != nil {
			return "", err
		}
		return "note: " + text, nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := worker.RegisterUpdate(&registry, flow, note, func(ctx workflow.Context, in item) (string, error) {
		*ctx.Value(noteKey{}).(*string) = in.Name
		return "saved " + in.Name, nil
	}); err != nil {
		t.Fatal(err)
	}
	runWorker(t, server, &registry, queue)
	handle, err := client.Start(ctx, sdk, flow, client.StartOptions{WorkflowID: queue, TaskQueue: queue}, dw.Unit{})
	if err != nil {
		t.Fatal(err)
	}
	waitForStatus(ctx, t, handle, dw.RunStatusWaiting)
	update, err := client.StartUpdate(ctx, handle, note, item{Name: "gift wrap"}, client.UpdateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if got, err := update.Result(ctx); err != nil || got != "saved gift wrap" {
		t.Fatalf("update = %q, %v", got, err)
	}
	if got, err := handle.Result(ctx); err != nil || got != "note: gift wrap" {
		t.Fatalf("result = %q, %v", got, err)
	}
	export, err := server.ExportHistory(ctx, handle.WorkflowID, handle.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if err := worker.ReplayExport(ctx, &registry, export); err != nil {
		t.Fatalf("replay: %v", err)
	}
}

var payloadReference = regexp.MustCompile(`"reference_id":"(ep_[0-9A-Z]{26})","codec":"(\w+)","size_bytes":(\d+),"sha256":"([0-9a-f]{64})"`)

// With OffloadLargePayloads, the client stores a large start input and the
// worker stores a large activity result and workflow result in the dev
// server's local external payload storage. The history replays offline with
// the stored objects (SDK v1.6.0).
func TestPublishedDevServerOffloadsLargePayloads(t *testing.T) {
	server, _, ctx := requireDevServer(t)
	enableLocalPayloadStorage(ctx, t, server, 4096)
	sdk, err := client.New(client.Config{Endpoint: server.Endpoint(), Token: server.Token(), OffloadLargePayloads: true})
	if err != nil {
		t.Fatal(err)
	}
	const queue = "fixture.dev-server-offload"
	flow := dw.Workflow[item, string](queue)
	echo := dw.Activity[item, item](queue + ".echo")
	var registry worker.Registry
	if err := worker.RegisterActivity(&registry, echo, func(_ context.Context, in item) (item, error) {
		return item{Name: in.Name + strings.Repeat("a", 6000)}, nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := worker.RegisterWorkflow(&registry, flow, func(ctx workflow.Context, in item) (string, error) {
		out, err := workflow.CallActivity(ctx, echo, item{Name: in.Name[:100]})
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("%d:%d:", len(in.Name), len(out.Name)) + strings.Repeat("r", 8000), nil
	}); err != nil {
		t.Fatal(err)
	}
	running := worker.New(&registry, worker.Config{
		Endpoint: server.Endpoint(), Token: server.Token(), TaskQueue: queue, WorkerID: queue, OffloadLargePayloads: true,
	})
	runCtx, cancel := context.WithCancel(context.Background())
	stopped := make(chan error, 1)
	go func() { stopped <- running.Run(runCtx) }()
	t.Cleanup(func() { cancel(); <-stopped })

	handle, err := client.Start(ctx, sdk, flow, client.StartOptions{WorkflowID: queue, TaskQueue: queue}, item{Name: strings.Repeat("i", 20000)})
	if err != nil {
		t.Fatal(err)
	}
	want := "20000:6100:" + strings.Repeat("r", 8000)
	if got, err := handle.Result(ctx); err != nil || got != want {
		t.Fatalf("result = %.20q (%d bytes), %v", got, len(got), err)
	}
	export, err := server.ExportHistory(ctx, handle.WorkflowID, handle.RunID)
	if err != nil {
		t.Fatal(err)
	}
	objects := map[string][]byte{}
	for _, match := range payloadReference.FindAllStringSubmatch(string(export), -1) {
		objects[match[1]] = fetchPayload(ctx, t, server, match[1:])
	}
	// The start input, the activity result and the workflow result.
	if len(objects) != 3 {
		t.Fatalf("history holds %d references, want 3", len(objects))
	}
	if err := worker.ReplayExport(ctx, &registry, export); err == nil {
		t.Fatal("replay without the stored objects succeeded")
	}
	if err := worker.ReplayExportWithOptions(ctx, &registry, export, worker.ReplayOptions{ExternalPayloads: objects}); err != nil {
		t.Fatalf("replay: %v", err)
	}
}

func controlRequest(ctx context.Context, t *testing.T, server *DevServer, method, path string, body any, headers ...string) *http.Response {
	t.Helper()
	var reader *bytes.Reader
	if body != nil {
		encoded, err := json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
		reader = bytes.NewReader(encoded)
	} else {
		reader = bytes.NewReader(nil)
	}
	request, err := http.NewRequestWithContext(ctx, method, server.Endpoint()+path, reader)
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Authorization", "Bearer "+server.Token())
	request.Header.Set("X-Namespace", "default")
	request.Header.Set("X-Durable-Workflow-Control-Plane-Version", "2")
	request.Header.Set("Content-Type", "application/json")
	for i := 0; i+1 < len(headers); i += 2 {
		request.Header.Set(headers[i], headers[i+1])
	}
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	return response
}

func enableLocalPayloadStorage(ctx context.Context, t *testing.T, server *DevServer, threshold int) {
	t.Helper()
	response := controlRequest(ctx, t, server, http.MethodPut, "/api/namespaces/default/external-storage", map[string]any{
		"driver": "local", "enabled": true, "threshold_bytes": threshold,
		"config": map[string]string{"uri": "file://" + filepath.ToSlash(t.TempDir())},
	})
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		t.Fatalf("enable external payload storage: HTTP %d", response.StatusCode)
	}
}

// fetchPayload reads a stored object. Native requires the reference's codec,
// size and digest on the fetch.
func fetchPayload(ctx context.Context, t *testing.T, server *DevServer, reference []string) []byte {
	t.Helper()
	id := reference[0]
	response := controlRequest(ctx, t, server, http.MethodGet, "/api/external-payloads/v1/"+id, nil,
		"X-Durable-Workflow-Payload-Codec", reference[1],
		"X-Durable-Workflow-Payload-Size", reference[2],
		"X-Durable-Workflow-Payload-SHA256", reference[3])
	defer response.Body.Close()
	var blob bytes.Buffer
	if _, err := blob.ReadFrom(response.Body); err != nil || response.StatusCode != http.StatusOK {
		t.Fatalf("fetch %s: HTTP %d, %v", id, response.StatusCode, err)
	}
	return blob.Bytes()
}
