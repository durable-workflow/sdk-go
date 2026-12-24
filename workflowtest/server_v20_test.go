package workflowtest

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/client"
	"go.durable-workflow.com/sdk/worker"
	"go.durable-workflow.com/sdk/workflow"
)

// startStoppableWorker runs a worker for queue until the returned stop is
// called or the test ends.
func startStoppableWorker(t *testing.T, server *DevServer, registry *worker.Registry, queue, id string) (stop func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	running := worker.New(registry, worker.Config{
		Endpoint: server.Endpoint(), Token: server.Token(), TaskQueue: queue, WorkerID: id,
	})
	stopped := make(chan error, 1)
	go func() { stopped <- running.Run(ctx) }()
	done := false
	stop = func() {
		if done {
			return
		}
		done = true
		cancel()
		if err := <-stopped; err != nil && !errors.Is(err, context.Canceled) {
			t.Errorf("worker %s: %v", id, err)
		}
	}
	t.Cleanup(stop)
	waitForWorker(t, server, queue, id)
	return stop
}

// runRegisteredWorker runs a worker for queue and waits until the Server
// lists it, so a run started next joins the queue's workflow turn cohort
// when the Server enrolls runs in workflow turns.
func runRegisteredWorker(t *testing.T, server *DevServer, registry *worker.Registry, queue string) {
	t.Helper()
	runWorker(t, server, registry, queue)
	waitForWorker(t, server, queue, queue)
}

func waitForWorker(t *testing.T, server *DevServer, queue, id string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	for {
		var listed struct {
			Workers []struct {
				WorkerID  string `json:"worker_id"`
				TaskQueue string `json:"task_queue"`
			} `json:"workers"`
		}
		decodeJSON(t, controlRequest(ctx, t, server, http.MethodGet, "/api/workers", nil), &listed)
		for _, registered := range listed.Workers {
			if registered.WorkerID == id && registered.TaskQueue == queue {
				return
			}
		}
		select {
		case <-ctx.Done():
			t.Fatalf("worker %s did not register on %s", id, queue)
		case <-time.After(25 * time.Millisecond):
		}
	}
}

type note struct {
	Text string `json:"text"`
}

// ignoreNote declares a signal that workflow code takes with AwaitSignal.
func ignoreNote(workflow.Context, note) error { return nil }

// Repair on the pinned dev server returns a replay-blocked workflow task to
// ready, reports a run that needs nothing, and keeps the selected-run and
// closed-run refusals (SDK v1.20.0, sdk-go#453).
func TestPublishedDevServerRepairsARun(t *testing.T) {
	server, sdk, ctx := requireDevServer(t)
	const queue = "fixture.dev-server-repair"
	flow := dw.Workflow[dw.Unit, string](queue)
	release := dw.Signal[note](queue + ".release")
	registration := func(changed bool) *worker.Registry {
		var registry worker.Registry
		if err := worker.RegisterWorkflow(&registry, flow, func(ctx workflow.Context, _ dw.Unit) (string, error) {
			if changed {
				// A deploy that adds a timer before the recorded signal wait
				// no longer matches the run's history.
				if err := workflow.Sleep(ctx, time.Second); err != nil {
					return "", err
				}
			}
			released, err := workflow.AwaitSignal(ctx, release)
			return released.Text, err
		}); err != nil {
			t.Fatal(err)
		}
		if err := worker.RegisterSignal(&registry, flow, release, ignoreNote); err != nil {
			t.Fatal(err)
		}
		return &registry
	}
	stop := startStoppableWorker(t, server, registration(false), queue, queue+".original")
	handle, err := client.Start(ctx, sdk, flow, client.StartOptions{WorkflowID: "repair-1", TaskQueue: queue}, dw.Unit{})
	if err != nil {
		t.Fatal(err)
	}
	waitForStatus(ctx, t, handle, dw.RunStatusWaiting)

	receipt, err := handle.Repair(ctx)
	if err != nil || receipt.Outcome != client.RepairNotNeeded || receipt.CommandID == "" {
		t.Fatalf("repair of a waiting run = %+v, %v", receipt, err)
	}

	// The changed deploy fails the signal's workflow task on the recorded
	// signal wait, and the Server holds the task for repair.
	stop()
	stopChanged := startStoppableWorker(t, server, registration(true), queue, queue+".changed")
	if err := client.Signal(ctx, handle, release, note{Text: "released"}); err != nil {
		t.Fatal(err)
	}
	for {
		diagnostics := controlRequest(ctx, t, server, http.MethodGet, "/api/workflows/repair-1/debug", nil)
		var report struct {
			Failure struct {
				Reason        string `json:"reason"`
				ReplayBlocked bool   `json:"replay_blocked"`
			} `json:"latest_workflow_task_failure"`
		}
		decodeJSON(t, diagnostics, &report)
		if report.Failure.ReplayBlocked && report.Failure.Reason == "recorded_command_mismatch" {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatalf("the changed worker did not block replay: %+v", report.Failure)
		case <-time.After(100 * time.Millisecond):
		}
	}
	stopChanged()

	// The fixed deploy takes the repaired task and finishes the run.
	startStoppableWorker(t, server, registration(false), queue, queue+".fixed")
	receipt, err = handle.Repair(ctx)
	if err != nil || receipt.Outcome != client.RepairDispatched {
		t.Fatalf("repair of a replay-blocked run = %+v, %v", receipt, err)
	}
	if result, err := handle.Result(ctx); err != nil || result != "released" {
		t.Fatalf("result after repair = %q, %v", result, err)
	}
	export := exportRun(ctx, t, server, handle.WorkflowID, handle.RunID)
	if got := len(historyEvents(t, export, "RepairRequested")); got != 2 {
		t.Fatalf("history has %d RepairRequested events, want 2", got)
	}
	if err := worker.ReplayExport(ctx, registration(false), export); err != nil {
		t.Fatalf("replay the repaired run: %v", err)
	}
	_, err = handle.Repair(ctx)
	requireRefusal(t, err, http.StatusConflict, "run_not_active")

	// A run that continued as new is no longer current.
	hop := dw.Workflow[identityInput, string](queue + ".hop")
	var hops worker.Registry
	if err := worker.RegisterWorkflow(&hops, hop, func(ctx workflow.Context, in identityInput) (string, error) {
		if in.Hop == 0 {
			return "", workflow.ContinueAsNew(ctx, identityInput{Hop: 1})
		}
		released, err := workflow.AwaitSignal(ctx, release)
		return released.Text, err
	}); err != nil {
		t.Fatal(err)
	}
	if err := worker.RegisterSignal(&hops, hop, release, ignoreNote); err != nil {
		t.Fatal(err)
	}
	runRegisteredWorker(t, server, &hops, queue+".hop")
	first, err := client.Start(ctx, sdk, hop, client.StartOptions{WorkflowID: "repair-2", TaskQueue: queue + ".hop"}, identityInput{})
	if err != nil {
		t.Fatal(err)
	}
	for {
		current, err := client.SelectWorkflow[string](ctx, sdk, first.WorkflowID)
		if err == nil && current.RunID != first.RunID {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("the run did not continue as new")
		case <-time.After(50 * time.Millisecond):
		}
	}
	_, err = first.Repair(ctx)
	requireRefusal(t, err, http.StatusConflict, "historical_run_command_rejected")
}

func decodeJSON(t *testing.T, response *http.Response, into any) {
	t.Helper()
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		t.Fatalf("%s: HTTP %d", response.Request.URL.Path, response.StatusCode)
	}
	if err := json.NewDecoder(response.Body).Decode(into); err != nil {
		t.Fatal(err)
	}
}

type metadataReport struct {
	Stage string `json:"stage"`
}

// Workflow code upserts the memo and typed search attributes on the pinned
// dev server, the client's description returns both, and the run's export
// replays offline. Changed upserts fail replay with the Server's reasons
// (SDK v1.20.0, sdk-go#450).
func TestPublishedDevServerUpsertsTheMemoAndSearchAttributes(t *testing.T) {
	server, sdk, ctx := requireDevServer(t)
	const queue = "fixture.dev-server-metadata"
	flow := dw.Workflow[dw.Unit, metadataReport](queue)
	advance := dw.Signal[note](queue + ".advance")
	opened := time.Date(2026, 12, 20, 9, 30, 0, 123456000, time.UTC)
	register := func(stageAfterSignal string) *worker.Registry {
		var registry worker.Registry
		if err := worker.RegisterWorkflow(&registry, flow, func(ctx workflow.Context, _ dw.Unit) (metadataReport, error) {
			if err := workflow.UpsertMemo(ctx, map[string]any{"stage": "opened", "owner": "ops", "lines": []string{"a", "b"}}); err != nil {
				return metadataReport{}, err
			}
			if err := workflow.UpsertSearchAttributes(ctx,
				workflow.SearchAttributeKeyword("Stage", "opened"),
				workflow.SearchAttributeString("Note", "  first pass  "),
				workflow.SearchAttributeKeywordList("Tags", "red", "blue"),
				workflow.SearchAttributeInt("Attempts", 1),
				workflow.SearchAttributeFloat("Score", 2.5),
				workflow.SearchAttributeBool("Urgent", true),
				workflow.SearchAttributeDatetime("OpenedAt", opened),
			); err != nil {
				return metadataReport{}, err
			}
			signal, err := workflow.AwaitSignal(ctx, advance)
			if err != nil {
				return metadataReport{}, err
			}
			if err := workflow.UpsertMemo(ctx, map[string]any{"stage": stageAfterSignal, "owner": nil}); err != nil {
				return metadataReport{}, err
			}
			if err := workflow.UpsertSearchAttributes(ctx,
				workflow.SearchAttributeKeyword("Stage", stageAfterSignal),
				workflow.RemoveSearchAttribute("Attempts"),
			); err != nil {
				return metadataReport{}, err
			}
			if _, err := workflow.AwaitSignal(ctx, advance); err != nil {
				return metadataReport{}, err
			}
			return metadataReport{Stage: signal.Text}, nil
		}); err != nil {
			t.Fatal(err)
		}
		if err := worker.RegisterSignal(&registry, flow, advance, ignoreNote); err != nil {
			t.Fatal(err)
		}
		return &registry
	}
	registry := register("closed")
	runRegisteredWorker(t, server, registry, queue)
	handle, err := client.Start(ctx, sdk, flow, client.StartOptions{
		WorkflowID: "metadata-1", TaskQueue: queue, Memo: map[string]any{"origin": "start"},
	}, dw.Unit{})
	if err != nil {
		t.Fatal(err)
	}
	describe := func(want string) client.Description {
		t.Helper()
		for {
			description, err := handle.Describe(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if description.Status == dw.RunStatusWaiting && description.Memo()["stage"] == want {
				return description
			}
			select {
			case <-ctx.Done():
				t.Fatalf("the run did not reach stage %q: %+v", want, description.Memo())
			case <-time.After(50 * time.Millisecond):
			}
		}
	}
	first := describe("opened")
	if memo := first.Memo(); !jsonEqual(memo, map[string]any{"origin": "start", "stage": "opened", "owner": "ops", "lines": []any{"a", "b"}}) {
		t.Fatalf("memo after the first upsert = %#v", memo)
	}
	if attributes := first.SearchAttributes(); !jsonEqual(attributes, map[string]any{
		"Stage": "opened", "Note": "  first pass  ", "Tags": []any{"red", "blue"}, "Attempts": 1, "Score": 2.5,
		"Urgent": true, "OpenedAt": "2026-12-20T09:30:00.123456Z",
	}) {
		t.Fatalf("search attributes after the first upsert = %#v", attributes)
	}
	if err := client.Signal(ctx, handle, advance, note{Text: "advanced"}); err != nil {
		t.Fatal(err)
	}
	second := describe("closed")
	if memo := second.Memo(); !jsonEqual(memo, map[string]any{"origin": "start", "stage": "closed", "lines": []any{"a", "b"}}) {
		t.Fatalf("memo after the second upsert = %#v", memo)
	}
	if attributes := second.SearchAttributes(); attributes["Stage"] != "closed" || attributes["Attempts"] != nil {
		t.Fatalf("search attributes after the second upsert = %#v", attributes)
	}
	if err := client.Signal(ctx, handle, advance, note{Text: "finished"}); err != nil {
		t.Fatal(err)
	}
	if result, err := handle.Result(ctx); err != nil || result.Stage != "advanced" {
		t.Fatalf("result = %+v, %v", result, err)
	}
	export := exportRun(ctx, t, server, handle.WorkflowID, handle.RunID)
	if memos, attributes := historyEvents(t, export, "MemoUpserted"), historyEvents(t, export, "SearchAttributesUpserted"); len(memos) != 2 || len(attributes) != 2 {
		t.Fatalf("history has %d MemoUpserted and %d SearchAttributesUpserted events, want 2 of each", len(memos), len(attributes))
	}
	keepExport(t, "metadata-upserts", export)
	if err := worker.ReplayExport(ctx, registry, export); err != nil {
		t.Fatalf("replay the export: %v", err)
	}
	var mismatch *worker.ShapeMismatch
	if err := worker.ReplayExport(ctx, register("archived"), export); !errors.As(err, &mismatch) || mismatch.Reason != "memo_update_mismatch" {
		t.Fatalf("replay with a changed memo = %v, want memo_update_mismatch", err)
	}
}

// exportRun exports a run's history: schema 2, or schema 3 with the turn
// projection for a run that Native tracks in workflow turns.
func exportRun(ctx context.Context, t *testing.T, server *DevServer, workflowID, runID string) []byte {
	t.Helper()
	export, err := server.ExportHistory(ctx, workflowID, runID)
	if err == nil {
		return export
	}
	response := controlRequest(ctx, t, server, http.MethodGet,
		"/api/workflows/"+workflowID+"/runs/"+runID+"/history/export?schema_version=3", nil)
	defer response.Body.Close()
	export, readErr := io.ReadAll(response.Body)
	if readErr != nil || response.StatusCode != http.StatusOK {
		t.Fatalf("export %s: %v; schema 3: HTTP %d, %v", runID, err, response.StatusCode, readErr)
	}
	return export
}

// keepExport writes a run's export to DW_TEST_EXPORT_DIR when it is set, to
// record replay fixtures.
func keepExport(t *testing.T, name string, export []byte) {
	t.Helper()
	directory := os.Getenv("DW_TEST_EXPORT_DIR")
	if directory == "" {
		return
	}
	if os.Getenv("TURNS") == "true" {
		name += "-turns"
	}
	if err := os.WriteFile(directory+"/"+name+"-export.json", export, 0o644); err != nil {
		t.Fatal(err)
	}
}

// currentRun waits until the workflow's current run is no longer from.
func currentRun(ctx context.Context, t *testing.T, sdk *client.Client, workflowID, from string) *client.Handle[string] {
	t.Helper()
	for {
		current, err := client.SelectWorkflow[string](ctx, sdk, workflowID)
		if err == nil && current.RunID != from {
			return current
		}
		select {
		case <-ctx.Done():
			t.Fatalf("%s did not continue as new: %v", workflowID, err)
		case <-time.After(50 * time.Millisecond):
		}
	}
}

// replayContinuation replays a continuation from Native's schema 3 exports,
// which Native serves only for runs in workflow turns.
func replayContinuation(ctx context.Context, t *testing.T, registry *worker.Registry, original, successor []byte) {
	t.Helper()
	var bundle struct {
		Version int `json:"schema_version"`
	}
	if err := json.Unmarshal(original, &bundle); err != nil {
		t.Fatal(err)
	}
	if bundle.Version != 3 {
		return
	}
	if err := worker.ReplayContinuation(ctx, registry, original, successor); err != nil {
		t.Fatalf("replay the continuation: %v", err)
	}
}
