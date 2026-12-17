package workflowtest

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/client"
	"go.durable-workflow.com/sdk/worker"
	"go.durable-workflow.com/sdk/workflow"
)

// stickyWire records what the Server sent each worker for its workflow
// tasks: every claim and every history page, with their bytes.
type stickyWire struct {
	mu      sync.Mutex
	entries []stickyWireEntry
}

type stickyWireEntry struct {
	worker string
	route  string // poll or history
	run    string
	mode   string
	after  int
	events int
	first  int
	bytes  int
	// history is the size of the history_events member alone.
	history int
	// turn records a claim of a live workflow turn (protocol 1.24).
	turn bool
}

type stickyTransport struct {
	worker string
	wire   *stickyWire
	base   http.RoundTripper
}

func (transport *stickyTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	response, err := transport.base.RoundTrip(request)
	path := request.URL.Path
	poll := strings.HasSuffix(path, "/worker/workflow-tasks/poll")
	history := strings.Contains(path, "/worker/workflow-tasks/") && strings.HasSuffix(path, "/history")
	if err != nil || (!poll && !history) {
		return response, err
	}
	body, err := io.ReadAll(response.Body)
	_ = response.Body.Close()
	if err != nil {
		return nil, err
	}
	response.Body = io.NopCloser(bytes.NewReader(body))
	type task struct {
		RunID  string `json:"run_id"`
		Mode   string `json:"sticky_replay_mode"`
		After  int    `json:"history_after_sequence"`
		Events []struct {
			Sequence int `json:"sequence"`
		} `json:"history_events"`
	}
	type raw struct {
		Task *struct {
			Events json.RawMessage `json:"history_events"`
			Turn   json.RawMessage `json:"workflow_task_turn"`
		} `json:"task"`
		Events json.RawMessage `json:"history_events"`
	}
	var sizes raw
	_ = json.Unmarshal(body, &sizes)
	var decoded struct {
		Task *task `json:"task"`
		task
	}
	_ = json.Unmarshal(body, &decoded)
	entry := stickyWireEntry{worker: transport.worker, bytes: len(body)}
	current := &decoded.task
	if poll {
		if decoded.Task == nil {
			return response, nil
		}
		entry.route, current = "poll", decoded.Task
	} else {
		entry.route = "history"
	}
	entry.run, entry.mode, entry.after, entry.events = current.RunID, current.Mode, current.After, len(current.Events)
	entry.history = len(sizes.Events)
	if poll {
		entry.history = len(sizes.Task.Events)
		entry.turn = len(sizes.Task.Turn) != 0 && string(sizes.Task.Turn) != "null"
	}
	if len(current.Events) != 0 {
		entry.first = current.Events[0].Sequence
	}
	transport.wire.mu.Lock()
	transport.wire.entries = append(transport.wire.entries, entry)
	transport.wire.mu.Unlock()
	return response, nil
}

func (wire *stickyWire) client(worker string) *http.Client {
	return &http.Client{Transport: &stickyTransport{worker: worker, wire: wire, base: http.DefaultTransport}}
}

// totals sums one worker's workflow-task history reads for a run.
func (wire *stickyWire) totals(worker, run string) (claims []stickyWireEntry, pages int, events, size, history int) {
	wire.mu.Lock()
	defer wire.mu.Unlock()
	for _, entry := range wire.entries {
		if entry.worker != worker || (entry.run != "" && entry.run != run) {
			continue
		}
		if entry.route == "poll" {
			claims = append(claims, entry)
		} else {
			pages++
		}
		events += entry.events
		size += entry.bytes
		history += entry.history
	}
	return claims, pages, events, size, history
}

type stickyOrder struct {
	ID string `json:"id"`
}

type stickyGo struct {
	Note string `json:"note"`
}

// TestPublishedDevServerStickyExecution runs one workflow of several
// sequential activities, a timer and a signal on a sticky worker and on a
// cold worker, then moves a third run from one sticky worker to another.
func TestPublishedDevServerStickyExecution(t *testing.T) {
	if os.Getenv("DW_TEST_DEV_SERVER") != "1" {
		t.Skip("set DW_TEST_DEV_SERVER=1 to run the pinned native dev server")
	}
	server := StartDevServer(t)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()

	const name = "fixture.dev-server-sticky"
	flow := dw.Workflow[stickyOrder, string](name)
	step := dw.Activity[stickyOrder, string](name + ".step")
	proceed := dw.Signal[stickyGo](name + ".go")
	newRegistry := func() *worker.Registry {
		var registry worker.Registry
		if err := worker.RegisterActivity(&registry, step, func(_ context.Context, in stickyOrder) (string, error) {
			return "step " + in.ID, nil
		}); err != nil {
			t.Fatal(err)
		}
		if err := worker.RegisterWorkflow(&registry, flow, func(ctx workflow.Context, in stickyOrder) (string, error) {
			var parts []string
			call := func(id string) error {
				out, err := workflow.CallActivity(ctx, step, stickyOrder{ID: in.ID + "/" + id})
				parts = append(parts, out)
				return err
			}
			for _, id := range []string{"a", "b"} {
				if err := call(id); err != nil {
					return "", err
				}
			}
			if err := workflow.Sleep(ctx, time.Second); err != nil {
				return "", err
			}
			if err := call("c"); err != nil {
				return "", err
			}
			signal, err := workflow.AwaitSignal(ctx, proceed)
			if err != nil {
				return "", err
			}
			parts = append(parts, "signal "+signal.Note)
			for _, id := range []string{"d", "e"} {
				if err := call(id); err != nil {
					return "", err
				}
			}
			return strings.Join(parts, ", "), nil
		}); err != nil {
			t.Fatal(err)
		}
		if err := worker.RegisterSignal(&registry, flow, proceed, func(workflow.Context, stickyGo) error { return nil }); err != nil {
			t.Fatal(err)
		}
		return &registry
	}
	wire := &stickyWire{}
	type running struct {
		stop    context.CancelFunc
		stopped chan error
	}
	start := func(id, queue string, sticky bool) running {
		w := worker.New(newRegistry(), worker.Config{
			Endpoint: server.Endpoint(), Token: server.Token(), TaskQueue: queue, WorkerID: id,
			StickyExecution: sticky, HTTPClient: wire.client(id), MaxConcurrentWorkflowTasks: 1,
		})
		workerCtx, stop := context.WithCancel(context.Background())
		stopped := make(chan error, 1)
		go func() { stopped <- w.Run(workerCtx) }()
		return running{stop: stop, stopped: stopped}
	}
	finish := func(r running) {
		r.stop()
		if err := <-r.stopped; err != nil && !errors.Is(err, context.Canceled) {
			t.Errorf("worker: %v", err)
		}
	}
	sdk, err := client.New(client.Config{Endpoint: server.Endpoint(), Token: server.Token()})
	if err != nil {
		t.Fatal(err)
	}
	// waitForSignalWait polls the run's history until the workflow waits
	// for the signal, so the claim that delivers it is a separate task.
	waitForSignalWait := func(handle *client.Handle[string]) {
		t.Helper()
		for {
			export, err := server.ExportHistory(ctx, handle.WorkflowID, handle.RunID)
			if err != nil {
				t.Fatal(err)
			}
			if bytes.Contains(export, []byte(`"SignalWaitOpened"`)) {
				return
			}
			select {
			case <-ctx.Done():
				t.Fatalf("run never waited for its signal: %s", export)
			case <-time.After(100 * time.Millisecond):
			}
		}
	}
	run := func(queue, id string, between func(*client.Handle[string])) (*client.Handle[string], string) {
		t.Helper()
		handle, err := client.Start(ctx, sdk, flow, client.StartOptions{WorkflowID: id, TaskQueue: queue}, stickyOrder{ID: "A-1"})
		if err != nil {
			t.Fatal(err)
		}
		waitForSignalWait(handle)
		if between != nil {
			between(handle)
		}
		if err := client.Signal(ctx, handle, proceed, stickyGo{Note: "go"}); err != nil {
			t.Fatal(err)
		}
		got, err := handle.Result(ctx)
		if err != nil {
			t.Fatalf("%s result: %v", id, err)
		}
		return handle, got
	}
	eventTypes := func(handle *client.Handle[string]) []string {
		export, err := server.ExportHistory(ctx, handle.WorkflowID, handle.RunID)
		if err != nil {
			t.Fatal(err)
		}
		if err := worker.ReplayExport(ctx, newRegistry(), export); err != nil {
			t.Fatalf("replay %s: %v", handle.WorkflowID, err)
		}
		var exported struct {
			Events []struct {
				Type string `json:"type"`
			} `json:"history_events"`
		}
		if err := json.Unmarshal(export, &exported); err != nil {
			t.Fatal(err)
		}
		var types []string
		for _, event := range exported.Events {
			types = append(types, event.Type)
		}
		return types
	}
	report := func(label, worker string, handle *client.Handle[string]) []stickyWireEntry {
		claims, pages, events, size, history := wire.totals(worker, handle.RunID)
		var shape []string
		for _, claim := range claims {
			shape = append(shape, fmt.Sprintf("%s after=%d events=%d first=%d history_events=%dB response=%dB turn=%t",
				claim.mode, claim.after, claim.events, claim.first, claim.history, claim.bytes, claim.turn))
		}
		t.Logf("%s: %d claims, %d history pages, %d events delivered, history_events %d bytes, responses %d bytes\n  %s",
			label, len(claims), pages, events, history, size, strings.Join(shape, "\n  "))
		return claims
	}

	// A cold worker and a sticky worker run the same workflow.
	cold := start(name+".cold", name+".cold", false)
	coldHandle, coldResult := run(name+".cold", name+"-cold", nil)
	finish(cold)
	sticky := start(name+".sticky-a", name+".sticky", true)
	stickyHandle, stickyResult := run(name+".sticky", name+"-sticky", nil)
	if stickyResult != coldResult || coldResult != "step A-1/a, step A-1/b, step A-1/c, signal go, step A-1/d, step A-1/e" {
		t.Fatalf("sticky result %q, cold result %q", stickyResult, coldResult)
	}
	coldTypes, stickyTypes := eventTypes(coldHandle), eventTypes(stickyHandle)
	if !slices.Equal(coldTypes, stickyTypes) {
		t.Fatalf("histories differ:\ncold   %v\nsticky %v", coldTypes, stickyTypes)
	}
	report("cold worker", name+".cold", coldHandle)
	claims := report("sticky worker", name+".sticky-a", stickyHandle)
	if len(claims) < 6 || claims[0].mode != "cold_replay" || claims[0].after != 0 {
		t.Fatalf("first sticky claim = %+v of %d", claims[0], len(claims))
	}
	for _, claim := range claims[1:] {
		if claim.mode != "sticky_hit_expected" || claim.after == 0 || claim.first != claim.after+1 {
			t.Errorf("later claim is not a suffix: %+v", claim)
		}
	}

	// A second sticky worker takes over a run the first one claimed.
	takeover, takeoverResult := run(name+".sticky", name+"-takeover", func(*client.Handle[string]) {
		finish(sticky)
		sticky = start(name+".sticky-b", name+".sticky", true)
	})
	defer finish(sticky)
	if takeoverResult != coldResult {
		t.Fatalf("takeover result %q", takeoverResult)
	}
	if types := eventTypes(takeover); !slices.Equal(types, coldTypes) {
		t.Fatalf("takeover history differs:\ncold     %v\ntakeover %v", coldTypes, types)
	}
	report("first sticky worker, takeover run", name+".sticky-a", takeover)
	moved := report("second sticky worker, takeover run", name+".sticky-b", takeover)
	if len(moved) < 2 || moved[0].mode != "forced_cold_replay" || moved[0].after != 0 || moved[0].first != 1 {
		t.Fatalf("the second worker's first claim did not replay cold: %+v", moved)
	}
	for _, claim := range moved[1:] {
		if claim.mode != "sticky_hit_expected" || claim.after == 0 {
			t.Errorf("the second worker's later claim is not a suffix: %+v", claim)
		}
	}
}
