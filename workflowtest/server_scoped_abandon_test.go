package workflowtest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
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

// The pinned dev server runs abandon activities inside a cancellation
// scope (SDK v1.17.0, sdk-go#424). An abandon activity the scope never
// cancels returns its result. When an update handler cancels the scope
// while the activity runs, the await returns the scope's cancellation and
// the activity keeps running: its later result is recorded without
// changing what the await returned, or, when the run completes first, the
// Server cancels it with the run's other open work. The histories replay.
func TestPublishedDevServerRunsScopedAbandonActivities(t *testing.T) {
	server, sdk, ctx := requireDevServer(t)

	const queue = "fixture.dev-server-scoped-abandon"
	flow := dw.Workflow[scopeCase, string](queue)
	slow := dw.Activity[scopeCase, string](queue + ".slow")
	echo := dw.Activity[scopeCase, string](queue + ".echo")
	cancelScope := dw.Update[scopeCase, string](queue + ".cancel-scope")
	finish := dw.Signal[scopeCase](queue + ".finish")

	// The slow activity of the after and open cases runs until the test
	// releases it, whatever the scope does.
	started := map[string]chan struct{}{"after": make(chan struct{}, 1), "open": make(chan struct{}, 1)}
	release := map[string]chan struct{}{"after": make(chan struct{}), "open": make(chan struct{})}
	releaseOnce := map[string]*sync.Once{"after": {}, "open": {}}
	releaseCase := func(name string) {
		releaseOnce[name].Do(func() { close(release[name]) })
	}

	var registry worker.Registry
	if err := worker.RegisterActivity(&registry, slow, func(_ context.Context, in scopeCase) (string, error) {
		if ch, ok := started[in.Case]; ok {
			select {
			case ch <- struct{}{}:
			default:
			}
			<-release[in.Case]
		}
		return "slow:" + in.Case, nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := worker.RegisterActivity(&registry, echo, func(_ context.Context, in scopeCase) (string, error) {
		return "echo:" + in.Case, nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := worker.RegisterWorkflow(&registry, flow, func(ctx workflow.Context, in scopeCase) (string, error) {
		var got string
		err := workflow.WithCancellationScope(ctx, workflow.CancellationScopeOptions{}, func(ctx workflow.Context, _ *workflow.CancellationScope) error {
			var err error
			got, err = workflow.CallActivityWithOptions(ctx, slow, in, workflow.ActivityOptions{
				CancellationPolicy: workflow.ActivityCancellationAbandon, ScheduleToCloseTimeout: time.Minute,
				RetryPolicy: &workflow.ActivityRetryPolicy{MaxAttempts: 1},
			})
			return err
		})
		outcome := "got=" + got
		var cancelled *workflow.CancellationError
		if errors.As(err, &cancelled) {
			outcome = "cancelled reason=" + cancelled.Reason
		} else if err != nil {
			return "", err
		}
		switch in.Case {
		case "open":
			// The run completes while the abandoned activity still runs.
			return in.Case + " " + outcome, nil
		case "after":
			// The abandoned activity completes during this wait.
			next, err := workflow.AwaitSignal(ctx, finish)
			if err != nil {
				return "", err
			}
			outcome += " finish=" + next.Case
		}
		after, err := workflow.CallActivityWithOptions(ctx, echo, scopeCase{Case: "after"}, oneAttempt)
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("%s %s after=%s", in.Case, outcome, after), nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := worker.RegisterSignal(&registry, flow, finish, func(workflow.Context, scopeCase) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if err := worker.RegisterUpdate(&registry, flow, cancelScope, func(ctx workflow.Context, in scopeCase) (string, error) {
		scope := workflow.CurrentCancellationScope(ctx)
		if scope == nil {
			return "", errors.New("no scope is waiting")
		}
		return "requested", scope.Cancel(ctx, workflow.ScopeCancelOptions{Reason: in.Case})
	}); err != nil {
		t.Fatal(err)
	}
	runWorker(t, server, &registry, queue)
	// Release any held activity before the worker stops.
	t.Cleanup(func() {
		for name := range release {
			releaseCase(name)
		}
	})

	start := func(t *testing.T, name string) *client.Handle[string] {
		t.Helper()
		handle, err := client.Start(ctx, sdk, flow, client.StartOptions{WorkflowID: queue + "." + name, TaskQueue: queue}, scopeCase{Case: name})
		if err != nil {
			t.Fatal(err)
		}
		return handle
	}
	cancelWhileRunning := func(t *testing.T, handle *client.Handle[string], name string) {
		t.Helper()
		select {
		case <-started[name]:
		case <-ctx.Done():
			t.Fatal("the abandon activity did not start")
		}
		update, err := client.StartUpdate(ctx, handle, cancelScope, scopeCase{Case: "stop"}, client.UpdateOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if got, err := update.Result(ctx); err != nil || got != "requested" {
			t.Fatalf("cancel update = %q, %v", got, err)
		}
	}
	// waitForEvent polls the run's history until it records kind.
	waitForEvent := func(t *testing.T, handle *client.Handle[string], kind string) {
		t.Helper()
		for {
			export, err := server.ExportHistory(ctx, handle.WorkflowID, handle.RunID)
			if err != nil {
				t.Fatal(err)
			}
			if slices.Contains(eventTypes(t, export), kind) {
				return
			}
			select {
			case <-time.After(250 * time.Millisecond):
			case <-ctx.Done():
				t.Fatalf("history did not record %s", kind)
			}
		}
	}
	finishRun := func(t *testing.T, handle *client.Handle[string], want string) []string {
		t.Helper()
		if got, err := handle.Result(ctx); err != nil || got != want {
			t.Fatalf("result = %q, %v; want %q", got, err, want)
		}
		export, err := server.ExportHistory(ctx, handle.WorkflowID, handle.RunID)
		if err != nil {
			t.Fatal(err)
		}
		if err := worker.ReplayExport(ctx, &registry, export); err != nil {
			t.Fatalf("replay: %v", err)
		}
		return eventTypes(t, export)
	}

	t.Run("an abandon activity the scope never cancels returns its result", func(t *testing.T) {
		events := finishRun(t, start(t, "completes"), "completes got=slow:completes after=echo:after")
		if slices.Contains(events, "CancellationScopeDelivered") || slices.Contains(events, "ActivityCancelled") {
			t.Fatalf("history cancelled something: %v", events)
		}
	})

	t.Run("a result recorded after the delivery leaves the cancellation", func(t *testing.T) {
		handle := start(t, "after")
		cancelWhileRunning(t, handle, "after")
		waitForEvent(t, handle, "SignalWaitOpened")
		releaseCase("after")
		waitForEvent(t, handle, "ActivityCompleted")
		if err := client.Signal(ctx, handle, finish, scopeCase{Case: "now"}); err != nil {
			t.Fatal(err)
		}
		events := finishRun(t, handle, "after cancelled reason=stop finish=now after=echo:after")
		delivered := slices.Index(events, "CancellationScopeDelivered")
		completed := slices.Index(events, "ActivityCompleted")
		if delivered < 0 || completed < delivered || slices.Contains(events, "ActivityCancelled") {
			t.Fatalf("history = %v, want the abandon activity completed after the delivery and never cancelled", events)
		}
	})

	t.Run("the run completes while the abandon activity runs", func(t *testing.T) {
		handle := start(t, "open")
		cancelWhileRunning(t, handle, "open")
		events := finishRun(t, handle, "open cancelled reason=stop")
		export, err := server.ExportHistory(ctx, handle.WorkflowID, handle.RunID)
		if err != nil {
			t.Fatal(err)
		}
		cancelledActivities := historyEvents(t, export, "ActivityCancelled")
		delivered := slices.Index(events, "CancellationScopeDelivered")
		if delivered < 0 || slices.Index(events, "ActivityCancelled") < delivered || len(cancelledActivities) != 1 ||
			!strings.Contains(cancelledActivities[0], `"cancellation_reason":"run_closed"`) {
			t.Fatalf("history = %v, want the abandon activity cancelled when the run closed", events)
		}
		releaseCase("open")
	})
}

// eventTypes returns the type of each history event in the export, in
// history order.
func eventTypes(t *testing.T, export []byte) []string {
	t.Helper()
	var root struct {
		HistoryEvents []struct {
			Type string `json:"type"`
		} `json:"history_events"`
	}
	if err := json.Unmarshal(export, &root); err != nil {
		t.Fatal(err)
	}
	types := make([]string, len(root.HistoryEvents))
	for i, event := range root.HistoryEvents {
		types[i] = event.Type
	}
	return types
}
