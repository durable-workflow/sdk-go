package workflowtest

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/client"
	"go.durable-workflow.com/sdk/worker"
	"go.durable-workflow.com/sdk/workflow"
)

type scopedWaitCase struct {
	Case  string `json:"case"`
	Value string `json:"value"`
}

type scopedWaitState struct {
	ready bool
}

type scopedWaitStateKey struct{}

// The pinned dev server lets signal and condition waits join a
// cancellation scope (SDK v1.14.0, sdk-go#393): a cancelled scope ends its
// open signal wait, its timed condition wait with the timeout's timer, and
// a prepared condition future; a wait that returned first keeps its
// result; a signal sent after the cancellation is buffered for the next
// AwaitSignal of its name; and a signal applied to the wait just
// before the cancellation is read there (sdk-go#402).
func TestPublishedDevServerRunsScopedWaits(t *testing.T) {
	server, sdk, ctx := requireDevServer(t)

	const queue = "fixture.dev-server-scoped-waits"
	flow := dw.Workflow[scopedWaitCase, string](queue)
	echo := dw.Activity[scopedWaitCase, string](queue + ".echo")
	approve := dw.Signal[scopedWaitCase](queue + ".approve")
	ready := dw.Signal[scopedWaitCase](queue + ".ready")
	goSignal := dw.Signal[scopedWaitCase](queue + ".go")
	cancelScope := dw.Update[scopedWaitCase, string](queue + ".cancel-scope")

	// after reports the scope's cancellation and runs one more activity
	// outside the scope.
	after := func(ctx workflow.Context, tag string, err error) (string, error) {
		var cancelled *workflow.CancellationError
		if !errors.As(err, &cancelled) || cancelled.ScopeID == "" {
			return "", fmt.Errorf("%s: the scope returned %v, want its cancellation", tag, err)
		}
		next, err := workflow.CallActivityWithOptions(ctx, echo, scopedWaitCase{Case: "after"}, oneAttempt)
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("%s cancelled reason=%s %s", tag, cancelled.Reason, next), nil
	}
	var registry worker.Registry
	if err := worker.RegisterWorkflow(&registry, flow, func(ctx workflow.Context, in scopedWaitCase) (string, error) {
		state := &scopedWaitState{}
		ctx = workflow.WithValue(ctx, scopedWaitStateKey{}, state)
		scoped := func(body func(workflow.Context, *workflow.CancellationScope) error) error {
			return workflow.WithCancellationScope(ctx, workflow.CancellationScopeOptions{}, body)
		}
		switch in.Case {
		case "signal":
			// The update cancels the scope while its signal wait is open.
			err := scoped(func(ctx workflow.Context, _ *workflow.CancellationScope) error {
				_, err := workflow.AwaitSignal(ctx, approve)
				return err
			})
			return after(ctx, "signal", err)
		case "condition":
			// The same with a condition wait that has a one-hour timeout.
			err := scoped(func(ctx workflow.Context, _ *workflow.CancellationScope) error {
				_, err := workflow.AwaitCondition(ctx, workflow.ConditionOptions{Key: "ready", Revision: "v1", Timeout: time.Hour},
					func() bool { return state.ready })
				return err
			})
			return after(ctx, "condition", err)
		case "resolved":
			// The signal resolves the wait. The body then cancels its own
			// scope, and the cancellation reaches the timer that follows.
			var got string
			err := scoped(func(ctx workflow.Context, scope *workflow.CancellationScope) error {
				signal, err := workflow.AwaitSignal(ctx, approve)
				if err != nil {
					return err
				}
				got = signal.Value
				if err := scope.Cancel(ctx, workflow.ScopeCancelOptions{Reason: "done"}); err != nil {
					return err
				}
				return workflow.Sleep(ctx, time.Minute)
			})
			return after(ctx, "resolved got="+got, err)
		case "late":
			// The scope's signal wait is cancelled. A signal sent during the
			// timer that follows is buffered for the next wait of its name.
			err := scoped(func(ctx workflow.Context, _ *workflow.CancellationScope) error {
				_, err := workflow.AwaitSignal(ctx, approve)
				return err
			})
			var cancelled *workflow.CancellationError
			if !errors.As(err, &cancelled) || cancelled.ScopeID == "" {
				return "", fmt.Errorf("late: the scope returned %v, want its cancellation", err)
			}
			if err := workflow.Sleep(ctx, 3*time.Second); err != nil {
				return "", err
			}
			signal, err := workflow.AwaitSignal(ctx, approve)
			if err != nil {
				return "", err
			}
			return "late got=" + signal.Value, nil
		case "kept":
			// A go signal is applied to the scope's wait just before an update
			// cancels the scope. The wait returns the signal, the cancellation
			// comes at the scope's next step, and each later wait takes a later
			// signal.
			var first string
			err := scoped(func(ctx workflow.Context, _ *workflow.CancellationScope) error {
				signal, err := workflow.AwaitSignal(ctx, goSignal)
				if err != nil {
					return err
				}
				first = signal.Value
				return workflow.Sleep(ctx, time.Hour)
			})
			var cancelled *workflow.CancellationError
			if !errors.As(err, &cancelled) || cancelled.ScopeID == "" {
				return "", fmt.Errorf("kept: the scope returned %v, want its cancellation", err)
			}
			got, err := workflow.AwaitSignal(ctx, goSignal)
			if err != nil {
				return "", err
			}
			next, err := workflow.AwaitSignal(ctx, goSignal)
			if err != nil {
				return "", err
			}
			return fmt.Sprintf("kept first=%s reason=%s got=%s next=%s", first, cancelled.Reason, got.Value, next.Value), nil
		case "future":
			// A prepared condition future, awaited with Get in the scope.
			err := scoped(func(ctx workflow.Context, _ *workflow.CancellationScope) error {
				future, err := workflow.PrepareCondition(workflow.ConditionOptions{Key: "ready", Revision: "v1"}, func() bool { return state.ready })
				if err != nil {
					return err
				}
				_, err = future.Get(ctx)
				return err
			})
			return after(ctx, "future", err)
		}
		return "", fmt.Errorf("unknown case %q", in.Case)
	}); err != nil {
		t.Fatal(err)
	}
	if err := worker.RegisterSignal(&registry, flow, approve, func(workflow.Context, scopedWaitCase) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if err := worker.RegisterSignal(&registry, flow, goSignal, func(workflow.Context, scopedWaitCase) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if err := worker.RegisterSignal(&registry, flow, ready, func(ctx workflow.Context, _ scopedWaitCase) error {
		ctx.Value(scopedWaitStateKey{}).(*scopedWaitState).ready = true
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := worker.RegisterUpdate(&registry, flow, cancelScope, func(ctx workflow.Context, in scopedWaitCase) (string, error) {
		scope := workflow.CurrentCancellationScope(ctx)
		if scope == nil {
			return "", errors.New("no scope is waiting")
		}
		return "requested", scope.Cancel(ctx, workflow.ScopeCancelOptions{Reason: in.Value})
	}); err != nil {
		t.Fatal(err)
	}
	if err := worker.RegisterActivity(&registry, echo, func(_ context.Context, in scopedWaitCase) (string, error) {
		return "echo:" + in.Case, nil
	}); err != nil {
		t.Fatal(err)
	}
	runWorker(t, server, &registry, queue)

	start := func(t *testing.T, name string) *client.Handle[string] {
		t.Helper()
		handle, err := client.Start(ctx, sdk, flow, client.StartOptions{WorkflowID: queue + "." + name, TaskQueue: queue}, scopedWaitCase{Case: name})
		if err != nil {
			t.Fatal(err)
		}
		return handle
	}
	export := func(t *testing.T, handle *client.Handle[string]) []byte {
		t.Helper()
		bundle, err := server.ExportHistory(ctx, handle.WorkflowID, handle.RunID)
		if err != nil {
			t.Fatal(err)
		}
		return bundle
	}
	// waitFor polls the run's history until it records an event of kind.
	waitFor := func(t *testing.T, handle *client.Handle[string], kind string) {
		t.Helper()
		for {
			if bytes.Contains(export(t, handle), []byte(`"`+kind+`"`)) {
				return
			}
			select {
			case <-ctx.Done():
				t.Fatalf("the run never recorded %s", kind)
			case <-time.After(100 * time.Millisecond):
			}
		}
	}
	cancelWait := func(t *testing.T, handle *client.Handle[string], reason string) {
		t.Helper()
		update, err := client.StartUpdate(ctx, handle, cancelScope, scopedWaitCase{Value: reason}, client.UpdateOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if got, err := update.Result(ctx); err != nil || got != "requested" {
			t.Fatalf("cancel update = %q, %v", got, err)
		}
	}
	// replay replays the run's export and returns its event types.
	replay := func(t *testing.T, handle *client.Handle[string]) []string {
		t.Helper()
		bundle := export(t, handle)
		if err := worker.ReplayExport(ctx, &registry, bundle); err != nil {
			t.Fatalf("replay %s: %v", handle.WorkflowID, err)
		}
		var exported struct {
			Events []struct {
				Type string `json:"type"`
			} `json:"history_events"`
		}
		if err := json.Unmarshal(bundle, &exported); err != nil {
			t.Fatal(err)
		}
		var types []string
		for _, event := range exported.Events {
			types = append(types, event.Type)
		}
		for _, opened := range append(historyEvents(t, bundle, "SignalWaitOpened"), historyEvents(t, bundle, "ConditionWaitOpened")...) {
			if !bytes.Contains([]byte(opened), []byte(`"cancellation_scope_id"`)) {
				t.Errorf("a wait opened outside the scope: %s", opened)
			}
		}
		return types
	}
	result := func(t *testing.T, handle *client.Handle[string], want string) {
		t.Helper()
		if got, err := handle.Result(ctx); err != nil || got != want {
			t.Fatalf("result = %q, %v; want %q", got, err, want)
		}
	}
	timed := func(t *testing.T) func() {
		began := time.Now()
		return func() { t.Logf("%s", time.Since(began).Round(time.Millisecond)) }
	}

	t.Run("a cancelled scope ends its signal wait", func(t *testing.T) {
		defer timed(t)()
		handle := start(t, "signal")
		waitFor(t, handle, "SignalWaitOpened")
		cancelWait(t, handle, "stop")
		result(t, handle, "signal cancelled reason=stop echo:after")
		types := replay(t, handle)
		if !containsInOrder(types, []string{"SignalWaitOpened", "CancellationScopeDeliveryPrepared", "SignalWaitCancelled", "CancellationScopeDelivered", "ActivityCompleted"}) {
			t.Fatalf("history %v", types)
		}
	})

	t.Run("a cancelled scope ends its timed condition wait and fences the timer", func(t *testing.T) {
		defer timed(t)()
		handle := start(t, "condition")
		waitFor(t, handle, "ConditionWaitOpened")
		cancelWait(t, handle, "stop")
		result(t, handle, "condition cancelled reason=stop echo:after")
		types := replay(t, handle)
		if !containsInOrder(types, []string{"ConditionWaitOpened", "TimerScheduled", "CancellationScopeDeliveryPrepared", "ConditionWaitCancelled", "TimerCancelled", "CancellationScopeDelivered", "ActivityCompleted"}) {
			t.Fatalf("history %v", types)
		}
		if counts := countKinds(types); counts["TimerFired"] != 0 {
			t.Fatalf("the condition's timer fired: %v", types)
		}
		// The timeout's timer belongs to the wait and is cancelled with it.
		bundle := export(t, handle)
		type timerEvent struct {
			Payload struct {
				TimerID string `json:"timer_id"`
				Kind    string `json:"timer_kind"`
				Scope   string `json:"cancellation_scope_id"`
				// TimerCancelled names the scope delivery that cancelled it.
				Cancellation struct {
					ScopeID string `json:"scope_id"`
				} `json:"cancellation_scope"`
			} `json:"payload"`
		}
		var timers [2]timerEvent
		for index, kind := range []string{"TimerScheduled", "TimerCancelled"} {
			events := historyEvents(t, bundle, kind)
			if len(events) != 1 || json.Unmarshal([]byte(events[0]), &timers[index]) != nil || timers[index].Payload.Kind != "condition_timeout" {
				t.Fatalf("%s events %v, want the condition's timeout", kind, events)
			}
		}
		scheduled, cancelled := timers[0].Payload, timers[1].Payload
		if scheduled.Scope == "" || cancelled.TimerID != scheduled.TimerID || cancelled.Cancellation.ScopeID != scheduled.Scope {
			t.Fatalf("scheduled timer %+v, cancelled timer %+v, want the scope's delivery to cancel the scoped timeout", scheduled, cancelled)
		}
	})

	t.Run("a wait that returned before the cancellation keeps its result", func(t *testing.T) {
		defer timed(t)()
		handle := start(t, "resolved")
		waitFor(t, handle, "SignalWaitOpened")
		if err := client.Signal(ctx, handle, approve, scopedWaitCase{Value: "yes"}); err != nil {
			t.Fatal(err)
		}
		result(t, handle, "resolved got=yes cancelled reason=done echo:after")
		types := replay(t, handle)
		if !containsInOrder(types, []string{"SignalWaitOpened", "SignalReceived", "SignalApplied", "CancellationScopeRequested", "CancellationScopeDelivered", "ActivityCompleted"}) {
			t.Fatalf("history %v", types)
		}
		if counts := countKinds(types); counts["SignalWaitCancelled"] != 0 {
			t.Fatalf("the resolved wait was cancelled: %v", types)
		}
	})

	t.Run("a signal sent after the cancellation is buffered for the next wait", func(t *testing.T) {
		defer timed(t)()
		handle := start(t, "late")
		waitFor(t, handle, "SignalWaitOpened")
		cancelWait(t, handle, "stop")
		waitFor(t, handle, "TimerScheduled")
		if err := client.Signal(ctx, handle, approve, scopedWaitCase{Value: "later"}); err != nil {
			t.Fatal(err)
		}
		result(t, handle, "late got=later")
		types := replay(t, handle)
		if !containsInOrder(types, []string{"SignalWaitOpened", "SignalWaitCancelled", "CancellationScopeDelivered", "TimerScheduled", "SignalReceived", "TimerFired", "WorkflowCompleted"}) {
			t.Fatalf("history %v", types)
		}
		if counts := countKinds(types); counts["SignalWaitOpened"] != 1 {
			t.Fatalf("the buffered signal opened another wait: %v", types)
		}
	})

	t.Run("a cancelled scope ends a prepared condition future", func(t *testing.T) {
		defer timed(t)()
		handle := start(t, "future")
		waitFor(t, handle, "ConditionWaitOpened")
		cancelWait(t, handle, "stop")
		result(t, handle, "future cancelled reason=stop echo:after")
		types := replay(t, handle)
		if !containsInOrder(types, []string{"ConditionWaitOpened", "CancellationScopeDeliveryPrepared", "ConditionWaitCancelled", "CancellationScopeDelivered", "ActivityCompleted"}) {
			t.Fatalf("history %v", types)
		}
	})

	// sdk-go#402: the Server applies the signal to the scope's wait before the
	// update cancels the scope. The wait returns it, and the next waits of its
	// name stay open for the next signals.
	t.Run("a signal applied just before the cancellation is read", func(t *testing.T) {
		defer timed(t)()
		// The run has its own queue, so its worker can stop while the
		// update and the signal arrive.
		keptQueue := queue + ".kept"
		startKeptWorker := func(id string) (stop func()) {
			workerCtx, cancel := context.WithCancel(context.Background())
			running := worker.New(&registry, worker.Config{
				Endpoint: server.Endpoint(), Token: server.Token(), TaskQueue: keptQueue, WorkerID: id, ShutdownTimeout: time.Second,
			})
			stopped := make(chan error, 1)
			go func() { stopped <- running.Run(workerCtx) }()
			var once sync.Once
			stop = func() {
				once.Do(func() {
					cancel()
					if err := <-stopped; err != nil && !errors.Is(err, context.Canceled) {
						t.Errorf("worker %s: %v", id, err)
					}
				})
			}
			t.Cleanup(stop)
			return stop
		}
		// waitForCount polls the run's history until it records count events of kind.
		waitForCount := func(handle *client.Handle[string], kind string, count int) {
			t.Helper()
			for {
				bundle := export(t, handle)
				if len(historyEvents(t, bundle, kind)) >= count {
					return
				}
				if len(historyEvents(t, bundle, "WorkflowCompleted")) != 0 {
					got, err := handle.Result(ctx)
					t.Fatalf("the run completed with %q, %v before it recorded %d %s events", got, err, count, kind)
				}
				select {
				case <-ctx.Done():
					t.Fatalf("the run never recorded %d %s events", count, kind)
				case <-time.After(100 * time.Millisecond):
				}
			}
		}
		send := func(handle *client.Handle[string], value string) {
			t.Helper()
			if err := client.Signal(ctx, handle, goSignal, scopedWaitCase{Value: value}); err != nil {
				t.Fatal(err)
			}
		}

		stop := startKeptWorker(keptQueue + ".first")
		handle, err := client.Start(ctx, sdk, flow, client.StartOptions{WorkflowID: keptQueue, TaskQueue: keptQueue}, scopedWaitCase{Case: "kept"})
		if err != nil {
			t.Fatal(err)
		}
		waitForCount(handle, "SignalWaitOpened", 1)
		// With no worker polling, the signal is received for the scoped
		// wait while the update's task is open.
		stop()
		update, err := client.StartUpdate(ctx, handle, cancelScope, scopedWaitCase{Value: "stop"}, client.UpdateOptions{})
		if err != nil {
			t.Fatal(err)
		}
		send(handle, "first")
		waitForCount(handle, "SignalReceived", 1)
		startKeptWorker(keptQueue + ".second")
		if got, err := update.Result(ctx); err != nil || got != "requested" {
			t.Fatalf("cancel update = %q, %v", got, err)
		}
		waitForCount(handle, "SignalApplied", 1)
		waitForCount(handle, "SignalWaitOpened", 2)
		send(handle, "second")
		waitForCount(handle, "SignalWaitOpened", 3)
		send(handle, "third")
		result(t, handle, "kept first=first reason=stop got=second next=third")

		bundle := export(t, handle)
		if err := worker.ReplayExport(ctx, &registry, bundle); err != nil {
			t.Fatalf("replay: %v", err)
		}
		if cancelled := historyEvents(t, bundle, "SignalWaitCancelled"); len(cancelled) != 0 {
			t.Fatalf("the scope's wait was cancelled: %v", cancelled)
		}
		// Each signal is applied to its own wait, the first one to the
		// scope's wait before the scope is cancelled.
		waitID := func(event string) string {
			var decoded struct {
				Payload struct {
					WaitID string `json:"signal_wait_id"`
				} `json:"payload"`
			}
			if err := json.Unmarshal([]byte(event), &decoded); err != nil {
				t.Fatal(err)
			}
			return decoded.Payload.WaitID
		}
		opened, applied := historyEvents(t, bundle, "SignalWaitOpened"), historyEvents(t, bundle, "SignalApplied")
		if len(opened) != 3 || len(applied) != 3 {
			t.Fatalf("opened %d waits and applied %d signals, want 3 each", len(opened), len(applied))
		}
		for index := range opened {
			if waitID(opened[index]) != waitID(applied[index]) {
				t.Fatalf("signal %d was applied to wait %s, want %s", index+1, waitID(applied[index]), waitID(opened[index]))
			}
		}
		types := exportPrepared(ctx, t, server, handle, "kept")
		if !containsInOrder(types, []string{"SignalWaitOpened", "SignalReceived", "SignalApplied", "CancellationScopeRequested", "CancellationScopeDelivered", "SignalWaitOpened", "WorkflowCompleted"}) {
			t.Fatalf("history %v", types)
		}
	})
}
