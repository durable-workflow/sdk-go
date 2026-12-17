package workflowtest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/client"
	"go.durable-workflow.com/sdk/worker"
	"go.durable-workflow.com/sdk/workflow"
)

type preparedCase struct {
	Case string `json:"case"`
}

// runLocalWorker runs a worker with local activities until stop or the
// end of the test.
func runLocalWorker(t *testing.T, server *DevServer, registry *worker.Registry, queue, id string) (stop func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	running := worker.New(registry, worker.Config{
		Endpoint: server.Endpoint(), Token: server.Token(), TaskQueue: queue, WorkerID: id,
		LocalActivities: true, ShutdownTimeout: time.Second,
	})
	stopped := make(chan error, 1)
	go func() { stopped <- running.Run(ctx) }()
	var done atomic.Bool
	stop = func() {
		if done.Swap(true) {
			return
		}
		cancel()
		if err := <-stopped; err != nil && !errors.Is(err, context.Canceled) {
			t.Logf("worker %s: %v", id, err)
		}
	}
	t.Cleanup(stop)
	return stop
}

// exportPrepared returns the event types of the run's history export.
func exportPrepared(ctx context.Context, t *testing.T, server *DevServer, handle *client.Handle[string], name string) []string {
	t.Helper()
	bundle, err := server.ExportHistory(ctx, handle.WorkflowID, handle.RunID)
	if err != nil {
		t.Fatal(err)
	}
	var exported struct {
		Events []struct {
			Type    string          `json:"type"`
			Payload json.RawMessage `json:"payload"`
		} `json:"history_events"`
	}
	if err := json.Unmarshal(bundle, &exported); err != nil {
		t.Fatal(err)
	}
	var kinds []string
	for _, event := range exported.Events {
		kinds = append(kinds, event.Type)
	}
	return kinds
}

func countKinds(kinds []string) map[string]int {
	counts := map[string]int{}
	for _, kind := range kinds {
		counts[kind]++
	}
	return counts
}

// The pinned dev server runs Go local activities on Native's prepared path
// (sdk-go#290): inside a cancellation scope, under both cancellation
// policies, in a Parallel group, and after a worker is lost mid-attempt.
func TestPublishedDevServerRunsPreparedLocalActivities(t *testing.T) {
	server, sdk, _ := requireDevServer(t)
	ctx, cancel := context.WithTimeout(t.Context(), 7*time.Minute)
	defer cancel()

	const queue = "fixture.dev-server-prepared-local"
	flow := dw.Workflow[preparedCase, string](queue)
	greet := dw.Activity[item, string](queue + ".greet")
	block := dw.Activity[item, string](queue + ".block")
	remote := dw.Activity[item, string](queue + ".remote")
	var greetCalls, blockCalls atomic.Int32
	started := make(chan string, 8)
	release := make(chan struct{})
	stoppedAt := make(chan time.Time, 8)

	var registry worker.Registry
	if err := worker.RegisterActivity(&registry, greet, func(ctx context.Context, in item) (string, error) {
		if err := worker.RecordActivityHeartbeat(ctx, worker.ActivityProgress{Message: "greeting " + in.Name}); err != nil {
			return "", err
		}
		calls := greetCalls.Add(1)
		info, _ := worker.ActivityInfoFromContext(ctx)
		if strings.HasPrefix(in.Name, "flaky") && info.AttemptNumber == 1 {
			return "", &dw.ApplicationError{Type: "greet.busy", Message: "busy " + fmt.Sprint(calls)}
		}
		return "hello " + in.Name, nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := worker.RegisterActivity(&registry, block, func(ctx context.Context, in item) (string, error) {
		blockCalls.Add(1)
		started <- in.Name
		select {
		case <-ctx.Done():
			if in.Name == "wait" {
				// A callback that takes time to stop.
				time.Sleep(500 * time.Millisecond)
			}
			stoppedAt <- time.Now()
			return "", context.Cause(ctx)
		case <-release:
			return "released " + in.Name, nil
		}
	}); err != nil {
		t.Fatal(err)
	}
	if err := worker.RegisterActivity(&registry, remote, func(_ context.Context, in item) (string, error) {
		return "remote " + in.Name, nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := worker.RegisterWorkflow(&registry, flow, func(ctx workflow.Context, in preparedCase) (string, error) {
		switch in.Case {
		case "scoped":
			// A scoped local activity fails once, retries after a backoff in
			// the retry's task, and completes. A timer then replays it.
			var got string
			err := workflow.WithCancellationScope(ctx, workflow.CancellationScopeOptions{}, func(ctx workflow.Context, _ *workflow.CancellationScope) error {
				var err error
				got, err = workflow.CallLocalActivityWithOptions(ctx, greet, item{Name: "flaky-scoped"}, workflow.LocalActivityOptions{
					StartToCloseTimeout: 30 * time.Second,
					RetryPolicy:         &workflow.ActivityRetryPolicy{MaxAttempts: 3, Backoff: []time.Duration{time.Second}},
				})
				return err
			})
			if err != nil {
				return "", err
			}
			if err := workflow.Sleep(ctx, time.Second); err != nil {
				return "", err
			}
			return got, nil
		case "try_cancel", "wait":
			policy := workflow.ActivityCancellationTryCancel
			if in.Case == "wait" {
				policy = workflow.ActivityCancellationWaitForStop
			}
			err := workflow.WithCancellationScope(ctx, workflow.CancellationScopeOptions{}, func(ctx workflow.Context, _ *workflow.CancellationScope) error {
				_, err := workflow.CallLocalActivityWithOptions(ctx, block, item{Name: in.Case}, workflow.LocalActivityOptions{
					StartToCloseTimeout: time.Minute, CancellationPolicy: policy,
				})
				return err
			})
			var cancelled *workflow.CancellationError
			if !errors.As(err, &cancelled) || cancelled.ScopeID == "" {
				return "", fmt.Errorf("%s: scope returned %v", in.Case, err)
			}
			// The run's own cancellation reaches the next root wait.
			err = workflow.Sleep(ctx, time.Hour)
			return "", err
		case "parallel":
			// Two local members, one of which retries, and a remote member.
			results, err := workflow.Parallel(ctx,
				func(ctx workflow.Context) (string, error) {
					return workflow.CallLocalActivity(ctx, greet, item{Name: "one"})
				},
				func(ctx workflow.Context) (string, error) {
					return workflow.CallLocalActivityWithOptions(ctx, greet, item{Name: "flaky-two"}, workflow.LocalActivityOptions{
						RetryPolicy: &workflow.ActivityRetryPolicy{MaxAttempts: 2, Backoff: []time.Duration{time.Second}},
					})
				},
				func(ctx workflow.Context) (string, error) {
					return workflow.CallActivityWithOptions(ctx, remote, item{Name: "three"}, oneAttempt)
				},
			)
			if err != nil {
				return "", err
			}
			return strings.Join(results, ", "), nil
		case "recover":
			// The first worker is lost while the attempt runs. The next
			// claim records the interruption and runs a second attempt.
			var got string
			err := workflow.WithCancellationScope(ctx, workflow.CancellationScopeOptions{}, func(ctx workflow.Context, _ *workflow.CancellationScope) error {
				var err error
				got, err = workflow.CallLocalActivityWithOptions(ctx, block, item{Name: "recover"}, workflow.LocalActivityOptions{
					StartToCloseTimeout: 5 * time.Minute,
					RetryPolicy:         &workflow.ActivityRetryPolicy{MaxAttempts: 2},
				})
				return err
			})
			return got, err
		}
		return "", fmt.Errorf("unknown case %q", in.Case)
	}); err != nil {
		t.Fatal(err)
	}

	start := func(name string) *client.Handle[string] {
		t.Helper()
		handle, err := client.Start(ctx, sdk, flow, client.StartOptions{WorkflowID: queue + "." + name + "." + fmt.Sprint(time.Now().UnixNano()), TaskQueue: queue}, preparedCase{Case: name})
		if err != nil {
			t.Fatal(err)
		}
		return handle
	}
	awaitStart := func(want string) {
		t.Helper()
		select {
		case got := <-started:
			if got != want {
				t.Fatalf("started %q, want %q", got, want)
			}
		case <-ctx.Done():
			t.Fatalf("%s did not start", want)
		}
	}

	t.Run("worker lost mid-attempt is recovered", func(t *testing.T) {
		// The first worker stops answering without deregistering, as a
		// killed process does. Its claim's lease runs out.
		first, err := worker.Register(ctx, &registry, worker.Config{
			Endpoint: server.Endpoint(), Token: server.Token(), TaskQueue: queue, WorkerID: queue + ".lost", LocalActivities: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		handle := start("recover")
		lost, kill := context.WithCancel(ctx)
		ran := make(chan error, 1)
		go func() {
			_, err := first.RunOneWorkflow(lost)
			ran <- err
		}()
		awaitStart("recover")
		kill()
		<-stoppedAt
		<-ran
		stopSecond := runLocalWorker(t, server, &registry, queue, queue+".second")
		defer stopSecond()
		awaitStart("recover")
		release <- struct{}{}
		if got, err := handle.Result(ctx); err != nil || got != "released recover" {
			t.Fatalf("result = %q, %v", got, err)
		}
		kinds := exportPrepared(ctx, t, server, handle, "recovered")
		counts := countKinds(kinds)
		if counts["ActivityStarted"] != 2 || counts["ActivityRetryScheduled"] != 1 || counts["ActivityCompleted"] != 1 {
			t.Errorf("history = %v", kinds)
		}
		t.Logf("history = %v", kinds)
	})

	t.Run("worker deregistered mid-attempt", func(t *testing.T) {
		stopFirst := runLocalWorker(t, server, &registry, queue, queue+".first")
		handle := start("recover")
		awaitStart("recover")
		stopFirst()
		<-stoppedAt
		stopSecond := runLocalWorker(t, server, &registry, queue, queue+".third")
		defer stopSecond()
		awaitStart("recover")
		release <- struct{}{}
		if got, err := handle.Result(ctx); err != nil || got != "released recover" {
			t.Fatalf("result = %q, %v", got, err)
		}
		kinds := exportPrepared(ctx, t, server, handle, "deregistered")
		counts := countKinds(kinds)
		if counts["ActivityStarted"] != 2 || counts["ActivityRetryScheduled"] != 1 || counts["ActivityCompleted"] != 1 {
			t.Errorf("history = %v", kinds)
		}
		t.Logf("history = %v", kinds)
	})

	stop := runLocalWorker(t, server, &registry, queue, queue)
	defer stop()

	t.Run("scoped local activity retries and completes", func(t *testing.T) {
		before := greetCalls.Load()
		handle := start("scoped")
		if got, err := handle.Result(ctx); err != nil || got != "hello flaky-scoped" {
			t.Fatalf("result = %q, %v", got, err)
		}
		if calls := greetCalls.Load() - before; calls != 2 {
			t.Errorf("ran greet %d times; replay must not run it again", calls)
		}
		counts := countKinds(exportPrepared(ctx, t, server, handle, "scoped"))
		for kind, want := range map[string]int{
			"CancellationScopeOpened": 1, "ActivityScheduled": 1, "ActivityStarted": 2, "ActivityRetryScheduled": 1,
			"ActivityHeartbeatRecorded": 2, "ActivityCompleted": 1,
		} {
			if counts[kind] != want {
				t.Errorf("history has %d %s, want %d (all: %v)", counts[kind], kind, want, counts)
			}
		}
	})

	for _, policy := range []string{"try_cancel", "wait"} {
		t.Run("scope cancelled while a local activity runs under "+policy, func(t *testing.T) {
			handle := start(policy)
			awaitStart(policy)
			if _, err := handle.RequestCancellation(ctx, client.CancellationOptions{Reason: "stop"}); err != nil {
				t.Fatal(err)
			}
			var closed *client.Error
			if _, err := handle.Result(ctx); !errors.As(err, &closed) || closed.Code != "cancelled" {
				t.Fatalf("result error = %v", err)
			}
			<-stoppedAt
			counts := countKinds(exportPrepared(ctx, t, server, handle, strings.ReplaceAll(policy, "_", "-")))
			for kind, want := range map[string]int{
				"CancellationScopeRequested": 1, "CancellationScopeDeliveryPrepared": 1, "CancellationScopeDelivered": 1,
				"ActivityCancelled": 1, "WorkflowCancelled": 1,
			} {
				if counts[kind] != want {
					t.Errorf("history has %d %s, want %d (all: %v)", counts[kind], kind, want, counts)
				}
			}
			acknowledged := 0
			if policy == "wait" {
				acknowledged = 1
			}
			if counts["ActivityCancellationAcknowledged"] != acknowledged {
				t.Errorf("history has %d ActivityCancellationAcknowledged, want %d (all: %v)",
					counts["ActivityCancellationAcknowledged"], acknowledged, counts)
			}
		})
	}

	t.Run("local activities in a Parallel group", func(t *testing.T) {
		handle := start("parallel")
		if got, err := handle.Result(ctx); err != nil || got != "hello one, hello flaky-two, remote three" {
			t.Fatalf("result = %q, %v", got, err)
		}
		counts := countKinds(exportPrepared(ctx, t, server, handle, "parallel"))
		if counts["ActivityScheduled"] != 3 || counts["ActivityRetryScheduled"] != 1 || counts["ActivityCompleted"] != 3 {
			t.Errorf("history = %v", counts)
		}
	})
}
