package worker_test

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/client"
	"go.durable-workflow.com/sdk/worker"
	"go.durable-workflow.com/sdk/workflow"
)

// The Server refuses a signal that the worker doesn't declare, so a wait for
// it would never end (durable-workflow/.github#986).
func TestAWaitForAnUndeclaredSignalFailsTheTask(t *testing.T) {
	inScope := func(options workflow.CancellationScopeOptions, wait func(workflow.Context) error) func(workflow.Context) error {
		return func(ctx workflow.Context) error {
			return workflow.WithCancellationScope(ctx, options, func(ctx workflow.Context, _ *workflow.CancellationScope) error { return wait(ctx) })
		}
	}
	await := func(ctx workflow.Context) error {
		_, err := workflow.AwaitSignal(ctx, stepDecision)
		return err
	}
	race := func(other func() (workflow.Awaitable, error)) func(workflow.Context) error {
		return func(ctx workflow.Context) error {
			decision, err := workflow.PrepareSignal(stepDecision)
			if err != nil {
				return err
			}
			member, err := other()
			if err != nil {
				return err
			}
			_, err = workflow.Select(ctx, member, decision)
			return err
		}
	}
	for name, wait := range map[string]func(workflow.Context) error{
		"await": await,
		"prepared": func(ctx workflow.Context) error {
			decision, err := workflow.PrepareSignal(stepDecision)
			if err != nil {
				return err
			}
			_, err = decision.Get(ctx)
			return err
		},
		"scope":   inScope(workflow.CancellationScopeOptions{}, await),
		"shield":  inScope(workflow.CancellationScopeOptions{Shielded: true}, await),
		"child":   race(func() (workflow.Awaitable, error) { return workflow.PrepareChildWorkflow(stepChild, number{1}) }),
		"signals": race(func() (workflow.Awaitable, error) { return workflow.PrepareSignal(stepOther) }),
		"after a local activity": func(ctx workflow.Context) error {
			if _, err := workflow.CallLocalActivity(ctx, stepActivity, number{1}); err != nil {
				return err
			}
			return await(ctx)
		},
		"unchecked": func(ctx workflow.Context) error { _ = await(ctx); return nil },
	} {
		t.Run(name, func(t *testing.T) {
			wentOn := false
			run, _, err := runStepsWith(t, func(ctx workflow.Context, _ number) (string, error) {
				if _, err := workflow.CallActivity(ctx, stepActivity, number{1}); err != nil {
					return "", err
				}
				// A workflow that handles the error can't go on with it.
				failed := wait(ctx)
				_, err := workflow.CallActivity(ctx, stepFlaky, number{1})
				return "went on", errors.Join(failed, err)
			}, func(registry *worker.Registry) error {
				return errors.Join(declareSignal(registry, stepOther), worker.RegisterActivity(registry, stepFlaky, func(context.Context, number) (int, error) {
					wentOn = true
					return 0, nil
				}))
			})
			if err == nil || !strings.Contains(err.Error(), `"decision"`) || !strings.Contains(err.Error(), "worker.RegisterSignal") {
				t.Fatalf("got %q, %v", run.Result, err)
			}
			if wentOn {
				t.Fatal("the workflow went on after the refused wait")
			}
		})
	}
}

// A condition uses up the signals that a handler got, and none that is only declared.
func TestASignalWithoutAHandlerWaitsForAwaitSignal(t *testing.T) {
	run, _, err := runStepsWith(t, func(ctx workflow.Context, _ number) (string, error) {
		if err := workflow.Sleep(ctx, time.Hour); err != nil {
			return "", err
		}
		if _, err := workflow.AwaitCondition(ctx, workflow.ConditionOptions{Key: "a", Revision: "1", Timeout: time.Hour}, func() bool { return false }); err != nil {
			return "", err
		}
		early, err := workflow.AwaitSignal(ctx, stepDecision)
		if err != nil {
			return "", err
		}
		during, err := workflow.AwaitSignal(ctx, stepDecision)
		return early.Text + during.Text, err
	}, func(registry *worker.Registry) error {
		return worker.RegisterSignal(registry, stepFlow, stepDecision, nil)
	}, worker.InProcessSignal(stepDecision, word{"yes "}, time.Minute), worker.InProcessSignal(stepDecision, word{"again"}, 90*time.Minute))
	wantResult(t, run, err, "yes again")
}

// The run goes on once a worker that declares the signal takes over.
func TestPublishedServerFailsAWaitForAnUndeclaredSignal(t *testing.T) {
	endpoint, token := os.Getenv("DW_TEST_SERVER_URL"), os.Getenv("DW_TEST_SERVER_TOKEN")
	if endpoint == "" {
		t.Skip("set DW_TEST_SERVER_URL and DW_TEST_SERVER_TOKEN to run against a published Server image")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	sdk, err := client.New(client.Config{Endpoint: endpoint, Token: token})
	if err != nil {
		t.Fatal(err)
	}
	queue := "undeclared-" + strings.ToLower(rand.Text())
	flow, release, charge := dw.Workflow[number, string](queue), dw.Signal[word]("release"), dw.Activity[number, int]("charge")
	var logged lockedBuffer
	var charged atomic.Int32
	start := func(declared bool) func() {
		var registry worker.Registry
		err := worker.RegisterWorkflow(&registry, flow, func(ctx workflow.Context, _ number) (string, error) {
			if _, err := workflow.CallLocalActivity(ctx, charge, number{1}); err != nil {
				return "", err
			}
			got, err := workflow.AwaitSignal(ctx, release)
			return got.Text, err
		})
		err = errors.Join(err, worker.RegisterActivity(&registry, charge, func(context.Context, number) (int, error) { return int(charged.Add(1)), nil }))
		if declared {
			err = errors.Join(err, worker.RegisterSignal(&registry, flow, release, func(workflow.Context, word) error { return nil }))
		}
		if err != nil {
			t.Fatal(err)
		}
		id := queue + "-" + rand.Text()
		running := worker.New(&registry, worker.Config{Endpoint: endpoint, Token: token, TaskQueue: queue, WorkerID: id,
			Logger: slog.New(slog.NewTextHandler(&logged, nil))})
		workerCtx, stop := context.WithCancel(context.Background())
		stopped := make(chan struct{})
		go func() { defer close(stopped); _ = running.Run(workerCtx) }()
		for ; ctx.Err() == nil; time.Sleep(50 * time.Millisecond) {
			if _, err := sdk.DescribeWorker(ctx, id); err == nil {
				break
			}
		}
		return func() { stop(); <-stopped }
	}
	stop := start(false)
	run, err := client.Start(ctx, sdk, flow, client.StartOptions{WorkflowID: queue, TaskQueue: queue}, number{1})
	if err != nil {
		t.Fatal(err)
	}
	for reported := ""; !strings.Contains(reported, `the signal \"release\"`) || !strings.Contains(reported, "worker.RegisterSignal"); time.Sleep(50 * time.Millisecond) {
		if ctx.Err() != nil {
			t.Fatalf("the failed task never named the signal: %s\n%s", reported, logged.String())
		}
		request, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint+"/api/workflows/"+queue+"/debug", nil)
		if err != nil {
			t.Fatal(err)
		}
		request.Header.Set("Authorization", "Bearer "+token)
		request.Header.Set("X-Namespace", "default")
		request.Header.Set("X-Durable-Workflow-Control-Plane-Version", "2")
		response, err := http.DefaultClient.Do(request)
		if err != nil {
			t.Fatal(err)
		}
		var debug json.RawMessage
		err = json.NewDecoder(response.Body).Decode(&debug)
		response.Body.Close()
		if err != nil {
			t.Fatal(err)
		}
		reported = string(debug)
	}
	// Let the failed task come again: it may not run the step before it again.
	time.Sleep(5 * time.Second)
	stop()
	defer start(true)()
	for waiting := false; !waiting; time.Sleep(50 * time.Millisecond) {
		for event, err := range run.HistoryEvents(ctx, client.HistoryOptions{}) {
			if err != nil {
				t.Fatalf("%v\n%s", err, logged.String())
			}
			waiting = waiting || event.EventType == "SignalWaitOpened"
		}
	}
	if err := client.Signal(ctx, run, release, word{Text: "released"}); err != nil {
		t.Fatalf("%v\n%s", err, logged.String())
	}
	if result, err := run.Result(ctx); err != nil || result != "released" {
		t.Fatalf("the run ended with %q, %v\n%s", result, err, logged.String())
	}
	if charged.Load() != 1 {
		t.Fatalf("the local activity before the wait ran %d times", charged.Load())
	}
}
