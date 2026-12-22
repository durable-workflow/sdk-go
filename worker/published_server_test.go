package worker_test

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"sync/atomic"
	"testing"
	"time"

	durableworkflow "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/client"
	"go.durable-workflow.com/sdk/worker"
	"go.durable-workflow.com/sdk/workflow"
)

// TestPublishedServerRunsLocalActivities runs local activities of every form
// against the published Docker image. The CLI's development server is no
// substitute: it can leave out capabilities that the image advertises, and
// with them the requests a worker sends in production.
func TestPublishedServerRunsLocalActivities(t *testing.T) {
	endpoint, token := os.Getenv("DW_TEST_SERVER_URL"), os.Getenv("DW_TEST_SERVER_TOKEN")
	if endpoint == "" {
		t.Skip("set DW_TEST_SERVER_URL and DW_TEST_SERVER_TOKEN to run against a published Server image")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	requireTurnHistory(t, ctx, endpoint, token)

	type call struct {
		Form string `json:"form"`
	}
	queue := "fixture.published-local-" + rand.Text()
	flow := durableworkflow.Workflow[call, string](queue)
	quick := durableworkflow.Activity[call, string](queue + ".quick")
	flaky := durableworkflow.Activity[call, string](queue + ".flaky")
	slow := durableworkflow.Activity[call, string](queue + ".slow")
	var quickCalls, flakyCalls, slowCalls atomic.Int32
	var registry worker.Registry
	register := func(ref durableworkflow.ActivityRef[call, string], run func(context.Context) (string, error)) {
		t.Helper()
		if err := worker.RegisterActivity(&registry, ref, func(ctx context.Context, _ call) (string, error) { return run(ctx) }); err != nil {
			t.Fatal(err)
		}
	}
	register(quick, func(context.Context) (string, error) { quickCalls.Add(1); return "quick", nil })
	register(flaky, func(ctx context.Context) (string, error) {
		flakyCalls.Add(1)
		if info, ok := worker.ActivityInfoFromContext(ctx); !ok || info.AttemptNumber == 1 {
			return "", errors.New("the first attempt fails")
		}
		return "flaky", nil
	})
	register(slow, func(ctx context.Context) (string, error) {
		slowCalls.Add(1)
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		case <-time.After(13 * time.Second):
			return "slow", nil
		}
	})
	retry := workflow.LocalActivityOptions{
		StartToCloseTimeout: 30 * time.Second,
		RetryPolicy:         &workflow.ActivityRetryPolicy{MaxAttempts: 2, Backoff: []time.Duration{time.Second}},
	}
	if err := worker.RegisterWorkflow(&registry, flow, func(ctx workflow.Context, in call) (string, error) {
		one := func(ctx workflow.Context) (string, error) {
			switch in.Form {
			case "retry", "scope-retry":
				return workflow.CallLocalActivityWithOptions(ctx, flaky, in, retry)
			case "slow":
				return workflow.CallLocalActivity(ctx, slow, in)
			}
			return workflow.CallLocalActivity(ctx, quick, in)
		}
		var got string
		var err error
		switch in.Form {
		case "scope", "scope-retry":
			err = workflow.WithCancellationScope(ctx, workflow.CancellationScopeOptions{},
				func(ctx workflow.Context, _ *workflow.CancellationScope) error {
					got, err = one(ctx)
					return err
				})
		case "parallel":
			var both []string
			if both, err = workflow.Parallel(ctx, one, one); err == nil {
				got = both[0] + " " + both[1]
			}
		default:
			got, err = one(ctx)
		}
		if err != nil {
			return "", err
		}
		// The timer ends the task, so the next one replays the local activity.
		return got, workflow.Sleep(ctx, time.Second)
	}); err != nil {
		t.Fatal(err)
	}
	running := worker.New(&registry, worker.Config{
		Endpoint: endpoint, Token: token, TaskQueue: queue, WorkerID: queue, LocalActivities: true, MaxConcurrentWorkflowTasks: 6,
	})
	stopped := make(chan error, 1)
	workerCtx, stopWorker := context.WithCancel(context.Background())
	go func() { stopped <- running.Run(workerCtx) }()
	t.Cleanup(func() {
		stopWorker()
		if err := <-stopped; err != nil && !errors.Is(err, context.Canceled) {
			t.Errorf("worker: %v", err)
		}
	})
	sdk, err := client.New(client.Config{Endpoint: endpoint, Token: token})
	if err != nil {
		t.Fatal(err)
	}
	t.Run("forms", func(t *testing.T) {
		for form, want := range map[string]string{
			"plain": "quick", "retry": "flaky", "slow": "slow", "scope": "quick", "scope-retry": "flaky", "parallel": "quick quick",
		} {
			t.Run(form, func(t *testing.T) {
				t.Parallel()
				handle, err := client.Start(ctx, sdk, flow, client.StartOptions{WorkflowID: queue + "-" + form, TaskQueue: queue}, call{Form: form})
				if err != nil {
					t.Fatal(err)
				}
				if got, err := handle.Result(ctx); err != nil || got != want {
					t.Fatalf("result = %q, %v; want %q", got, err, want)
				}
			})
		}
	})
	if quickCalls.Load() != 4 || flakyCalls.Load() != 4 || slowCalls.Load() != 1 {
		t.Errorf("ran quick %d, flaky %d and slow %d times, want 4, 4 and 1", quickCalls.Load(), flakyCalls.Load(), slowCalls.Load())
	}
}

// requireTurnHistory fails unless the Server offers worker protocol 1.24, as
// the published image does with its default settings.
func requireTurnHistory(t *testing.T, ctx context.Context, endpoint, token string) {
	t.Helper()
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint+"/api/cluster/info", nil)
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Authorization", "Bearer "+token)
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = response.Body.Close() }()
	var info struct {
		Worker struct {
			Capabilities struct {
				Turns struct {
					Supported bool `json:"supported"`
				} `json:"workflow_task_turns"`
			} `json:"server_capabilities"`
		} `json:"worker_protocol"`
	}
	if err := json.NewDecoder(response.Body).Decode(&info); err != nil || !info.Worker.Capabilities.Turns.Supported {
		t.Fatalf("the Server doesn't advertise workflow_task_turns (HTTP %d, %v)", response.StatusCode, err)
	}
}
