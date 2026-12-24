package workflowtest

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/client"
	"go.durable-workflow.com/sdk/worker"
	"go.durable-workflow.com/sdk/workflow"
)

// Parallel groups take the propagate, cancel_remaining and settle failure
// policies on the pinned dev server, and each export replays (sdk-go#452).
func TestPublishedDevServerAppliesParallelFailurePolicies(t *testing.T) {
	server, sdk, ctx := requireDevServer(t)
	const queue = "fixture.dev-server-parallel-policy"
	flow := dw.Workflow[note, string](queue)
	work := dw.Activity[note, string](queue + ".work")
	call := func(text string) func(workflow.Context) (string, error) {
		return func(ctx workflow.Context) (string, error) {
			return workflow.CallActivityWithOptions(ctx, work, note{Text: text}, oneAttempt)
		}
	}
	sleep := func(duration time.Duration) func(workflow.Context) (string, error) {
		return func(ctx workflow.Context) (string, error) { return "slept", workflow.Sleep(ctx, duration) }
	}
	describe := func(outcomes []workflow.ParallelOutcome[string]) string {
		var parts []string
		for _, outcome := range outcomes {
			if outcome.Err != nil {
				parts = append(parts, "failed")
			} else {
				parts = append(parts, outcome.Value)
			}
		}
		return strings.Join(parts, ",")
	}
	var registry worker.Registry
	if err := worker.RegisterWorkflow(&registry, flow, func(ctx workflow.Context, mode note) (string, error) {
		switch mode.Text {
		case "propagate":
			results, err := workflow.ParallelWithOptions(ctx, workflow.ParallelOptions{FailurePolicy: workflow.ParallelPropagate}, call("ok"), call("ok"))
			return strings.Join(results, ","), err
		case "legacy-mixed":
			_, err := workflow.Parallel(ctx, call("fail"), sleep(time.Hour))
			var failed *dw.ActivityError
			if !errors.As(err, &failed) {
				return "", fmt.Errorf("legacy group returned %v", err)
			}
			return "first failure", nil
		case "cancel":
			_, err := workflow.ParallelWithOptions(ctx, workflow.ParallelOptions{FailurePolicy: workflow.ParallelCancelRemaining},
				call("slow"), call("fail"), sleep(time.Hour))
			var failed *dw.ActivityError
			if !errors.As(err, &failed) {
				return "", fmt.Errorf("cancel_remaining returned %v", err)
			}
			return "first failure", nil
		case "settle":
			outcomes, err := workflow.ParallelSettled(ctx, call("fail"), sleep(2*time.Second), call("ok"),
				func(ctx workflow.Context) (string, error) {
					results, err := workflow.Parallel(ctx, call("ok"), call("fail"))
					return strings.Join(results, ","), err
				})
			return describe(outcomes), err
		case "settle-futures":
			failing, err := workflow.PrepareActivityWithOptions(work, note{Text: "fail"}, oneAttempt)
			if err != nil {
				return "", err
			}
			passing, err := workflow.PrepareActivityWithOptions(work, note{Text: "ok"}, oneAttempt)
			if err != nil {
				return "", err
			}
			outcomes, err := workflow.AllSettled(ctx, failing, passing, failing)
			if err != nil {
				return "", err
			}
			if _, again := failing.Get(ctx); again == nil {
				return "", errors.New("a settled future lost its failure")
			}
			return describe(outcomes), nil
		}
		return "", errors.New("unknown mode")
	}); err != nil {
		t.Fatal(err)
	}
	if err := worker.RegisterActivity(&registry, work, func(ctx context.Context, in note) (string, error) {
		switch in.Text {
		case "fail":
			time.Sleep(time.Second)
			return "", errors.New("member failed")
		case "slow":
			for range 60 {
				if err := worker.RecordActivityHeartbeat(ctx, worker.ActivityProgress{Message: "waiting"}); err != nil {
					return "", err
				}
				select {
				case <-ctx.Done():
					return "", context.Cause(ctx)
				case <-time.After(500 * time.Millisecond):
				}
			}
			return "", errors.New("the slow member wasn't cancelled")
		}
		return in.Text, nil
	}); err != nil {
		t.Fatal(err)
	}
	runRegisteredWorker(t, server, &registry, queue)
	want := map[string]string{
		"legacy-mixed": "first failure", "propagate": "ok,ok", "cancel": "first failure", "settle": "failed,slept,ok,failed", "settle-futures": "failed,ok,failed",
	}
	for _, mode := range []string{"legacy-mixed", "propagate", "cancel", "settle", "settle-futures"} {
		handle, err := client.Start(ctx, sdk, flow, client.StartOptions{WorkflowID: "parallel-policy-" + mode, TaskQueue: queue}, note{Text: mode})
		if err != nil {
			t.Fatal(err)
		}
		waitCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
		result, err := handle.Result(waitCtx)
		cancel()
		export := exportRun(ctx, t, server, handle.WorkflowID, handle.RunID)
		if err != nil || result != want[mode] {
			keepExport(t, "unfinished-parallel-policy-"+mode, export)
			t.Fatalf("%s = %q, %v", mode, result, err)
		}
		keepExport(t, "parallel-policy-"+mode, export)
		if mode == "cancel" && (len(historyEvents(t, export, "ActivityCancelled")) != 1 || len(historyEvents(t, export, "TimerCancelled")) != 1) {
			t.Fatalf("cancel_remaining history lacks the sibling cancellations")
		}
		if err := worker.ReplayExport(ctx, &registry, export); err != nil {
			t.Errorf("replay the %s group: %v", mode, err)
		}
	}
}
