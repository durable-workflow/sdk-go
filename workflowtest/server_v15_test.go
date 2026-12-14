package workflowtest

import (
	"context"
	"errors"
	"fmt"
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

func requireDevServer(t *testing.T) (*DevServer, *client.Client, context.Context) {
	t.Helper()
	if os.Getenv("DW_TEST_DEV_SERVER") != "1" {
		t.Skip("set DW_TEST_DEV_SERVER=1 to run the pinned native dev server")
	}
	server := StartDevServer(t)
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	t.Cleanup(cancel)
	sdk, err := client.New(client.Config{Endpoint: server.Endpoint(), Token: server.Token()})
	if err != nil {
		t.Fatal(err)
	}
	return server, sdk, ctx
}

type item struct {
	Name string `json:"name"`
}

var oneAttempt = workflow.ActivityOptions{
	StartToCloseTimeout: 30 * time.Second,
	RetryPolicy:         &workflow.ActivityRetryPolicy{MaxAttempts: 1},
}

// A saga on the pinned dev server compensates completed steps in reverse
// order after a later step fails (SDK v1.2.0).
func TestPublishedDevServerCompensatesSaga(t *testing.T) {
	server, sdk, ctx := requireDevServer(t)
	const queue = "fixture.dev-server-saga"
	flow := dw.Workflow[item, string](queue)
	step := dw.Activity[item, string](queue + ".step")
	undo := dw.Activity[item, string](queue + ".undo")
	var undone []string
	var registry worker.Registry
	if err := worker.RegisterActivity(&registry, step, func(_ context.Context, in item) (string, error) {
		if in.Name == "ship" {
			return "", &dw.ApplicationError{Type: "OutOfStock", Message: "no stock", NonRetryable: true}
		}
		return in.Name + " done", nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := worker.RegisterActivity(&registry, undo, func(_ context.Context, in item) (string, error) {
		undone = append(undone, in.Name)
		return "undid " + in.Name, nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := worker.RegisterWorkflow(&registry, flow, func(ctx workflow.Context, _ item) (string, error) {
		saga := workflow.NewSaga(workflow.SagaOptions{})
		for _, name := range []string{"reserve", "charge", "ship"} {
			if _, err := workflow.CallActivityWithOptions(ctx, step, item{Name: name}, oneAttempt); err != nil {
				return "", saga.Compensate(ctx, err)
			}
			saga.AddCompensation(name, func(ctx workflow.Context) error {
				_, err := workflow.CallActivity(ctx, undo, item{Name: name})
				return err
			})
		}
		return "shipped", nil
	}); err != nil {
		t.Fatal(err)
	}
	runWorker(t, server, &registry, queue)
	handle, err := client.Start(ctx, sdk, flow, client.StartOptions{WorkflowID: queue, TaskQueue: queue}, item{Name: "order"})
	if err != nil {
		t.Fatal(err)
	}
	var closed *client.Error
	if _, err := handle.Result(ctx); !errors.As(err, &closed) || closed.Code != "failed" {
		t.Fatalf("saga result error = %v, want a failed run", err)
	}
	if got := strings.Join(undone, ","); got != "charge,reserve" {
		t.Fatalf("compensations ran %q, want charge,reserve", got)
	}
}

// The pinned dev server redrives a failed run. The successor reuses the
// completed activity and runs the failed one again (SDK v1.5.0).
func TestPublishedDevServerRedrivesFailedRun(t *testing.T) {
	server, sdk, ctx := requireDevServer(t)
	const queue = "fixture.dev-server-redrive"
	flow := dw.Workflow[item, string](queue)
	reserve := dw.Activity[item, string](queue + ".reserve")
	charge := dw.Activity[item, string](queue + ".charge")
	var reserved atomic.Int32
	var fixed atomic.Bool
	var registry worker.Registry
	if err := worker.RegisterActivity(&registry, reserve, func(_ context.Context, in item) (string, error) {
		reserved.Add(1)
		return "reserved " + in.Name, nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := worker.RegisterActivity(&registry, charge, func(_ context.Context, in item) (string, error) {
		if !fixed.Load() {
			return "", &dw.ApplicationError{Type: "CardDeclined", Message: "declined", NonRetryable: true}
		}
		return "charged " + in.Name, nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := worker.RegisterWorkflowWithOptions(&registry, flow, func(ctx workflow.Context, id item) (string, error) {
		first, err := workflow.CallActivityWithOptions(ctx, reserve, id, oneAttempt)
		if err != nil {
			return "", err
		}
		second, err := workflow.CallActivityWithOptions(ctx, charge, id, oneAttempt)
		if err != nil {
			return "", err
		}
		return first + ", " + second, nil
	}, worker.WorkflowRegistrationOptions{Revision: "orders-1"}); err != nil {
		t.Fatal(err)
	}
	// Native records the definition fingerprint when the run starts, so the
	// worker must have registered first. A completed probe run proves it.
	probe := dw.Workflow[item, string](queue + ".probe")
	if err := worker.RegisterWorkflow(&registry, probe, func(workflow.Context, item) (string, error) { return "ready", nil }); err != nil {
		t.Fatal(err)
	}
	runWorker(t, server, &registry, queue)
	ready, err := client.Start(ctx, sdk, probe, client.StartOptions{WorkflowID: queue + ".probe", TaskQueue: queue}, item{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ready.Result(ctx); err != nil {
		t.Fatal(err)
	}
	handle, err := client.Start(ctx, sdk, flow, client.StartOptions{WorkflowID: queue, TaskQueue: queue}, item{Name: "o1"})
	if err != nil {
		t.Fatal(err)
	}
	var closed *client.Error
	if _, err := handle.Result(ctx); !errors.As(err, &closed) || closed.Code != "failed" {
		t.Fatalf("source result error = %v, want a failed run", err)
	}
	fixed.Store(true)
	next, receipt, err := handle.Redrive(ctx, client.RedriveOptions{RequestID: "after-fix"})
	if err != nil {
		t.Fatal(err)
	}
	if next.RunID == handle.RunID || receipt.SourceRunID != handle.RunID || receipt.ResumeStepSequence != 2 {
		t.Fatalf("redrive = %s, %+v", next.RunID, receipt)
	}
	got, err := next.Result(ctx)
	if err != nil || got != "reserved o1, charged o1" || reserved.Load() != 1 {
		t.Fatalf("successor = %q, %v after %d reservations", got, err, reserved.Load())
	}
	again, _, err := handle.Redrive(ctx, client.RedriveOptions{RequestID: "after-fix"})
	if err != nil || again.RunID != next.RunID {
		t.Fatalf("repeated redrive = %v, %v; want %s", again, err, next.RunID)
	}
	export, err := server.ExportHistory(ctx, next.WorkflowID, next.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if err := worker.ReplayExport(ctx, &registry, export); err != nil {
		t.Fatalf("successor replay: %v", err)
	}
}

// The pinned dev server cancels every open member of a parallel group and
// of a selection, and the group returns the cancellation (SDK v1.5.0).
func TestPublishedDevServerCancelsParallelGroups(t *testing.T) {
	server, sdk, ctx := requireDevServer(t)
	const queue = "fixture.dev-server-group-cancel"
	parallel := dw.Workflow[dw.Unit, string](queue + ".parallel")
	selection := dw.Workflow[dw.Unit, string](queue + ".select")
	cleanup := dw.Activity[dw.Unit, string](queue + ".cleanup")
	var cleaned atomic.Int32
	var registry worker.Registry
	if err := worker.RegisterActivity(&registry, cleanup, func(context.Context, dw.Unit) (string, error) {
		cleaned.Add(1)
		return "cleaned", nil
	}); err != nil {
		t.Fatal(err)
	}
	finish := func(ctx workflow.Context, err error) (string, error) {
		var cancelled *workflow.CancellationError
		if !errors.As(err, &cancelled) {
			return "", fmt.Errorf("group returned %v, want a cancellation", err)
		}
		if _, err := workflow.CallActivity(ctx, cleanup, dw.Unit{}); err != nil {
			return "", err
		}
		return "", err
	}
	sleep := func(d time.Duration) func(workflow.Context) (string, error) {
		return func(ctx workflow.Context) (string, error) { return "", workflow.Sleep(ctx, d) }
	}
	if err := worker.RegisterWorkflow(&registry, parallel, func(ctx workflow.Context, _ dw.Unit) (string, error) {
		_, err := workflow.Parallel(ctx, sleep(time.Hour), sleep(2*time.Hour))
		return finish(ctx, err)
	}); err != nil {
		t.Fatal(err)
	}
	if err := worker.RegisterWorkflow(&registry, selection, func(ctx workflow.Context, _ dw.Unit) (string, error) {
		// The activity's queue has no worker, so the selection stays open.
		activity, err := workflow.PrepareActivityWithOptions(cleanup, dw.Unit{}, workflow.ActivityOptions{TaskQueue: queue + ".unserved"})
		if err != nil {
			return "", err
		}
		_, err = workflow.Select(ctx, activity, workflow.PrepareTimer(time.Hour))
		return finish(ctx, err)
	}); err != nil {
		t.Fatal(err)
	}
	runWorker(t, server, &registry, queue)
	for _, flow := range []dw.WorkflowRef[dw.Unit, string]{parallel, selection} {
		t.Run(flow.Name(), func(t *testing.T) {
			handle, err := client.Start(ctx, sdk, flow, client.StartOptions{WorkflowID: flow.Name(), TaskQueue: queue}, dw.Unit{})
			if err != nil {
				t.Fatal(err)
			}
			waitForStatus(ctx, t, handle, dw.RunStatusWaiting)
			if _, err := handle.RequestCancellation(ctx, client.CancellationOptions{Reason: "test"}); err != nil {
				t.Fatal(err)
			}
			var closed *client.Error
			if _, err := handle.Result(ctx); !errors.As(err, &closed) || closed.Code != "cancelled" {
				t.Fatalf("cancelled group result error = %v", err)
			}
			export, err := server.ExportHistory(ctx, handle.WorkflowID, handle.RunID)
			if err != nil {
				t.Fatal(err)
			}
			if !strings.Contains(string(export), `"call_kind":"parallel"`) {
				t.Error("history does not deliver the cancellation at the group")
			}
			if err := worker.ReplayExport(ctx, &registry, export); err != nil {
				t.Fatalf("replay: %v", err)
			}
		})
	}
	if cleaned.Load() != 2 {
		t.Fatalf("cleanup ran %d times, want 2", cleaned.Load())
	}
}

// The pinned dev server reports which runs recorded an old version of a
// change point (SDK v1.5.0, Native workflow_version_usage).
func TestPublishedDevServerReportsVersionUsage(t *testing.T) {
	_, sdk, ctx := requireDevServer(t)
	page, err := sdk.WorkflowVersionUsage(ctx, client.VersionUsageOptions{
		WorkflowType: "fixture.dev-server-version-usage", ChangeID: "pricing", MinVersion: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	if page.Counts.Total != 0 || len(page.Runs) != 0 || page.NextPageToken != "" {
		t.Fatalf("version usage for an unused type = %+v", page)
	}
}
