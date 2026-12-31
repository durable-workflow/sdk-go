package workflowtest

import (
	"context"
	"errors"
	"testing"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/client"
	"go.durable-workflow.com/sdk/worker"
	"go.durable-workflow.com/sdk/workflow"
)

type budgetLoop struct {
	Ticks int `json:"ticks"`
	Runs  int `json:"runs"`
}

// A loop continues as new when the pinned dev server recommends it, and
// replay returns the recorded readings (sdk-go#449). The dev server's event
// threshold is lowered to 12 for the test.
func TestPublishedDevServerRecommendsContinueAsNew(t *testing.T) {
	t.Setenv("DW_V2_CONTINUE_AS_NEW_EVENT_THRESHOLD", "12")
	server, sdk, ctx := requireDevServer(t)
	const queue = "fixture.dev-server-budget"
	flow := dw.Workflow[budgetLoop, string](queue)
	tick := dw.Activity[budgetLoop, string](queue + ".tick")
	var registry worker.Registry
	if err := worker.RegisterWorkflow(&registry, flow, func(ctx workflow.Context, in budgetLoop) (string, error) {
		for {
			budget, err := workflow.GetHistoryBudget(ctx)
			if err != nil {
				return "", err
			}
			if budget.ContinueAsNewRecommended {
				if budget.Pressure != workflow.HistoryBudgetContinueAsNew || len(budget.PressureDimensions) != 1 ||
					budget.PressureDimensions[0] != workflow.HistoryBudgetEventCount || budget.EventCount < 12 {
					return "", &dw.ApplicationError{Type: "UnexpectedBudget", Message: "the recommendation has unexpected figures", NonRetryable: true}
				}
				return "", workflow.ContinueAsNew(ctx, budgetLoop{Ticks: in.Ticks, Runs: in.Runs + 1})
			}
			if in.Runs == 1 {
				if budget.Pressure != workflow.HistoryBudgetOK || budget.SizeBytes <= 0 {
					return "", &dw.ApplicationError{Type: "UnexpectedBudget", Message: "the successor's budget is not ok", NonRetryable: true}
				}
				return "done", nil
			}
			if _, err := workflow.CallActivity(ctx, tick, in); err != nil {
				return "", err
			}
			in.Ticks++
		}
	}); err != nil {
		t.Fatal(err)
	}
	if err := worker.RegisterActivity(&registry, tick, func(context.Context, budgetLoop) (string, error) { return "tick", nil }); err != nil {
		t.Fatal(err)
	}
	runRegisteredWorker(t, server, &registry, queue)
	handle, err := client.Start(ctx, sdk, flow, client.StartOptions{WorkflowID: "budget-1", TaskQueue: queue}, budgetLoop{})
	if err != nil {
		t.Fatal(err)
	}
	first := handle.RunID
	var failure *client.Error
	if _, err := handle.Result(ctx); !errors.As(err, &failure) || failure.Code != "continued_as_new" {
		t.Fatalf("first run result = %v, want continued_as_new", err)
	}
	latest, err := client.SelectWorkflow[string](ctx, sdk, handle.WorkflowID)
	if err != nil || latest.RunID == first {
		t.Fatalf("select the successor = %+v, %v", latest, err)
	}
	if result, err := latest.Result(ctx); err != nil || result != "done" {
		t.Fatalf("successor result = %q, %v", result, err)
	}
	original := exportRun(ctx, t, server, handle.WorkflowID, first)
	successor := exportRun(ctx, t, server, handle.WorkflowID, latest.RunID)
	if len(historyEvents(t, original, "SideEffectRecorded")) < 4 || len(historyEvents(t, successor, "SideEffectRecorded")) != 1 {
		t.Fatal("the runs did not record their history budget readings")
	}
	keepExport(t, "budget", original)
	keepExport(t, "budget-successor", successor)
	if err := worker.ReplayExport(ctx, &registry, successor); err != nil {
		t.Fatalf("replay the successor: %v", err)
	}
	if err := worker.ReplayContinuation(ctx, &registry, original, successor); err != nil {
		t.Fatalf("replay the continuation: %v", err)
	}
}
