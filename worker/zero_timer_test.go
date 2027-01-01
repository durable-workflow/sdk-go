package worker

import (
	"context"
	"errors"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/workflow"
)

// A duration that comes from data can be 0. TestRecordHistories records the
// form without a race.
var (
	zeroTimersFlow = dw.Workflow[aroundStep, string]("zero-timers")
	zeroTimersStep = dw.Activity[aroundStep, string]("step")
)

func zeroTimersWorkflow(ctx workflow.Context, in aroundStep) (string, error) {
	if err := workflow.Sleep(ctx, 0); err != nil {
		return "", err
	}
	if in.What == "race" {
		never, err := workflow.PrepareCondition(workflow.ConditionOptions{Key: "never", Revision: "v1"}, func() bool { return false })
		if err != nil {
			return "", err
		}
		race, err := workflow.Select(ctx, workflow.PrepareTimer(0), never)
		if err != nil {
			return "", err
		}
		return []string{"at once", "late"}[race.Index()], nil
	}
	_, err := workflow.Parallel(ctx,
		func(ctx workflow.Context) (string, error) { return "", workflow.Sleep(ctx, 0) },
		func(ctx workflow.Context) (string, error) { return workflow.CallActivity(ctx, zeroTimersStep, in) })
	return "at once", err
}

func zeroTimersRegistry(t *testing.T) *Registry {
	t.Helper()
	var registry Registry
	if err := errors.Join(
		RegisterWorkflow(&registry, zeroTimersFlow, zeroTimersWorkflow),
		RegisterActivity(&registry, zeroTimersStep, func(context.Context, aroundStep) (string, error) { return "", nil }),
	); err != nil {
		t.Fatal(err)
	}
	return &registry
}

func TestTimersOfZeroSecondsFireAtOnce(t *testing.T) {
	start := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
	for _, form := range []string{"group", "race"} {
		run, err := RunWorkflowInProcess(t.Context(), zeroTimersRegistry(t), zeroTimersFlow, aroundStep{form}, start)
		if err != nil || run.Result != "at once" {
			t.Errorf("%s: %q, %v", form, run.Result, err)
		}
	}
}

func TestTimersOfZeroSecondsReplay(t *testing.T) {
	if err := ReplayExport(t.Context(), zeroTimersRegistry(t), recordedExport(t, "zero-timers")); err != nil {
		t.Fatal(err)
	}
}
