package worker

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/workflow"
)

// The time that is left until a deadline can be 0, a fraction or negative.
// TestRecordHistories records the forms without a race.
var (
	zeroTimersFlow = dw.Workflow[aroundStep, string]("zero-timers")
	zeroTimersStep = dw.Activity[aroundStep, string]("step")
)

func zeroTimersWorkflow(ctx workflow.Context, in aroundStep) (string, error) {
	if in.What == "odd" {
		return oddDurationsWorkflow(ctx)
	}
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

func oddDurationsWorkflow(ctx workflow.Context) (string, error) {
	var took []time.Duration
	for _, odd := range []time.Duration{1500 * time.Millisecond, -300 * time.Millisecond, -2500 * time.Millisecond} {
		start := ctx.Now()
		if err := workflow.Sleep(ctx, odd); err != nil {
			return "", err
		}
		slept := ctx.Now()
		never := workflow.ConditionOptions{Key: "never", Revision: "v1", Timeout: odd}
		if met, err := workflow.AwaitCondition(ctx, never, func() bool { return false }); err != nil || met {
			return "met", err
		}
		took = append(took, slept.Sub(start).Truncate(time.Second), ctx.Now().Sub(slept).Truncate(time.Second))
	}
	// A condition without time decides its race, and the other member never starts.
	child, err := workflow.PrepareChildWorkflow(zeroTimersFlow, aroundStep{"race"})
	if err != nil {
		return "", err
	}
	for _, member := range []workflow.Awaitable{workflow.PrepareTimer(time.Hour), child} {
		start := ctx.Now()
		never, err := workflow.PrepareCondition(workflow.ConditionOptions{Key: "never", Revision: "v1", Timeout: -time.Second}, func() bool { return false })
		if err != nil {
			return "", err
		}
		race, err := workflow.Select(ctx, member, never)
		if err != nil || race.Index() != 1 {
			return "the wrong winner", err
		}
		if met, err := never.Get(ctx); err != nil || met {
			return "met", err
		}
		took = append(took, ctx.Now().Sub(start).Truncate(time.Second))
	}
	return fmt.Sprint(took), nil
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

func TestOddDurationsTakeWholeSeconds(t *testing.T) {
	start := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
	run, err := RunWorkflowInProcess(t.Context(), zeroTimersRegistry(t), zeroTimersFlow, aroundStep{"odd"}, start)
	if want := "[2s 2s 0s 0s 0s 0s 0s 0s]"; err != nil || run.Result != want {
		t.Errorf("%q, %v", run.Result, err)
	}
}

func TestTimersOfAnyDurationReplay(t *testing.T) {
	for _, name := range []string{"zero-timers", "odd-durations"} {
		if err := ReplayExport(t.Context(), zeroTimersRegistry(t), recordedExport(t, name)); err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
}
