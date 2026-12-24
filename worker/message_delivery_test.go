package worker

import (
	"context"
	"errors"
	"os"
	"slices"
	"testing"
	"time"

	durableworkflow "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/workflow"
)

// The histories of these tests are exports of real runs. The one of the passed
// wait began with SDK 1.26.1 on Server 3.76.0. testdata/README.md describes them.

type deliveredOrder struct {
	ID string `json:"id"`
}

type deliveredNote struct {
	Text string `json:"text"`
}

func messageDeliveryRegistry(t *testing.T) *Registry {
	t.Helper()
	passed := durableworkflow.Workflow[deliveredOrder, string]("orders.passed-wait")
	decided := durableworkflow.Workflow[deliveredOrder, string]("orders.decided-race")
	lost := durableworkflow.Workflow[deliveredOrder, []string]("orders.lost-wait")
	cancelled := durableworkflow.Workflow[deliveredOrder, string]("orders.cancelled-wait")
	approve := durableworkflow.Signal[deliveredNote]("approve")
	reject := durableworkflow.Signal[deliveredNote]("reject")
	refund := durableworkflow.Activity[deliveredOrder, string]("orders.refund")
	charge := durableworkflow.Activity[deliveredOrder, string]("orders.charge")

	cleanUp := func(ctx workflow.Context, body func(workflow.Context) error, cause error) (string, error) {
		err := workflow.WithCancellationScope(ctx, workflow.CancellationScopeOptions{Shielded: true},
			func(ctx workflow.Context, _ *workflow.CancellationScope) error { return body(ctx) })
		if err != nil {
			return "", err
		}
		return "", cause
	}
	giveBack := func(order deliveredOrder) func(workflow.Context) error {
		return func(ctx workflow.Context) error {
			_, err := workflow.CallActivity(ctx, refund, order)
			return err
		}
	}
	noHandler := func(workflow.Context, deliveredNote) error { return nil }
	echo := func(_ context.Context, order deliveredOrder) (string, error) { return order.ID, nil }
	registry := new(Registry)
	if err := errors.Join(
		RegisterWorkflow(registry, passed, func(ctx workflow.Context, order deliveredOrder) (string, error) {
			if _, err := workflow.AwaitSignal(ctx, approve); err != nil {
				return cleanUp(ctx, giveBack(order), err)
			}
			if err := workflow.Sleep(ctx, time.Hour); err != nil {
				return cleanUp(ctx, giveBack(order), err)
			}
			return "shipped", nil
		}),
		RegisterSignal(registry, passed, approve, noHandler),
		RegisterWorkflow(registry, decided, func(ctx workflow.Context, order deliveredOrder) (string, error) {
			charged, err := workflow.PrepareActivity(charge, order)
			if err != nil {
				return "", err
			}
			if _, err := workflow.Select(ctx, charged, workflow.PrepareTimer(time.Hour)); err != nil {
				return cleanUp(ctx, giveBack(order), err)
			}
			if err := workflow.Sleep(ctx, time.Hour); err != nil {
				return cleanUp(ctx, giveBack(order), err)
			}
			return "shipped", nil
		}),
		RegisterWorkflow(registry, lost, func(ctx workflow.Context, _ deliveredOrder) ([]string, error) {
			first, err := workflow.PrepareSignal(approve)
			if err != nil {
				return nil, err
			}
			second, err := workflow.PrepareSignal(reject)
			if err != nil {
				return nil, err
			}
			if _, err := workflow.Select(ctx, first, second); err != nil {
				return nil, err
			}
			read := []string{}
			for range 2 {
				note, err := workflow.AwaitSignal(ctx, approve)
				if err != nil {
					return nil, err
				}
				read = append(read, note.Text)
			}
			return read, nil
		}),
		RegisterSignal(registry, lost, approve, noHandler),
		RegisterSignal(registry, lost, reject, noHandler),
		RegisterWorkflow(registry, cancelled, func(ctx workflow.Context, order deliveredOrder) (string, error) {
			_, cause := workflow.AwaitSignal(ctx, approve)
			if cause == nil {
				return "approved", nil
			}
			return cleanUp(ctx, func(ctx workflow.Context) error {
				note, err := workflow.AwaitSignal(ctx, approve)
				if err != nil {
					return err
				}
				return giveBack(deliveredOrder{ID: order.ID + " " + note.Text})(ctx)
			}, cause)
		}),
		RegisterSignal(registry, cancelled, approve, noHandler),
		RegisterActivity(registry, refund, echo),
		RegisterActivity(registry, charge, echo),
	); err != nil {
		t.Fatal(err)
	}
	return registry
}

func messageDeliveryExport(name string) string {
	return "testdata/native-3.77.0-" + name + "-export.json"
}

func TestMessageDeliveryExportsReplay(t *testing.T) {
	for _, name := range []string{
		// The run was cancelled after a race was decided and before the next step.
		"decided-race",
		// The first signal names the wait that lost a race, and the second one the wait that is open.
		"lost-wait",
		// The signal arrived after the cancellation was delivered and before the cleanup's scope opened.
		"cancelled-wait",
		// The signal was applied to the wait, and then the cancellation was delivered there.
		"cancelled-wait-taken",
		"passed-wait-upgraded",
	} {
		t.Run(name, func(t *testing.T) {
			export, err := os.ReadFile(messageDeliveryExport(name))
			if err != nil {
				t.Fatal(err)
			}
			if err := ReplayExport(t.Context(), messageDeliveryRegistry(t), export); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// SDK 1.26.1 gave this workflow the second signal first, and it returned them in
// that order. Its history still replays as it ran.
func TestEarlierSignalOrderReplaysAsItRan(t *testing.T) {
	export, err := os.ReadFile("testdata/native-3.76.0-go-v1.26.1-lost-wait-export.json")
	if err != nil {
		t.Fatal(err)
	}
	if err := ReplayExport(t.Context(), messageDeliveryRegistry(t), export); err != nil {
		t.Fatal(err)
	}
	run := loadRecordedRun(t, "testdata/native-3.76.0-go-v1.26.1-lost-wait-export.json", messageDeliveryRegistry(t))
	completed := slices.IndexFunc(run.history, func(event historyEvent) bool { return event.Kind == "WorkflowCompleted" })
	result := run.replay(t, completed)
	if result.err != nil || result.command == nil || result.command.Result.Blob != encodeHistoryValue(t, []string{"second", "first"}) {
		t.Fatalf("the workflow returned %+v (%v)", result.command, result.err)
	}
}

// Server 3.76.0 recorded the signal after the cancellation was requested, and
// then the workflow's timer. The cancellation belongs to the timer. Without the
// timer in history, the workflow still stands at the signal.
func TestCancellationGoesToTheStepWhereTheWorkflowStands(t *testing.T) {
	run := loadRecordedRun(t, messageDeliveryExport("passed-wait-upgraded"), messageDeliveryRegistry(t))
	after := func(kind string) int {
		return slices.IndexFunc(run.history, func(event historyEvent) bool { return event.Kind == kind }) + 1
	}
	for kind, want := range map[string]int{"SignalApplied": 1, "TimerScheduled": 2} {
		end := after(kind)
		var err error
		if run.options.cancellation, err = readCancellationHistory(run.history[:end], run.options.runID); err != nil {
			t.Fatal(err)
		}
		result := run.replay(t, end)
		if result.err != nil || result.cancellationIntent == nil || result.cancellationIntent.Operation != want {
			t.Errorf("after %s: %+v (%v), want the delivery at step %d", kind, result.cancellationIntent, result.err, want)
		}
	}
}
