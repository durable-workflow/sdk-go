package worker

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/workflow"
)

type cancelledLocalInput struct {
	Steps string `json:"steps"`
	Form  string `json:"form"`
}

type cancelledLocalStep struct {
	X    int  `json:"x"`
	Fail bool `json:"fail"`
}

var (
	cancelledLocalFlow     = dw.Workflow[cancelledLocalInput, string]("loc")
	cancelledLocalActivity = dw.Activity[cancelledLocalStep, string]("step")
)

// cancelledLocalWorkflow runs the steps of in, waits for a long timer and,
// once the run is cancelled, cleans up with a local activity, two timers and
// an activity.
func cancelledLocalWorkflow(ctx workflow.Context, in cancelledLocalInput) (string, error) {
	local := func(seconds int) func(workflow.Context) (string, error) {
		return func(ctx workflow.Context) (string, error) {
			return workflow.CallLocalActivity(ctx, cancelledLocalActivity, cancelledLocalStep{X: seconds})
		}
	}
	work := func() error {
		for _, step := range in.Steps {
			var err error
			switch step {
			case 'l':
				_, err = local(0)(ctx)
			case 's':
				_, err = local(3)(ctx)
			case 'h':
				_, err = workflow.SideEffect(ctx, func() (int, error) { return 1, nil })
			case 'q':
				_, err = workflow.Parallel(ctx, local(3), local(3))
			case 'f':
				_, err = workflow.Parallel(ctx, local(3), func(ctx workflow.Context) (string, error) {
					return workflow.CallActivityWithOptions(ctx, cancelledLocalActivity, cancelledLocalStep{Fail: true},
						workflow.ActivityOptions{RetryPolicy: &workflow.ActivityRetryPolicy{MaxAttempts: 1}})
				})
				var failed *dw.ActivityError
				if errors.As(err, &failed) {
					err = nil // The workflow goes on, although the local activity still runs.
				}
			}
			if err != nil {
				return err
			}
		}
		return workflow.Sleep(ctx, 200*time.Second)
	}
	var cancelled *workflow.CancellationError
	if err := work(); !errors.As(err, &cancelled) {
		return "not cancelled", err
	}
	if _, err := local(0)(ctx); err != nil {
		return "", err
	}
	for range 2 {
		if err := workflow.Sleep(ctx, time.Second); err != nil {
			return "", err
		}
	}
	_, err := workflow.CallActivityWithOptions(ctx, cancelledLocalActivity, cancelledLocalStep{},
		workflow.ActivityOptions{StartToCloseTimeout: 3 * time.Minute})
	return "cleaned", err
}

func cancelledLocalRegistry(t *testing.T) *Registry {
	t.Helper()
	var registry Registry
	for _, err := range []error{
		RegisterWorkflow(&registry, cancelledLocalFlow, cancelledLocalWorkflow),
		RegisterActivity(&registry, cancelledLocalActivity, func(context.Context, cancelledLocalStep) (string, error) { return "done", nil }),
	} {
		if err != nil {
			t.Fatal(err)
		}
	}
	return &registry
}

// Native recorded these runs. The cancellation was requested while a local
// activity ran, or before the workflow reached one. In the failed group, the
// other member had failed before, so a later step got the cancellation.
func TestCancellationAtALocalActivityReplays(t *testing.T) {
	t.Parallel()
	for name, want := range map[string]cancellationBoundary{
		"3.74.0-cancelled-local-running":       {Operation: 1, Kind: localActivityKind},
		"3.74.0-cancelled-local-before":        {Operation: 2, Kind: localActivityKind},
		"3.74.0-cancelled-local-finished":      {Operation: 3, Kind: "timer"},
		"3.74.0-cancelled-local-group-running": {Operation: 1, Kind: "parallel", Span: 2},
		"3.81.0-cancelled-local-failed-group":  {Operation: 3, Kind: "timer"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			export, err := os.ReadFile("testdata/native-" + name + "-export.json")
			if err != nil {
				t.Fatal(err)
			}
			var bundle exportedHistoryBundle
			if err := json.Unmarshal(export, &bundle); err != nil {
				t.Fatal(err)
			}
			requested, delivered := 0, 0
			for index, event := range bundle.Events {
				switch event.Type {
				case cancellationRequestedEvent:
					requested = index + 1
				case cancellationDeliveredEvent:
					delivered = index + 1
					var got cancellationBoundary
					if err := json.Unmarshal(event.Payload, &got); err != nil {
						t.Fatal(err)
					}
					if got.Kind != want.Kind || got.Operation != want.Operation {
						t.Fatalf("the fixture's delivery is at %+v, want %+v", got, want)
					}
				}
			}
			if requested == 0 || delivered < requested {
				t.Fatal("the fixture has no cancellation delivery")
			}
			registry := cancelledLocalRegistry(t)
			if err := ReplayExport(t.Context(), registry, export); err != nil {
				t.Fatalf("replay: %v", err)
			}
			for events := requested; events <= len(bundle.Events); events++ {
				if bundle.Events[events-1].Type == "TimerCancelled" {
					// Native writes it and the delivery at once, so a query
					// never reads a history between the two.
					continue
				}
				if err := observeLeftBehind(t, registry, bundle, events); err != nil {
					t.Fatalf("a query after event %d: %v", events, err)
				}
			}
		})
	}
}
