package worker

import (
	"errors"
	"strings"
	"testing"
	"time"

	durableworkflow "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/workflow"
)

type cancelledScopeInput struct {
	Form string `json:"form"`
}

type cancelledScopeWork struct {
	X    int  `json:"x"`
	Fail bool `json:"fail"`
}

var (
	cancelledScopeFlow = durableworkflow.Workflow[cancelledScopeInput, string]("late")
	cancelledScopeStep = durableworkflow.Activity[cancelledScopeWork, string]("step")
)

// replayCancelledScope goes on with a recorded run that was stuck: its scope's
// cancellation is delivered, and the activity in the scope had completed
// before. after runs in the scope, behind the activity.
func replayCancelledScope(t *testing.T, after func(workflow.Context, error) error) replayResult {
	t.Helper()
	var registry Registry
	if err := RegisterWorkflow(&registry, cancelledScopeFlow, func(ctx workflow.Context, _ cancelledScopeInput) (string, error) {
		err := workflow.WithCancellationScope(ctx, workflow.CancellationScopeOptions{}, func(ctx workflow.Context, _ *workflow.CancellationScope) error {
			_, err := workflow.CallActivityWithOptions(ctx, cancelledScopeStep, cancelledScopeWork{X: 22}, workflow.ActivityOptions{
				TaskQueue: "late-7957116-work", StartToCloseTimeout: 3 * time.Minute, ScheduleToCloseTimeout: 5 * time.Minute,
				CancellationPolicy: workflow.ActivityCancellationTryCancel,
			})
			return after(ctx, err)
		})
		var cancelled *workflow.CancellationError
		if !errors.As(err, &cancelled) {
			return "", err
		}
		return "", workflow.Sleep(ctx, time.Second) // takes the run's own cancellation
	}); err != nil {
		t.Fatal(err)
	}
	fixture := loadClaimFixture(t, "testdata/native-3.75.0-go-step-after-scope-delivery-export.json", &registry)
	cancellation, err := readCancellationHistory(fixture.history, fixture.options.runID)
	if err != nil {
		t.Fatal(err)
	}
	options := fixture.options
	options.offline = false
	options.cooperativeCancellation, options.cancellation, options.cancellationScopes = true, cancellation, scopeCapability()
	result, abandoned := runWorkflowReplay(t.Context(), fixture.history, fixture.start, fixture.input, fixture.handler, options)
	if abandoned {
		t.Fatal("the replay was abandoned")
	}
	return result
}

// A step that joins a scope after its cancellation was delivered returns the
// same cancellation. Nothing is sent for it: the Server would refuse it, and
// the run would be stuck.
func TestStepAfterScopeCancellationReturnsTheCancellation(t *testing.T) {
	for name, step := range map[string]func(workflow.Context) error{
		"activity": func(ctx workflow.Context) error {
			_, err := workflow.CallActivity(ctx, cancelledScopeStep, cancelledScopeWork{})
			return err
		},
		"local activity": func(ctx workflow.Context) error {
			_, err := workflow.CallLocalActivity(ctx, cancelledScopeStep, cancelledScopeWork{})
			return err
		},
		"timer": func(ctx workflow.Context) error { return workflow.Sleep(ctx, time.Second) },
		"child": func(ctx workflow.Context) error {
			_, err := workflow.CallChildWorkflow(ctx, scopeTestChild, scopeTestInput{})
			return err
		},
		"signal": func(ctx workflow.Context) error {
			_, err := workflow.AwaitSignal(ctx, scopeTestSignal)
			return err
		},
		"condition": func(ctx workflow.Context) error {
			_, err := workflow.AwaitCondition(ctx, workflow.ConditionOptions{Key: "ready", Revision: "v1"}, func() bool { return false })
			return err
		},
		"group": func(ctx workflow.Context) error {
			_, err := workflow.All(ctx, workflow.PrepareTimer(time.Second))
			return err
		},
		"selection": func(ctx workflow.Context) error {
			activity, err := workflow.PrepareActivity(cancelledScopeStep, cancelledScopeWork{})
			if err != nil {
				return err
			}
			_, err = workflow.Select(ctx, workflow.PrepareTimer(time.Second), activity)
			return err
		},
		"inner scope": func(ctx workflow.Context) error {
			return workflow.WithCancellationScope(ctx, workflow.CancellationScopeOptions{}, func(workflow.Context, *workflow.CancellationScope) error {
				t.Error("the inner scope opened")
				return nil
			})
		},
	} {
		t.Run(name, func(t *testing.T) {
			result := replayCancelledScope(t, func(ctx workflow.Context, _ error) error {
				var first, second *workflow.CancellationError
				if err := step(ctx); !errors.As(err, &first) {
					t.Errorf("the step returned %v, want the scope's cancellation", err)
				}
				err := step(ctx)
				if !errors.As(err, &second) {
					t.Errorf("the second step returned %v, want the scope's cancellation", err)
				}
				return err
			})
			if result.err != nil || result.command != nil || result.cancellationIntent == nil {
				t.Fatalf("the run did not go on to its cleanup: %+v, err = %v", result, result.err)
			}
		})
	}
}

// Cleanup in a shielded scope works after the delivery as well. The Server
// opens no scope below the cancelled one, so it belongs to the run.
func TestShieldedScopeAfterScopeCancellationOpensOutside(t *testing.T) {
	result := replayCancelledScope(t, func(ctx workflow.Context, _ error) error {
		return workflow.WithCancellationScope(ctx, workflow.CancellationScopeOptions{Shielded: true}, func(ctx workflow.Context, _ *workflow.CancellationScope) error {
			_, err := workflow.CallActivity(ctx, cancelledScopeStep, cancelledScopeWork{})
			return err
		})
	})
	if intent := result.scopeIntent; result.err != nil || intent == nil || intent.route != "open" || intent.parent != rootScope || !intent.shielded {
		t.Fatalf("result = %+v, intent = %+v, err = %v", result, result.scopeIntent, result.err)
	}
}

func TestLoopInACancelledScopeFailsTheTask(t *testing.T) {
	steps := 0
	result := replayCancelledScope(t, func(ctx workflow.Context, err error) error {
		for err = workflow.Sleep(ctx, time.Second); err != nil && steps < 10*maxStepsAfterDelivery; steps++ {
			err = workflow.Sleep(ctx, time.Second)
		}
		return err
	})
	if result.err == nil || !strings.Contains(result.err.Error(), "in the cancelled scope") || result.workflowReturnedError || result.cancellationIntent != nil {
		t.Fatalf("after %d steps: %+v, err = %v", steps, result, result.err)
	}
}

// A step that this worker can't run fails the task. The workflow's code can't
// handle it, so a saga doesn't compensate for it.
func TestRefusedStepFailsTheTask(t *testing.T) {
	result := runScopeWorkflow(t, append(scopeTestStart(), scopeOpened(t, 3, 1, "scope-1", rootScope, false)),
		replayOptions{cooperativeCancellation: true, cancellationScopes: scopeCapability()},
		func(ctx workflow.Context, _ *workflow.CancellationScope) error {
			if _, err := workflow.CallLocalActivity(ctx, scopeTestActivity, scopeTestInput{}); err == nil {
				t.Error("the local activity ran")
			}
			_, err := workflow.CallActivity(ctx, scopeTestActivity, scopeTestInput{})
			return err
		})
	var refused *workflow.CancellationScopeError
	if !errors.As(result.err, &refused) || result.workflowReturnedError || result.command != nil {
		t.Fatalf("result = %+v, err = %v", result, result.err)
	}
}
