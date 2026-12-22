package worker

import (
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	durableworkflow "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/workflow"
)

// A query or update validation can read a history that ends just before the
// workflow opens a cancellation scope or takes a step in it. The workflow must
// stop there. It must not see an error that its own task wouldn't return, or it
// takes its failure path.
func TestObservationStopsAtScopeStepsThatAreNotRecordedYet(t *testing.T) {
	type phaseKey struct{}
	type input struct{ Phase string }
	start := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	wake := start.Add(time.Second)
	flow := durableworkflow.Workflow[durableworkflow.Unit, durableworkflow.Unit]("fixture.scope-frontier")
	query := durableworkflow.Query[durableworkflow.Unit, string]("phase")
	update := durableworkflow.Update[input, durableworkflow.Unit]("expect")
	charge := durableworkflow.Activity[durableworkflow.Unit, durableworkflow.Unit]("charge")
	approve := durableworkflow.Signal[durableworkflow.Unit]("approve")
	scoped := func(step func(workflow.Context, *workflow.CancellationScope) error) func(workflow.Context) error {
		return func(ctx workflow.Context) error {
			return workflow.WithCancellationScope(ctx, workflow.CancellationScopeOptions{}, func(ctx workflow.Context, scope *workflow.CancellationScope) error {
				return step(workflow.WithValue(ctx, phaseKey{}, "in the scope"), scope)
			})
		}
	}
	opened := historyEvent{Sequence: 5, Kind: "CancellationScopeOpened", Recorded: wake, Payload: json.RawMessage(
		`{"schema":"durable-workflow.cancellation-scope/v1","workflow_run_id":"run-1","sequence":2,"scope_id":"scope-1","parent_scope_id":"root","shield_parent":false}`)}
	for name, test := range map[string]struct {
		body   func(workflow.Context) error
		opened bool
		want   string
	}{
		"opening": {scoped(func(ctx workflow.Context, _ *workflow.CancellationScope) error {
			return workflow.Sleep(ctx, time.Second)
		}), false, "woke"},
		"abandon": {scoped(func(ctx workflow.Context, _ *workflow.CancellationScope) error {
			_, err := workflow.CallActivityWithOptions(ctx, charge, durableworkflow.Unit{}, workflow.ActivityOptions{
				CancellationPolicy: workflow.ActivityCancellationAbandon, ScheduleToCloseTimeout: time.Minute,
			})
			return err
		}), true, "in the scope"},
		"signal": {scoped(func(ctx workflow.Context, _ *workflow.CancellationScope) error {
			_, err := workflow.AwaitSignal(ctx, approve)
			return err
		}), true, "in the scope"},
		"condition": {scoped(func(ctx workflow.Context, _ *workflow.CancellationScope) error {
			_, err := workflow.AwaitCondition(ctx, workflow.ConditionOptions{Key: "never", Revision: "1"}, func() bool { return false })
			return err
		}), true, "in the scope"},
		"cancel": {scoped(func(ctx workflow.Context, scope *workflow.CancellationScope) error {
			return scope.Cancel(ctx, workflow.ScopeCancelOptions{Reason: "stop"})
		}), true, "woke"},
	} {
		t.Run(name, func(t *testing.T) {
			var registry Registry
			for _, err := range []error{
				RegisterWorkflow(&registry, flow, func(ctx workflow.Context, _ durableworkflow.Unit) (durableworkflow.Unit, error) {
					ctx = workflow.WithValue(ctx, phaseKey{}, "sleeping")
					if err := workflow.Sleep(ctx, time.Second); err != nil {
						return durableworkflow.Unit{}, err
					}
					ctx = workflow.WithValue(ctx, phaseKey{}, "woke")
					if err := test.body(ctx); err != nil {
						return durableworkflow.Unit{}, workflow.Sleep(workflow.WithValue(ctx, phaseKey{}, "failed: "+err.Error()), time.Second)
					}
					return durableworkflow.Unit{}, nil
				}),
				RegisterQuery(&registry, flow, query, func(ctx workflow.ReadOnlyContext, _ durableworkflow.Unit) (string, error) {
					phase, _ := ctx.Value(phaseKey{}).(string)
					return phase, nil
				}),
				RegisterUpdate(&registry, flow, update, func(workflow.Context, input) (durableworkflow.Unit, error) { return durableworkflow.Unit{}, nil }),
				RegisterUpdateValidator(&registry, flow, update, func(ctx workflow.ReadOnlyContext, in input) error {
					if phase, _ := ctx.Value(phaseKey{}).(string); phase != in.Phase {
						return errors.New("phase is " + phase)
					}
					return nil
				}),
			} {
				if err != nil {
					t.Fatal(err)
				}
			}
			decl, err := registry.declaration()
			if err != nil {
				t.Fatal(err)
			}
			capability := scopeCapability()
			capability.ActivityPolicies = append(capability.ActivityPolicies, "abandon")
			capability.MemberKinds = append(capability.MemberKinds, signalWaitMember, conditionWaitMember)
			registration := &Registration{
				queries: decl.QueryHandlers, workflows: decl.WorkflowHandlers, updates: decl.UpdateHandlers,
				validators: decl.UpdateValidators, cancellationScopes: capability,
			}
			arguments := encodeHistoryValue(t, []any{durableworkflow.Unit{}})
			history := []historyEvent{
				{Sequence: 1, Kind: "StartAccepted"}, {Sequence: 2, Kind: "WorkflowStarted"},
				timerEvent(3, "TimerScheduled", 1, "timer-1", 1, start),
				timerEvent(4, "TimerFired", 1, "timer-1", 1, wake),
			}
			if test.opened {
				history = append(history, opened)
			}
			observation := workflowObservation{
				Run: "run-1", Workflow: flow.Name(), Codec: "avro", WorkflowArguments: json.RawMessage(`"` + arguments + `"`),
				History: history, LastSequence: len(history),
				Clock: replayClock{Schema: "durable-workflow.worker-replay-clock/v1", Source: "run_started_at", RunID: "run-1", Start: start},
			}
			queryArguments, err := json.Marshal(avroEnvelope{Codec: "avro", Blob: arguments})
			if err != nil {
				t.Fatal(err)
			}
			frame, fault, abandoned := registration.executeQuery(t.Context(), &queryClaim{
				Name: query.Name(), QueryArguments: queryArguments, workflowObservation: observation,
			})
			if fault != nil || abandoned {
				t.Errorf("query failed: %+v, abandoned=%t", fault, abandoned)
			}
			var phase string
			if err := avro.Unmarshal(frame, &phase); err != nil || phase != test.want {
				t.Errorf("query observed %q (%v), want %q", phase, err, test.want)
			}
			refusal, invalid, abandoned := registration.executeUpdateValidation(t.Context(), &updateValidationClaim{
				workflowObservation: observation, ID: "validation-1", UpdateID: "validation-1", Kind: "update_validation", Name: update.Name(),
				Arguments: json.RawMessage(`"` + encodeHistoryValue(t, []any{input{Phase: test.want}}) + `"`),
			})
			if invalid != nil || abandoned || refusal != nil {
				t.Fatalf("validation = %+v, %v, abandoned=%t", refusal, invalid, abandoned)
			}
		})
	}
}

// A cancelled activity or child that the workflow waits for can take a while to
// stop. A query has to work after each event of that, and the workflow it sees
// still waits until the cancellation is delivered. The histories are from Server
// 3.75.0.
func TestObservationWhileCancelledWorkStops(t *testing.T) {
	type phaseKey struct{}
	type input struct {
		Mode string `json:"mode"`
	}
	type work struct {
		X int `json:"x"`
	}
	flow := durableworkflow.Workflow[input, string]("sg")
	step, kid := durableworkflow.Activity[work, string]("step"), durableworkflow.Workflow[work, string]("kid")
	var registry Registry
	if err := RegisterWorkflow(&registry, flow, func(ctx workflow.Context, in input) (string, error) {
		ctx = workflow.WithValue(ctx, phaseKey{}, "working")
		body := func(ctx workflow.Context) error {
			if strings.HasPrefix(in.Mode, "child") {
				_, err := workflow.CallChildWorkflowWithOptions(ctx, kid, work{100}, workflow.ChildWorkflowOptions{
					CancellationPolicy: workflow.ChildCancellationWaitForCompletion,
				})
				return err
			}
			_, err := workflow.CallActivityWithOptions(ctx, step, work{100}, workflow.ActivityOptions{
				StartToCloseTimeout: 3 * time.Minute, CancellationPolicy: workflow.ActivityCancellationWaitForStop,
			})
			return err
		}
		var err error
		if strings.HasSuffix(in.Mode, "scope") {
			err = workflow.WithCancellationScope(ctx, workflow.CancellationScopeOptions{}, func(ctx workflow.Context, _ *workflow.CancellationScope) error {
				return body(ctx)
			})
			var cancelled *workflow.CancellationError
			if errors.As(err, &cancelled) {
				err = workflow.Sleep(ctx, time.Second) // takes the run's own cancellation
			}
		} else {
			err = body(ctx)
		}
		ctx = workflow.WithValue(ctx, phaseKey{}, "cleaning")
		if failed := workflow.Sleep(ctx, 3*time.Second); failed != nil {
			return "", failed
		}
		return "", err
	}); err != nil {
		t.Fatal(err)
	}
	for _, mode := range []string{"activity", "activity-scope", "child", "child-scope"} {
		t.Run(mode, func(t *testing.T) {
			fixture := loadClaimFixture(t, "testdata/native-3.75.0-go-stopping-"+mode+"-export.json", &registry)
			for size := 2; size < len(fixture.history); size++ {
				prefix := fixture.history[:size]
				cancellation, err := readCancellationHistory(prefix, fixture.options.runID)
				if err != nil {
					t.Fatal(err)
				}
				options := fixture.options
				options.offline, options.observeContext = true, true
				options.cancellation, options.cancellationScopes = cancellation, scopeCapability()
				replay, abandoned := runWorkflowReplay(t.Context(), prefix, fixture.start, fixture.input, fixture.handler, options)
				if replay.err != nil && !replay.workflowReturnedError || abandoned {
					t.Fatalf("a query after event %d (%s) failed: %v, abandoned=%t", size, prefix[size-1].Kind, replay.err, abandoned)
				}
				want := "working"
				if slices.ContainsFunc(prefix, func(event historyEvent) bool { return event.Kind == "CooperativeCancellationDelivered" }) {
					want = "cleaning"
				}
				if phase, _ := replay.observation.Value(phaseKey{}).(string); phase != want {
					t.Fatalf("a query after event %d (%s) saw %q, want %q", size, prefix[size-1].Kind, phase, want)
				}
			}
		})
	}
}
