package worker

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/workflow"
)

type goSagaTrip struct{ Scenario string }

type goSagaStep struct{ Name string }

var (
	goSagaWorkflow = dw.Workflow[goSagaTrip, string]("fixture.saga-trip")
	goSagaBook     = dw.Activity[goSagaStep, string]("fixture.saga-book")
	goSagaCharge   = dw.Activity[goSagaStep, string]("fixture.saga-charge")
	goSagaCancel   = dw.Activity[goSagaStep, string]("fixture.saga-cancel")
)

// registerGoSagaTrip is the workflow that recorded the retained export. Its
// result shapes the error returned after compensation.
func registerGoSagaTrip(t *testing.T, options workflow.SagaOptions, result func(error) error) *Registry {
	t.Helper()
	var registry Registry
	err := RegisterWorkflow(&registry, goSagaWorkflow, func(ctx workflow.Context, input goSagaTrip) (string, error) {
		saga := workflow.NewSaga(options)
		for _, name := range []string{"flight", "hotel", "car"} {
			if _, err := workflow.CallActivity(ctx, goSagaBook, goSagaStep{Name: name}); err != nil {
				return "", saga.Compensate(ctx, err)
			}
			saga.AddCompensation("cancel-"+name, func(ctx workflow.Context) error {
				_, err := workflow.CallActivity(ctx, goSagaCancel, goSagaStep{Name: input.Scenario + "/" + name})
				return err
			})
		}
		if _, err := workflow.CallActivity(ctx, goSagaCharge, goSagaStep{Name: "card"}); err != nil {
			return "", result(saga.Compensate(ctx, err))
		}
		return "charged", nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return &registry
}

// TestReplayGoSagaCancelledDuringCompensation replays a recorded Go
// saga. The charge failed, the car compensation completed, and a
// cancellation request was delivered at the hotel compensation's activity
// wait. The flight compensation then ran and the run closed cancelled.
func TestReplayGoSagaCancelledDuringCompensation(t *testing.T) {
	for name, export := range map[string]string{"acknowledged before close": "go-saga-cancelled", "acknowledged after close": "go-saga-late-ack"} {
		t.Run(name, func(t *testing.T) { testReplayGoSagaCancelledDuringCompensation(t, recordedExport(t, export)) })
	}
}

func testReplayGoSagaCancelledDuringCompensation(t *testing.T, data []byte) {
	var checked bool
	registry := registerGoSagaTrip(t, workflow.SagaOptions{ContinueOnError: true}, func(err error) error {
		var failed *workflow.SagaCompensationError
		var cancelled *workflow.CancellationError
		if !errors.As(err, &failed) || !dw.IsApplicationErrorType(err, "payment.declined") ||
			len(failed.Failures) != 1 || failed.Failures[0].Name != "cancel-hotel" ||
			failed.Failures[0].RegistrationOrder != 2 || !errors.As(failed.Failures[0].Err, &cancelled) ||
			cancelled.Reason != "traveller cancelled during compensation" || !errors.Is(err, cancelled) {
			return fmt.Errorf("unexpected saga outcome: %w", err)
		}
		checked = true
		return err
	})
	if err := ReplayExport(t.Context(), registry, data); err != nil {
		t.Fatal(err)
	}
	if !checked {
		t.Fatal("replay did not reach the compensation outcome")
	}

	for _, control := range []struct {
		name    string
		options workflow.SagaOptions
		result  func(error) error
	}{
		// Stopping at the cancelled compensation leaves the recorded flight
		// compensation unconsumed.
		{"stop at the cancelled compensation", workflow.SagaOptions{}, func(err error) error { return err }},
	} {
		t.Run(control.name, func(t *testing.T) {
			err := ReplayExport(t.Context(), registerGoSagaTrip(t, control.options, control.result), data)
			// ReplayExport reports the returned error that did not match
			// the recorded cancelled outcome.
			if err == nil || !strings.Contains(err.Error(), `saga compensation "cancel-hotel"`) {
				t.Fatalf("replay accepted a different saga: %v", err)
			}
		})
	}
}
