package worker_test

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/worker"
	"go.durable-workflow.com/sdk/workflow"
)

const (
	goSagaExport       = "testdata/native-3.56.0-go-saga-cancelled-compensation-export.json"
	goSagaExportSHA256 = "ffa66ec7919576296c4e37eccc426f720c661308eb0df3bf170bb15483117de7"
	// The same saga recorded again, where the hotel activity's worker
	// acknowledged the cancellation after the run had closed.
	goSagaLateAckExport       = "testdata/native-3.56.0-go-saga-late-cancellation-ack-export.json"
	goSagaLateAckExportSHA256 = "264492d87f0ee098fdf298b4e6877e8700ebb4b50acc31ae250b80600e51a974"
)

type goSagaTrip struct{ Scenario string }

type goSagaStep struct{ Name string }

// registerGoSagaTrip is the workflow that recorded the retained export. Its
// result shapes the error returned after compensation.
func registerGoSagaTrip(t *testing.T, options workflow.SagaOptions, result func(error) error) *worker.Registry {
	t.Helper()
	trip := dw.Workflow[goSagaTrip, string]("fixture.saga-trip")
	book := dw.Activity[goSagaStep, string]("fixture.saga-book")
	charge := dw.Activity[goSagaStep, string]("fixture.saga-charge")
	cancel := dw.Activity[goSagaStep, string]("fixture.saga-cancel")
	var registry worker.Registry
	err := worker.RegisterWorkflow(&registry, trip, func(ctx workflow.Context, input goSagaTrip) (string, error) {
		saga := workflow.NewSaga(options)
		for _, name := range []string{"flight", "hotel", "car"} {
			if _, err := workflow.CallActivity(ctx, book, goSagaStep{Name: name}); err != nil {
				return "", saga.Compensate(ctx, err)
			}
			saga.AddCompensation("cancel-"+name, func(ctx workflow.Context) error {
				_, err := workflow.CallActivity(ctx, cancel, goSagaStep{Name: input.Scenario + "/" + name})
				return err
			})
		}
		if _, err := workflow.CallActivity(ctx, charge, goSagaStep{Name: "card"}); err != nil {
			return "", result(saga.Compensate(ctx, err))
		}
		return "charged", nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return &registry
}

// TestReplayGoSagaCancelledDuringCompensation replays a Go saga recorded on
// Native 3.56.0. The charge failed, the car compensation completed, and a
// cancellation request was delivered at the hotel compensation's activity
// wait. The flight compensation then ran and the run closed cancelled.
func TestReplayGoSagaCancelledDuringCompensation(t *testing.T) {
	for _, fixture := range []struct{ name, path, digest string }{
		{"acknowledged before close", goSagaExport, goSagaExportSHA256},
		{"acknowledged after close", goSagaLateAckExport, goSagaLateAckExportSHA256},
	} {
		t.Run(fixture.name, func(t *testing.T) {
			testReplayGoSagaCancelledDuringCompensation(t, fixture.path, fixture.digest)
		})
	}
}

func testReplayGoSagaCancelledDuringCompensation(t *testing.T, path, digest string) {
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if got := fmt.Sprintf("%x", sha256.Sum256(data)); got != digest {
		t.Fatalf("Go saga export digest = %s, want %s", got, digest)
	}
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
	if err := worker.ReplayExport(t.Context(), registry, data); err != nil {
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
		// Without the delivered cancellation the run would have failed.
		{"cancellation hidden", workflow.SagaOptions{ContinueOnError: true}, func(err error) error {
			return errors.New(err.Error())
		}},
	} {
		t.Run(control.name, func(t *testing.T) {
			err := worker.ReplayExport(t.Context(), registerGoSagaTrip(t, control.options, control.result), data)
			// ReplayExport reports the returned error that did not match
			// the recorded cancelled outcome.
			if err == nil || !strings.Contains(err.Error(), `saga compensation "cancel-hotel"`) {
				t.Fatalf("replay accepted a different saga: %v", err)
			}
		})
	}
}
