package workflow

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/internal/workflowcontext"
)

type sagaRecorder struct {
	ran      []string
	failures map[string]error
}

func (recorder *sagaRecorder) add(saga *Saga, names ...string) {
	for _, name := range names {
		saga.AddCompensation(name, func(Context) error {
			recorder.ran = append(recorder.ran, name)
			return recorder.failures[name]
		})
	}
}

func testSagaContext() Context {
	return Context(workflowcontext.New(time.Unix(0, 0)))
}

func TestSagaCompensatesInReverseAndReturnsTheCause(t *testing.T) {
	cause := &dw.ApplicationError{Type: "trip.declined", Message: "card declined"}
	var saga Saga
	recorder := &sagaRecorder{}
	recorder.add(&saga, "cancel-flight", "cancel-hotel", "cancel-car")
	if err := saga.Compensate(testSagaContext(), cause); err != cause {
		t.Fatalf("Compensate = %v, want the initiating failure unchanged", err)
	}
	if want := []string{"cancel-car", "cancel-hotel", "cancel-flight"}; !slices.Equal(recorder.ran, want) {
		t.Fatalf("ran %v, want %v", recorder.ran, want)
	}
}

func TestSagaCompensationReceivesTheWorkflowContext(t *testing.T) {
	type key struct{}
	ctx := WithValue(testSagaContext(), key{}, "trip-7")
	var saga Saga
	var seen any
	saga.AddCompensation("cancel", func(ctx Context) error {
		seen = ctx.Value(key{})
		return nil
	})
	if err := saga.Compensate(ctx, nil); err != nil || seen != "trip-7" {
		t.Fatalf("Compensate = %v with value %v", err, seen)
	}
}

func TestEmptySagaReturnsTheCause(t *testing.T) {
	cause := errors.New("forward failed")
	if err := NewSaga(SagaOptions{ContinueOnError: true}).Compensate(testSagaContext(), cause); err != cause {
		t.Fatalf("empty saga returned %v", err)
	}
	var saga Saga
	if err := saga.Compensate(testSagaContext(), nil); err != nil {
		t.Fatalf("empty saga without a cause returned %v", err)
	}
}

func TestSagaStopsAtTheFirstFailedCompensation(t *testing.T) {
	cause := &dw.ApplicationError{Type: "trip.declined", Message: "card declined"}
	hotel := errors.New("hotel API closed")
	recorder := &sagaRecorder{failures: map[string]error{"cancel-hotel": hotel}}
	var saga Saga
	recorder.add(&saga, "cancel-flight", "cancel-hotel", "cancel-car")
	err := saga.Compensate(testSagaContext(), cause)
	if want := []string{"cancel-car", "cancel-hotel"}; !slices.Equal(recorder.ran, want) {
		t.Fatalf("ran %v, want %v", recorder.ran, want)
	}
	var failed *SagaCompensationError
	if !errors.As(err, &failed) || failed.Cause != cause {
		t.Fatalf("Compensate = %v, want a *SagaCompensationError with the cause", err)
	}
	want := []SagaCompensationFailure{{Name: "cancel-hotel", RegistrationOrder: 2, Err: hotel}}
	if !slices.Equal(failed.Failures, want) {
		t.Fatalf("failures = %+v, want %+v", failed.Failures, want)
	}
	const text = `saga compensation "cancel-hotel" (registration 2) failed: hotel API closed; ` +
		`initiating failure: card declined`
	if err.Error() != text {
		t.Fatalf("Error() = %q, want %q", err.Error(), text)
	}
}

func TestSagaContinueOnErrorRunsEveryCompensation(t *testing.T) {
	cause := errors.New("charge failed")
	car, flight := errors.New("car desk offline"), errors.New("airline timeout")
	recorder := &sagaRecorder{failures: map[string]error{"cancel-car": car, "cancel-flight": flight}}
	saga := NewSaga(SagaOptions{ContinueOnError: true})
	recorder.add(saga, "cancel-flight", "cancel-hotel", "cancel-car")
	err := saga.Compensate(testSagaContext(), cause)
	if want := []string{"cancel-car", "cancel-hotel", "cancel-flight"}; !slices.Equal(recorder.ran, want) {
		t.Fatalf("ran %v, want %v", recorder.ran, want)
	}
	var failed *SagaCompensationError
	if !errors.As(err, &failed) {
		t.Fatalf("Compensate = %v", err)
	}
	want := []SagaCompensationFailure{
		{Name: "cancel-car", RegistrationOrder: 3, Err: car},
		{Name: "cancel-flight", RegistrationOrder: 1, Err: flight},
	}
	if !slices.Equal(failed.Failures, want) {
		t.Fatalf("failures = %+v, want %+v", failed.Failures, want)
	}
	const text = `2 saga compensations failed: "cancel-car" (registration 3): car desk offline; ` +
		`"cancel-flight" (registration 1): airline timeout; initiating failure: charge failed`
	if err.Error() != text {
		t.Fatalf("Error() = %q, want %q", err.Error(), text)
	}
}

func TestSagaContinueOnErrorWithoutFailuresReturnsTheCause(t *testing.T) {
	cause := errors.New("charge failed")
	recorder := &sagaRecorder{}
	saga := NewSaga(SagaOptions{ContinueOnError: true})
	recorder.add(saga, "a", "b")
	if err := saga.Compensate(testSagaContext(), cause); err != cause || !slices.Equal(recorder.ran, []string{"b", "a"}) {
		t.Fatalf("Compensate = %v after %v", err, recorder.ran)
	}
}

func TestSagaCompensationErrorMatchesTheInitiatingFailure(t *testing.T) {
	declined := &dw.ApplicationError{Type: "payment.declined", Message: "card declined"}
	cause := fmt.Errorf("charge card: %w", &dw.ActivityError{ActivityType: "payment.charge", Cause: declined})
	compensation := &dw.ApplicationError{Type: "inventory.locked", Message: "inventory locked"}
	var saga Saga
	saga.AddCompensation("release-stock", func(Context) error {
		return &dw.ActivityError{ActivityType: "inventory.release", Cause: compensation}
	})
	err := saga.Compensate(testSagaContext(), cause)

	var application *dw.ApplicationError
	if !errors.As(err, &application) || application != declined {
		t.Fatalf("errors.As found %v, want the initiating application failure", application)
	}
	var activity *dw.ActivityError
	if !errors.As(err, &activity) || activity.ActivityType != "payment.charge" {
		t.Fatalf("errors.As found activity %+v, want the forward step", activity)
	}
	if !errors.Is(err, declined) || !errors.Is(err, cause) {
		t.Fatal("errors.Is lost the initiating failure")
	}
	if errors.Is(err, compensation) || !dw.IsApplicationErrorType(err, "payment.declined") ||
		dw.IsApplicationErrorType(err, "inventory.locked") {
		t.Fatal("matching reached the compensation failure")
	}
	var failed *SagaCompensationError
	if !errors.As(err, &failed) || !errors.As(failed.Failures[0].Err, &application) || application != compensation {
		t.Fatal("the compensation failure is not available from Failures")
	}
	var cancellation *CancellationError
	if errors.As(err, &cancellation) {
		t.Fatal("found a cancellation that did not happen")
	}
}

func TestSagaWithoutCauseReportsTheCompensationFailure(t *testing.T) {
	refund := errors.New("refund refused")
	var saga Saga
	saga.AddCompensation("refund", func(Context) error { return refund })
	err := saga.Compensate(testSagaContext(), nil)
	var failed *SagaCompensationError
	if !errors.As(err, &failed) || failed.Cause != nil || errors.Unwrap(err) != nil {
		t.Fatalf("Compensate = %v", err)
	}
	if err.Error() != `saga compensation "refund" (registration 1) failed: refund refused` {
		t.Fatalf("Error() = %q", err.Error())
	}
}

func TestSagaCancellationKeepsTheCancelledOutcome(t *testing.T) {
	t.Run("initiating cancellation", func(t *testing.T) {
		cancelled := &CancellationError{RequestID: "cancel-1"}
		var saga Saga
		saga.AddCompensation("release", func(Context) error { return errors.New("release refused") })
		err := saga.Compensate(testSagaContext(), fmt.Errorf("booking: %w", cancelled))
		var found *CancellationError
		if !errors.Is(err, cancelled) || !errors.As(err, &found) || found != cancelled {
			t.Fatalf("Compensate = %v lost the initiating cancellation", err)
		}
	})
	t.Run("cancellation delivered to a compensation", func(t *testing.T) {
		cause := &dw.ApplicationError{Type: "trip.declined", Message: "card declined"}
		cancelled := &CancellationError{RequestID: "cancel-2"}
		other := &CancellationError{RequestID: "cancel-3"}
		recorder := &sagaRecorder{failures: map[string]error{"cancel-hotel": cancelled}}
		saga := NewSaga(SagaOptions{ContinueOnError: true})
		recorder.add(saga, "cancel-flight", "cancel-hotel")
		err := saga.Compensate(testSagaContext(), cause)
		if !slices.Equal(recorder.ran, []string{"cancel-hotel", "cancel-flight"}) {
			t.Fatalf("ran %v", recorder.ran)
		}
		var found *CancellationError
		if !errors.Is(err, cancelled) || errors.Is(err, other) || !errors.As(err, &found) || found != cancelled {
			t.Fatalf("Compensate = %v hid the delivered cancellation", err)
		}
		var application *dw.ApplicationError
		if !errors.As(err, &application) || application != cause {
			t.Fatal("the initiating failure is no longer the application failure")
		}
	})
}

func TestSagaRunsOnce(t *testing.T) {
	cause := errors.New("forward failed")
	recorder := &sagaRecorder{failures: map[string]error{"b": errors.New("b failed")}}
	var saga Saga
	recorder.add(&saga, "a", "b")
	first := saga.Compensate(testSagaContext(), cause)
	second := saga.Compensate(testSagaContext(), errors.New("another failure"))
	if first != second || len(recorder.ran) != 1 {
		t.Fatalf("second Compensate = %v after %v, want the first result %v", second, recorder.ran, first)
	}
}

func TestSagaRefusesMisuse(t *testing.T) {
	expectPanic := func(t *testing.T, want string, call func()) {
		t.Helper()
		defer func() {
			if value := recover(); value == nil || !strings.Contains(fmt.Sprint(value), want) {
				t.Fatalf("panic = %v, want %q", value, want)
			}
		}()
		call()
	}
	noop := func(Context) error { return nil }
	t.Run("blank name", func(t *testing.T) {
		expectPanic(t, "requires a name", func() { new(Saga).AddCompensation(" \t", noop) })
	})
	t.Run("nil compensation", func(t *testing.T) {
		expectPanic(t, "release is nil", func() { new(Saga).AddCompensation("release", nil) })
	})
	t.Run("registration after Compensate", func(t *testing.T) {
		var saga Saga
		saga.AddCompensation("release", noop)
		if err := saga.Compensate(testSagaContext(), nil); err != nil {
			t.Fatal(err)
		}
		expectPanic(t, "late registered after Compensate", func() { saga.AddCompensation("late", noop) })
	})
	t.Run("registration during Compensate", func(t *testing.T) {
		var saga Saga
		saga.AddCompensation("release", func(Context) error {
			saga.AddCompensation("nested", noop)
			return nil
		})
		expectPanic(t, "nested registered after Compensate", func() { _ = saga.Compensate(testSagaContext(), nil) })
	})
	t.Run("compensate from a compensation", func(t *testing.T) {
		var saga Saga
		saga.AddCompensation("release", func(ctx Context) error { return saga.Compensate(ctx, nil) })
		expectPanic(t, "called from a compensation", func() { _ = saga.Compensate(testSagaContext(), nil) })
	})
}

func TestSagaStopsWhenTheWorkflowSuspends(t *testing.T) {
	suspended := false
	ctx := Context(workflowcontext.WithInterruption(workflowcontext.New(time.Unix(0, 0)), func() bool { return suspended }))
	suspension := errors.New("workflow suspended at a durable operation")
	var ran []string
	saga := NewSaga(SagaOptions{ContinueOnError: true})
	saga.AddCompensation("first", func(Context) error {
		ran = append(ran, "first")
		return errors.New("must not run after suspension")
	})
	saga.AddCompensation("second", func(Context) error {
		ran = append(ran, "second")
		suspended = true
		return suspension
	})
	if err := saga.Compensate(ctx, errors.New("forward failed")); err != suspension {
		t.Fatalf("Compensate = %v, want the suspension error unchanged", err)
	}
	if !slices.Equal(ran, []string{"second"}) {
		t.Fatalf("ran %v after the workflow suspended", ran)
	}
}

func TestSagaDoesNotCompensateASuspendedForwardStep(t *testing.T) {
	ctx := Context(workflowcontext.WithInterruption(workflowcontext.New(time.Unix(0, 0)), func() bool { return true }))
	suspension := errors.New("workflow suspended at a durable operation")
	recorder := &sagaRecorder{}
	var saga Saga
	recorder.add(&saga, "release")
	if err := saga.Compensate(ctx, suspension); err != suspension || len(recorder.ran) != 0 {
		t.Fatalf("Compensate = %v after running %v", err, recorder.ran)
	}
	saga.AddCompensation("later", func(Context) error { return nil })
}
