package workflow_test

import (
	"context"
	"errors"
	"fmt"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/worker"
	"go.durable-workflow.com/sdk/workflow"
)

// These examples run without a Server, and their waits take no time.

type order struct{ ID string }

var (
	start = time.Date(2027, 1, 4, 9, 0, 0, 0, time.UTC)

	reserve = dw.Activity[order, string]("reserve")
	release = dw.Activity[order, string]("release")
	charge  = dw.Activity[order, string]("charge")
	approve = dw.Signal[order]("approve")
	fulfill = dw.Workflow[order, string]("fulfill")
	ship    = dw.Workflow[order, string]("ship")
)

// register registers fulfill with fakes of the activities. The payment of
// order-2 is refused.
func register(code func(workflow.Context, order) (string, error)) *worker.Registry {
	registry := &worker.Registry{}
	fake := func(done string) func(context.Context, order) (string, error) {
		return func(_ context.Context, input order) (string, error) {
			if done == "charged" && input.ID == "order-2" {
				return "", &dw.ApplicationError{Type: "CardRefused", Message: "the card was refused", NonRetryable: true}
			}
			fmt.Println(done, input.ID)
			return done, nil
		}
	}
	if err := errors.Join(
		worker.RegisterWorkflow(registry, fulfill, code),
		worker.RegisterActivity(registry, reserve, fake("reserved")),
		worker.RegisterActivity(registry, release, fake("released")),
		worker.RegisterActivity(registry, charge, fake("charged")),
	); err != nil {
		panic(err)
	}
	return registry
}

// Run two activities at once, and wait for both.
func ExampleParallel() {
	registry := register(func(ctx workflow.Context, input order) (string, error) {
		done, err := workflow.Parallel(ctx,
			func(ctx workflow.Context) (string, error) { return workflow.CallActivity(ctx, reserve, input) },
			func(ctx workflow.Context) (string, error) { return workflow.CallActivity(ctx, charge, input) },
		)
		return fmt.Sprint(done), err
	})
	run, err := worker.RunWorkflowInProcess(context.Background(), registry, fulfill, order{"order-1"}, start)
	fmt.Println(run.Result, err)
	// Output:
	// reserved order-1
	// charged order-1
	// [reserved charged] <nil>
}

// Wait for an approval or for the delivery, whichever comes first.
func ExampleSelect() {
	registry := register(func(ctx workflow.Context, input order) (string, error) {
		approval, err := workflow.PrepareSignal(approve)
		if err != nil {
			return "", err
		}
		delivery, err := workflow.PrepareChildWorkflow(ship, input)
		if err != nil {
			return "", err
		}
		first, err := workflow.Select(ctx, approval, delivery)
		if err != nil {
			return "", err
		}
		if first.Index() == 0 {
			return "approved", nil
		}
		return "shipped", nil
	})
	if err := worker.RegisterSignal(registry, fulfill, approve, func(workflow.Context, order) error { return nil }); err != nil {
		panic(err)
	}
	run, err := worker.RunWorkflowInProcess(context.Background(), registry, fulfill, order{"order-1"}, start,
		worker.InProcessNeverFinishes(ship),
		worker.InProcessSignal(approve, order{"order-1"}, time.Hour))
	fmt.Println(run.Result, err)
	// Output: approved <nil>
}

// Wait until two people have approved, but not longer than a day.
func ExampleAwaitCondition() {
	type approvals struct{ count int }
	registry := register(func(ctx workflow.Context, input order) (string, error) {
		state := &approvals{}
		ctx = workflow.WithValue(ctx, "approvals", state)
		approved, err := workflow.AwaitCondition(ctx,
			workflow.ConditionOptions{Key: "approved", Revision: "1", Timeout: 24 * time.Hour},
			func() bool { return state.count == 2 })
		if err != nil {
			return "", err
		}
		if !approved {
			return "expired", nil
		}
		return workflow.CallActivity(ctx, charge, input)
	})
	if err := worker.RegisterSignal(registry, fulfill, approve, func(ctx workflow.Context, _ order) error {
		ctx.Value("approvals").(*approvals).count++
		return nil
	}); err != nil {
		panic(err)
	}
	once := worker.InProcessSignal(approve, order{"order-1"}, time.Hour)
	twice := worker.InProcessSignal(approve, order{"order-1"}, 2*time.Hour)
	run, err := worker.RunWorkflowInProcess(context.Background(), registry, fulfill, order{"order-1"}, start, once, twice)
	fmt.Println(run.Result, err)
	run, err = worker.RunWorkflowInProcess(context.Background(), registry, fulfill, order{"order-1"}, start, once)
	fmt.Println(run.Result, err)
	// Output:
	// charged order-1
	// charged <nil>
	// expired <nil>
}

// Start another workflow, and wait for its result.
func ExampleCallChildWorkflow() {
	registry := register(func(ctx workflow.Context, input order) (string, error) {
		return workflow.CallChildWorkflow(ctx, ship, input)
	})
	run, err := worker.RunWorkflowInProcess(context.Background(), registry, fulfill, order{"order-1"}, start,
		worker.InProcessChild(ship, func(_ context.Context, input order) (string, error) { return "shipped " + input.ID, nil }))
	fmt.Println(run.Result, err)
	// Output: shipped order-1 <nil>
}

// Undo the steps that are done when a later one fails.
func ExampleSaga() {
	registry := register(func(ctx workflow.Context, input order) (string, error) {
		saga := workflow.NewSaga(workflow.SagaOptions{})
		if _, err := workflow.CallActivity(ctx, reserve, input); err != nil {
			return "", err
		}
		saga.AddCompensation("release", func(ctx workflow.Context) error {
			_, err := workflow.CallActivity(ctx, release, input)
			return err
		})
		if _, err := workflow.CallActivity(ctx, charge, input); err != nil {
			return "", saga.Compensate(ctx, err)
		}
		return "fulfilled", nil
	})
	_, err := worker.RunWorkflowInProcess(context.Background(), registry, fulfill, order{"order-2"}, start)
	var failed *dw.ActivityError
	fmt.Println(errors.As(err, &failed), failed.ActivityType)
	// Output:
	// reserved order-2
	// released order-2
	// true charge
}

// Clean up when the run is cancelled, then return the error.
func ExampleCancellationError() {
	registry := register(func(ctx workflow.Context, input order) (string, error) {
		if _, err := workflow.CallActivity(ctx, reserve, input); err != nil {
			return "", err
		}
		if _, err := workflow.AwaitSignal(ctx, approve); err != nil {
			var cancelled *workflow.CancellationError
			if errors.As(err, &cancelled) {
				if _, failed := workflow.CallActivity(ctx, release, input); failed != nil {
					return "", failed
				}
			}
			return "", err
		}
		return workflow.CallActivity(ctx, charge, input)
	})
	if err := worker.RegisterSignal(registry, fulfill, approve, func(workflow.Context, order) error { return nil }); err != nil {
		panic(err)
	}
	_, err := worker.RunWorkflowInProcess(context.Background(), registry, fulfill, order{"order-1"}, start,
		worker.InProcessCancellation("the customer withdrew", time.Hour))
	var cancelled *workflow.CancellationError
	fmt.Println(errors.As(err, &cancelled), cancelled.Reason)
	// Output:
	// reserved order-1
	// released order-1
	// true the customer withdrew
}

// Finish a charge that has started, although the run is cancelled meanwhile.
func ExampleWithCancellationScope() {
	registry := register(func(ctx workflow.Context, input order) (string, error) {
		options := workflow.CancellationScopeOptions{Shielded: true}
		err := workflow.WithCancellationScope(ctx, options, func(ctx workflow.Context, _ *workflow.CancellationScope) error {
			if err := workflow.Sleep(ctx, time.Minute); err != nil {
				return err
			}
			_, err := workflow.CallActivity(ctx, charge, input)
			return err
		})
		if err != nil {
			return "", err
		}
		_, err = workflow.AwaitSignal(ctx, approve)
		return "", err
	})
	if err := worker.RegisterSignal(registry, fulfill, approve, func(workflow.Context, order) error { return nil }); err != nil {
		panic(err)
	}
	_, err := worker.RunWorkflowInProcess(context.Background(), registry, fulfill, order{"order-1"}, start,
		worker.InProcessCancellation("the customer withdrew", time.Second))
	var cancelled *workflow.CancellationError
	fmt.Println(errors.As(err, &cancelled))
	// Output:
	// charged order-1
	// true
}

// Undo a step after the run was cancelled inside a scope. The compensation needs no
// shield. RunWorkflowInProcess can't cancel a run inside a scope, so test this
// with a Server.
func ExampleWithCancellationScope_cleanup() {
	_ = register(func(ctx workflow.Context, input order) (string, error) {
		saga := workflow.NewSaga(workflow.SagaOptions{})
		if _, err := workflow.CallActivity(ctx, reserve, input); err != nil {
			return "", err
		}
		saga.AddCompensation("release", func(ctx workflow.Context) error {
			_, err := workflow.CallActivity(ctx, release, input)
			return err
		})
		err := workflow.WithCancellationScope(ctx, workflow.CancellationScopeOptions{}, func(ctx workflow.Context, _ *workflow.CancellationScope) error {
			_, err := workflow.AwaitSignal(ctx, approve)
			return err
		})
		if err != nil {
			return "", saga.Compensate(ctx, err)
		}
		return workflow.CallActivity(ctx, charge, input)
	})
}

// Start the next run with an empty history once a day's work is done.
func ExampleContinueAsNew() {
	registry := register(func(ctx workflow.Context, input order) (string, error) {
		if _, err := workflow.CallActivity(ctx, charge, input); err != nil {
			return "", err
		}
		if input.ID == "order-3" {
			return "done", nil
		}
		if err := workflow.Sleep(ctx, 24*time.Hour); err != nil {
			return "", err
		}
		return "", workflow.ContinueAsNew(ctx, order{"order-3"})
	})
	run, err := worker.RunWorkflowInProcess(context.Background(), registry, fulfill, order{"order-1"}, start)
	fmt.Println(run.Result, err)
	// Output:
	// charged order-1
	// charged order-3
	// done <nil>
}
