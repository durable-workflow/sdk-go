package worker_test

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/worker"
	"go.durable-workflow.com/sdk/workflow"
)

type sagaStep struct{ Name string }

// TestInProcessSagaCompensatesThroughActivities runs a saga on the replay
// engine. Each compensation activity suspends the workflow at a new task, the
// run fails with the initiating application failure, and the history replays.
func TestInProcessSagaCompensatesThroughActivities(t *testing.T) {
	ref := dw.Workflow[dw.Unit, string]("test.saga")
	book := dw.Activity[sagaStep, string]("test.book")
	cancel := dw.Activity[sagaStep, string]("test.cancel")
	declined := &dw.ApplicationError{Type: "trip.declined", Message: "payment declined", NonRetryable: true}
	refundClosed := errors.New("refund ledger closed")

	for _, continueOnError := range []bool{false, true} {
		t.Run(map[bool]string{false: "stop at first failure", true: "continue on error"}[continueOnError], func(t *testing.T) {
			var mu sync.Mutex
			var cancelled []string
			flightCompensations := 0
			var registry worker.Registry
			if err := worker.RegisterActivity(&registry, book, func(_ context.Context, step sagaStep) (string, error) {
				return step.Name + "-booked", nil
			}); err != nil {
				t.Fatal(err)
			}
			if err := worker.RegisterActivity(&registry, cancel, func(_ context.Context, step sagaStep) (string, error) {
				mu.Lock()
				defer mu.Unlock()
				cancelled = append(cancelled, step.Name)
				return step.Name + "-cancelled", nil
			}); err != nil {
				t.Fatal(err)
			}
			workflowFn := func(ctx workflow.Context, _ dw.Unit) (string, error) {
				saga := workflow.NewSaga(workflow.SagaOptions{ContinueOnError: continueOnError})
				for _, name := range []string{"flight", "hotel", "car"} {
					if _, err := workflow.CallActivity(ctx, book, sagaStep{Name: name}); err != nil {
						return "", saga.Compensate(ctx, err)
					}
					saga.AddCompensation("cancel-"+name, func(ctx workflow.Context) error {
						if name == "flight" {
							flightCompensations++
						}
						if _, err := workflow.CallActivity(ctx, cancel, sagaStep{Name: name}); err != nil {
							return err
						}
						if name == "hotel" {
							return refundClosed
						}
						return nil
					})
				}
				return "", saga.Compensate(ctx, declined)
			}
			if err := worker.RegisterWorkflow(&registry, ref, workflowFn); err != nil {
				t.Fatal(err)
			}
			run, err := worker.RunWorkflowInProcess(t.Context(), &registry, ref, dw.Unit{}, time.Unix(0, 0))
			want := []string{"car", "hotel", "flight"}
			if !continueOnError {
				want = want[:2]
			}
			if !slices.Equal(cancelled, want) {
				t.Fatalf("cancelled %v, want %v", cancelled, want)
			}
			var failed *workflow.SagaCompensationError
			if !errors.As(err, &failed) || failed.Cause != declined || len(failed.Failures) != 1 ||
				failed.Failures[0] != (workflow.SagaCompensationFailure{Name: "cancel-hotel", RegistrationOrder: 2, Err: refundClosed}) {
				t.Fatalf("run returned %v", err)
			}
			var bundle struct {
				Workflow struct {
					Status string `json:"status"`
				} `json:"workflow"`
				Events []struct {
					Type    string `json:"type"`
					Payload struct {
						ActivityType  string `json:"activity_type"`
						ExceptionType string `json:"exception_type"`
						Message       string `json:"message"`
					} `json:"payload"`
				} `json:"history_events"`
			}
			if err := json.Unmarshal(run.History, &bundle); err != nil {
				t.Fatal(err)
			}
			var scheduled []string
			for _, event := range bundle.Events {
				if event.Type == "ActivityScheduled" {
					scheduled = append(scheduled, event.Payload.ActivityType)
				}
			}
			if wantScheduled := 3 + len(want); len(scheduled) != wantScheduled {
				t.Fatalf("scheduled %v, want %d activities and nothing else", scheduled, wantScheduled)
			}
			terminal := bundle.Events[len(bundle.Events)-1]
			if bundle.Workflow.Status != "failed" || terminal.Type != "WorkflowFailed" ||
				terminal.Payload.ExceptionType != declined.Type || terminal.Payload.Message != declined.Message {
				t.Fatalf("run closed %s with %+v, want the initiating application failure", bundle.Workflow.Status, terminal)
			}
			// A suspended attempt never reaches a later compensation: the
			// flight compensation runs once to schedule its activity and
			// once to read its result, and never in the stopping saga.
			if wantFlight := map[bool]int{false: 0, true: 2}[continueOnError]; flightCompensations != wantFlight {
				t.Fatalf("flight compensation ran %d times, want %d", flightCompensations, wantFlight)
			}
			calls := len(cancelled)
			if err := worker.ReplayExport(t.Context(), &registry, run.History); err != nil {
				t.Fatalf("replay saga history: %v", err)
			}
			if len(cancelled) != calls {
				t.Fatal("offline replay called a compensation activity")
			}
		})
	}
}
