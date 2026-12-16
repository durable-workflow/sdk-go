package workflow

import (
	_ "embed"
	"encoding/json"
	"errors"
	"slices"
	"testing"
)

// formalCompensationVectors are printed by the Lean model of saga
// compensation in durable-workflow/server (formal/DurableWorkflow/Compensation,
// `lake exe vectors compensation`), which proves the order, the stop at the
// first failure and the single unwind these scenarios check. Copy the file
// from the server's formal/vectors/compensation-v1.json when it changes.
//
//go:embed testdata/formal-compensation-v1.json
var formalCompensationVectors []byte

type formalCompensationStep struct {
	Op              string `json:"op"`
	Name            string `json:"name"`
	Expect          string `json:"expect"`
	Fails           []int  `json:"fails"`
	ContinueOnError bool   `json:"continue_on_error"`
	ExpectRan       []int  `json:"expect_ran"`
	ExpectFailed    []int  `json:"expect_failed"`
}

func TestSagaFollowsTheFormalCompensationModel(t *testing.T) {
	var vectors struct {
		Schema    string `json:"fixture_schema"`
		Scenarios []struct {
			ID              string                   `json:"id"`
			ContinueOnError bool                     `json:"continue_on_error"`
			Steps           []formalCompensationStep `json:"steps"`
		} `json:"scenarios"`
	}
	if err := json.Unmarshal(formalCompensationVectors, &vectors); err != nil {
		t.Fatal(err)
	}
	if vectors.Schema != "durable-workflow.formal-compensation/v1" || len(vectors.Scenarios) == 0 {
		t.Fatalf("unexpected vectors %q with %d scenarios", vectors.Schema, len(vectors.Scenarios))
	}
	for _, scenario := range vectors.Scenarios {
		t.Run(scenario.ID, func(t *testing.T) {
			saga := NewSaga(SagaOptions{ContinueOnError: scenario.ContinueOnError})
			var ran []int
			var fails []int
			registered := 0
			cause := errors.New("forward step failed")
			for index, step := range scenario.Steps {
				switch step.Op {
				case "add":
					got := addFormalCompensation(saga, step.Name, registered+1, &ran, &fails)
					if got != step.Expect {
						t.Fatalf("step %d: add %s was %s, the model says %s", index, step.Name, got, step.Expect)
					}
					if got == "registered" {
						registered++
					}
				case "compensate":
					if step.ContinueOnError != scenario.ContinueOnError {
						t.Fatalf("step %d: options differ within one saga", index)
					}
					fails = step.Fails
					err := saga.Compensate(testSagaContext(), cause)
					if !slices.Equal(nonNil(ran), nonNil(step.ExpectRan)) {
						t.Fatalf("step %d: ran %v, the model says %v", index, ran, step.ExpectRan)
					}
					failed := []int{}
					var compensation *SagaCompensationError
					if errors.As(err, &compensation) {
						for _, failure := range compensation.Failures {
							failed = append(failed, failure.RegistrationOrder)
						}
						if compensation.Cause != cause {
							t.Fatalf("step %d: lost the initiating failure: %v", index, err)
						}
					} else if err != cause {
						t.Fatalf("step %d: returned %v, want the initiating failure", index, err)
					}
					if !slices.Equal(failed, nonNil(step.ExpectFailed)) {
						t.Fatalf("step %d: failed %v, the model says %v", index, failed, step.ExpectFailed)
					}
				default:
					t.Fatalf("step %d: unknown op %q", index, step.Op)
				}
			}
		})
	}
}

// addFormalCompensation registers a compensation that records its
// registration order when it runs and fails when the step lists that order.
// A registration the Saga refuses panics; that is the model's "refused".
func addFormalCompensation(saga *Saga, name string, order int, ran, fails *[]int) (outcome string) {
	defer func() {
		if recover() != nil {
			outcome = "refused"
		}
	}()
	saga.AddCompensation(name, func(Context) error {
		*ran = append(*ran, order)
		if slices.Contains(*fails, order) {
			return errors.New(name + " failed")
		}
		return nil
	})
	return "registered"
}

func nonNil(values []int) []int {
	if values == nil {
		return []int{}
	}
	return values
}
