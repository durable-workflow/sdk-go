package worker

import (
	"fmt"

	"go.durable-workflow.com/sdk/avro"
)

// endsRun is a fault that no other try of the task can help with, so the run
// fails instead of standing still.
type endsRun interface {
	error
	endsRun()
}

// impossibleStep ends a run at a new step whose options can never work, if
// its call can't return an error to the workflow.
type impossibleStep struct{ message string }

func (err *impossibleStep) Error() string { return err.message }
func (*impossibleStep) endsRun()          {}

// refuseImpossible ends the run at a new step.
func (r *workflowReplay) refuseImpossible(message string) error {
	if r.observing {
		return r.yield(nil)
	}
	r.fault = &impossibleStep{message: message}
	return r.fault
}

func (*uncoveredStep) endsRun() {}

// uncoveredStep ends a run whose workflow asks for a step that payload
// protection doesn't cover. Its payload would leave the worker readable. A
// retry of the task can't change that, so the run fails.
type uncoveredStep struct {
	steps string
	verb  string
}

func (err *uncoveredStep) Error() string {
	return fmt.Sprintf("Payload protection doesn't cover %s, so this workflow can't %s one while protection is on.", err.steps, err.verb)
}

func (err *uncoveredStep) Unwrap() error {
	return &avro.Error{Code: avro.CodePayloadEnvelopeUnsupported, Message: err.steps + " do not support payload protection"}
}

// refuseUncovered ends the run at a new step that payload protection doesn't
// cover. It returns nil for a worker without protection.
func (r *workflowReplay) refuseUncovered(steps, verb string) error {
	if r.reader.codec.Protector == nil {
		return nil
	}
	if r.observing {
		return r.yield(nil)
	}
	r.fault = &uncoveredStep{steps: steps, verb: verb}
	return r.fault
}
