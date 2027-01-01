package worker

import (
	"errors"
	"fmt"

	"go.durable-workflow.com/sdk/avro"
)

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

// withoutProtectedText is what the Server is told about err by a worker with a Protector. The text of a failure stays
// readable there, and application code can quote a protected value in it, so only the SDK's own text is sent.
func withoutProtectedText(err error, fixed string) string {
	var uncovered *uncoveredStep
	var oversized *workflowPayloadTooLarge
	switch {
	case errors.As(err, &uncovered):
		return uncovered.Error()
	case errors.As(err, &oversized):
		return oversized.Error()
	}
	return fixed + ". Payload protection doesn't cover the text of the error, so it stays in the worker."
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
