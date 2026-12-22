package worker

import (
	"encoding/json"
	"errors"
	"slices"

	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/internal/workflowcontext"
)

// externalSignalCommand is Native's signal_external_workflow command
// (Server #1134, docs/contracts/signal-external-workflow.md).
const externalSignalCommand = "signal_external_workflow"

// externalSignalStep is one recorded signal_external_workflow command. Native
// records ExternalSignalRequested and its outcome in the completion that
// carries the command, then gives the sender a turn to read it.
type externalSignalStep struct {
	sequence   int
	workflowID string
	runID      string
	name       string
	arguments  avro.Value
	outcome    workflowcontext.ExternalSignalOutcome
}

type externalSignalEvent struct {
	Sequence   int             `json:"sequence"`
	WorkflowID string          `json:"target_workflow_instance_id"`
	RunID      *string         `json:"target_workflow_run_id"`
	SignalName string          `json:"signal_name"`
	Arguments  json.RawMessage `json:"arguments"`
	RequestID  string          `json:"request_id"`
	Outcome    string          `json:"outcome"`
	Reason     *string         `json:"reason"`
	Message    *string         `json:"message"`
}

func recordedExternalSignal(event historyEvent, decode avro.DecodeOptions) (replayStep, error) {
	var request externalSignalEvent
	if json.Unmarshal(event.Payload, &request) != nil || request.Sequence < 1 || request.WorkflowID == "" ||
		request.SignalName == "" || request.RequestID == "" || event.Recorded.IsZero() {
		return replayStep{}, errors.New("invalid recorded external signal request")
	}
	envelope, err := parseReplayEnvelope(request.Arguments)
	if err != nil || envelope.blob == "" {
		return replayStep{}, &workflowHistoryDecodeError{event: event.Kind, sequence: event.Sequence, cause: errors.New("external signal arguments must be an inline Avro envelope")}
	}
	arguments, err := decode.DecodeBlob(envelope.blob)
	if err != nil {
		return replayStep{}, &workflowHistoryDecodeError{event: event.Kind, sequence: event.Sequence, cause: err}
	}
	step := &externalSignalStep{
		sequence: request.Sequence, workflowID: request.WorkflowID, name: request.SignalName, arguments: arguments,
	}
	if request.RunID != nil {
		step.runID = *request.RunID
	}
	return replayStep{external: step}, nil
}

func (step *replayStep) recordExternalSignalOutcome(event historyEvent, sequence int) error {
	signal := step.external
	if signal == nil || !step.resolved.IsZero() || sequence != signal.sequence || event.Recorded.IsZero() {
		return errors.New("external signal outcome does not follow its request")
	}
	var outcome externalSignalEvent
	if json.Unmarshal(event.Payload, &outcome) != nil || outcome.WorkflowID != signal.workflowID || outcome.SignalName != signal.name {
		return errors.New("external signal outcome differs from its request")
	}
	switch {
	case event.Kind == "ExternalSignalDelivered" && outcome.Outcome == "delivered" && outcome.RunID != nil && *outcome.RunID != "":
	case event.Kind == "ExternalSignalFailed" && (outcome.Outcome == "target_not_found" || outcome.Outcome == "target_closed" || outcome.Outcome == "rejected"):
	default:
		return errors.New("external signal history records an unsupported outcome")
	}
	signal.outcome = workflowcontext.ExternalSignalOutcome{Outcome: outcome.Outcome}
	if outcome.RunID != nil {
		signal.outcome.TargetRun = *outcome.RunID
	}
	if outcome.Reason != nil {
		signal.outcome.Reason = *outcome.Reason
	}
	if outcome.Message != nil {
		signal.outcome.Message = *outcome.Message
	}
	step.resolved, step.resolvedAt = event.Recorded, event.Sequence
	return nil
}

func (r *workflowReplay) signalExternal(signal workflowcontext.ExternalSignal, source workflowcontext.Source) (workflowcontext.ExternalSignalOutcome, error) {
	if err := r.canRun(); err != nil {
		return workflowcontext.ExternalSignalOutcome{}, err
	}
	if r.cancellationApplied {
		// Native refuses new commands of this kind during cancellation cleanup.
		return workflowcontext.ExternalSignalOutcome{}, errors.New("external signals are unavailable while the workflow cleans up after cancellation")
	}
	if r.cursor == len(r.steps) {
		if !r.externalSignals && !r.offline {
			r.fault = errors.New("external signals require a Server that advertises signal_external_workflow")
			return workflowcontext.ExternalSignalOutcome{}, r.fault
		}
		return workflowcontext.ExternalSignalOutcome{}, r.yield(&workflowCommand{
			Type: externalSignalCommand, TargetWorkflowID: signal.WorkflowID, TargetRunID: signal.RunID,
			SignalName: signal.SignalName, Arguments: &avroEnvelope{Codec: "avro", Blob: signal.Arguments}, source: source,
		})
	}
	step := r.steps[r.cursor]
	if step.external == nil {
		return workflowcontext.ExternalSignalOutcome{}, r.wrongCommand("external signal", step.kind(), source)
	}
	recorded := step.external
	arguments, err := r.reader.codec.DecodeOptions.DecodeBlob(signal.Arguments)
	if err != nil || recorded.workflowID != signal.WorkflowID || recorded.runID != signal.RunID ||
		recorded.name != signal.SignalName {
		r.fault = shapeMismatch(r.cursor+1, "external signal", "external signal", "recorded_command_detail_mismatch",
			"workflow changed the external signal target or name", source)
		return workflowcontext.ExternalSignalOutcome{}, r.fault
	}
	check := r.reader.arguments
	if found := argumentDifferences(recorded.arguments, arguments, ""); len(found) != 0 &&
		(check == nil || !slices.Contains(check.accepted, signal.SignalName)) {
		r.fault = shapeMismatch(r.cursor+1, "external signal", "external signal", "recorded_command_detail_mismatch",
			check.changed(argumentStepName("signal", signal.SignalName, r.cursor+1), signal.SignalName, found), source)
		return workflowcontext.ExternalSignalOutcome{}, r.fault
	}
	if step.resolved.IsZero() {
		return workflowcontext.ExternalSignalOutcome{}, r.yield(nil)
	}
	if err := r.advance(step.resolved); err != nil {
		return workflowcontext.ExternalSignalOutcome{}, err
	}
	return recorded.outcome, nil
}

// bindExternalSignal binds an external signal to the turn that reads its
// outcome: the one after the turn whose completion recorded it. As for a
// service call, a recorded outcome input (Native 3.65.0 and later) must name
// that turn, and a history without one infers it.
func (projection workflowTurnProjection) bindExternalSignal(step *replayStep, applications map[int]int, turnIndex, lastTurn int) (int, error) {
	resume := projection.commandTurn(step.resolvedAt) + 1
	if step.resolvedAt == 0 || resume <= turnIndex || resume > lastTurn {
		return 0, errors.New("external signal outcome has no later workflow turn")
	}
	if applied, recorded := applications[step.resolvedAt]; recorded {
		if applied != resume {
			return 0, errors.New("external signal outcome is applied on a different workflow turn")
		}
		delete(applications, step.resolvedAt)
	}
	step.resumeTurn = resume
	return resume, nil
}
