package worker

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"go.durable-workflow.com/sdk/avro"
)

type conditionSignal struct {
	receipt     signalPayload
	arguments   *[]avro.Value
	at          time.Time
	sequence    int
	application int
	applied     bool
}

const unsupportedConditionClockReason = "condition_wait_resolution_clock_unsupported"

// UnsupportedConditionClockError identifies recorded condition clock evidence
// that requires a compatible replay worker.
type UnsupportedConditionClockError struct {
	// Sequence is the run history position of the opening or satisfaction.
	Sequence int
}

// Error returns a diagnostic about the replay requirement.
func (err *UnsupportedConditionClockError) Error() string {
	return fmt.Sprintf("unsupported workflow condition resolution clock at history sequence %d", err.Sequence)
}

type conditionStep struct {
	conditionFields
	timerID          string
	deadline         time.Time
	clock            time.Time
	cancelled        bool
	fired            bool
	embeddedTimedOut bool
	keepTimeoutClock bool
	// reopened marks a selection member's false wake: the task that
	// recorded it reopened the same occurrence.
	reopened bool
	// lostWake marks Native's satisfaction of a condition after it lost
	// its selection.
	lostWake      bool
	updateReceipt int
	stream        string
	signal        *conditionSignal
}

func recordedConditionClock(event historyEvent, value json.RawMessage) (time.Time, error) {
	raw := bytes.TrimSpace(value)
	if len(raw) == 0 || bytes.Equal(raw, []byte("null")) {
		return time.Time{}, nil
	}
	var clock struct {
		Schema     string `json:"schema"`
		ResolvedAt string `json:"resolved_at"`
	}
	if err := json.Unmarshal(raw, &clock); err != nil || clock.Schema != "durable-workflow.condition-wait-resolution-clock/v1" {
		return time.Time{}, &UnsupportedConditionClockError{Sequence: event.Sequence}
	}
	const format = "2006-01-02T15:04:05.000000Z"
	at, err := time.Parse(format, clock.ResolvedAt)
	if err != nil || at.IsZero() || at.Format(format) != clock.ResolvedAt {
		return time.Time{}, &UnsupportedConditionClockError{Sequence: event.Sequence}
	}
	return at, nil
}

func newConditionStep(payload stepEvent) (replayStep, error) {
	if payload.ConditionID == "" || payload.Key == "" || payload.Revision == "" ||
		payload.Timeout != nil && *payload.Timeout < 0 {
		return replayStep{}, errors.New("invalid recorded condition wait")
	}
	if payload.Policy != "" && (payload.Policy != "occurrence" || payload.Occurrence == "" || payload.Budget == nil || payload.Timeout == nil || *payload.Budget < *payload.Timeout) ||
		payload.Policy == "" && payload.Budget != nil {
		return replayStep{}, errors.New("invalid recorded condition deadline policy")
	}
	return replayStep{id: payload.ConditionID, condition: &conditionStep{conditionFields: payload.conditionFields}}, nil
}

func (step *replayStep) recordConditionTimer(event historyEvent, payload stepEvent) error {
	wait := step.condition
	if !step.matchesConditionTimer(payload) {
		return errors.New("condition timer does not identify its open wait")
	}
	switch event.Kind {
	case "TimerScheduled":
		if wait.timerID != "" || wait.Timeout == nil || payload.Delay != *wait.Timeout || payload.FireAt.IsZero() || !step.resolved.IsZero() {
			return errors.New("condition timer schedule differs from its open wait")
		}
		wait.timerID, wait.deadline = payload.TimerID, payload.FireAt
	case "TimerFired":
		if wait.timerID != payload.TimerID || wait.Timeout == nil || *wait.Timeout != payload.Delay ||
			!step.resolved.IsZero() || event.Recorded.IsZero() {
			return errors.New("condition timer firing differs from its schedule")
		}
		wait.fired = true
		step.resolved, step.resolvedAt = event.Recorded, event.Sequence
	case "TimerCancelled":
		if wait.timerID != payload.TimerID || step.resolved.IsZero() || wait.fired || wait.cancelled {
			return errors.New("condition timer cancellation differs from its schedule")
		}
		wait.cancelled = true
	default:
		return errors.New("unsupported condition timer history event")
	}
	return nil
}

func (step *replayStep) matchesConditionTimer(payload stepEvent) bool {
	wait := step.condition
	return wait != nil && payload.ConditionID == step.id && payload.TimerID != "" &&
		payload.Occurrence == wait.Occurrence && payload.Key == wait.Key && payload.Revision == wait.Revision
}

func (step *replayStep) recordEmbeddedConditionTimeout(event historyEvent, payload stepEvent) error {
	if !step.matchesConditionTimer(payload) {
		return errors.New("embedded condition timeout does not identify its recorded wait and timer")
	}
	wait := step.condition
	if !wait.fired || wait.embeddedTimedOut || wait.timerID != payload.TimerID ||
		!sameConditionSeconds(wait.Timeout, payload.Timeout) || event.Recorded.IsZero() {
		return errors.New("embedded condition timeout differs from its fired timer")
	}

	// Embedded PHP uses the firing time when it agrees with the timeout
	// record. A separate timeout record or an ordered-input wait keeps
	// the workflow clock at its previous value.
	wait.embeddedTimedOut = true
	wait.keepTimeoutClock = wait.keepTimeoutClock || !step.resolved.Equal(event.Recorded)
	return nil
}

func (step *replayStep) validateCancelledConditionTimeout(payload stepEvent) error {
	if !step.matchesConditionTimer(payload) {
		return errors.New("condition timer does not identify its open wait")
	}
	wait := step.condition
	if wait.timerID != payload.TimerID || wait.Timeout == nil || *wait.Timeout != payload.Delay ||
		wait.deadline.IsZero() || !wait.deadline.Equal(payload.FireAt) || wait.fired || wait.cancelled || step.resolvedAt != 0 {
		return errors.New("workflow timer cancellation differs from its recorded condition timeout")
	}
	return nil
}

func (step *replayStep) recordConditionSignal(ctx context.Context, event historyEvent, payload stepEvent, pending map[string]*conditionSignal, reader replayPayloadReader) error {
	wait := step.condition
	if !step.resolved.IsZero() {
		return errors.New("signal event follows a resolved condition wait")
	}
	switch event.Kind {
	case "SignalReceived":
		if payload.SignalID == "" || payload.SignalName == "" || payload.CommandID == "" ||
			payload.RunID == "" || payload.WorkflowID == "" || event.Recorded.IsZero() || pending[payload.SignalID] != nil {
			return errors.New("invalid signal receipt for a condition wait")
		}
		pending[payload.SignalID] = &conditionSignal{receipt: payload.signalPayload, at: event.Recorded, sequence: event.Sequence}
	case "MessageCursorAdvanced":
		if wait.stream != "" || payload.Stream == "" || payload.Previous == nil || payload.Position <= *payload.Previous {
			return errors.New("invalid input cursor for a condition wait")
		}
		wait.stream = payload.Stream
	case "SignalApplied":
		input := pending[payload.SignalID]
		if wait.signal != nil || input == nil || wait.stream != "instance:"+input.receipt.WorkflowID || payload.SignalName != input.receipt.SignalName ||
			payload.CommandID != input.receipt.CommandID || len(payload.Value) == 0 {
			return errors.New("applied condition signal does not match its receipt")
		}
		arguments, protected, err := reader.signalArguments(ctx, input.receipt.Arguments)
		if err != nil {
			return &workflowHistoryDecodeError{event: "SignalReceived", sequence: input.sequence, reason: "payload_type_mismatch", cause: err}
		}
		// Native records true as the application value for a signal with no
		// arguments. The registered handler still receives its unit input.
		received := avro.Bool(true)
		switch len(arguments) {
		case 1:
			received = arguments[0]
		case 0:
		default:
			return errors.New("Go condition signals support at most one input argument")
		}
		matches, err := reader.matchesSignalApplication(ctx, input.receipt.Arguments, payload.Value, received, protected)
		if err != nil {
			return &workflowHistoryDecodeError{event: event.Kind, sequence: event.Sequence, reason: "payload_type_mismatch", cause: err}
		}
		if !matches {
			return errors.New("applied condition signal differs from its receipt")
		}
		wait.signal = input
		input.arguments = &arguments
		input.application = event.Sequence
		input.applied = true
		delete(pending, payload.SignalID)
	case "ConditionWaitSatisfied":
		if payload.ConditionID != step.id || payload.Occurrence != wait.Occurrence || payload.Key != wait.Key ||
			payload.Revision != wait.Revision || payload.TimerID != wait.timerID || !sameConditionSeconds(payload.Timeout, wait.Timeout) {
			return errors.New("condition satisfaction differs from its open wait")
		}
		clock, err := recordedConditionClock(event, payload.ConditionClock)
		if err != nil {
			return err
		}
		if payload.InputReceiptSequence != 0 {
			if payload.InputReceiptSequence < 1 || payload.InputReceiptSequence >= event.Sequence ||
				event.Recorded.IsZero() || wait.signal != nil || wait.stream != "" ||
				payload.ConditionSignalID != "" || payload.SignalName != "" {
				return errors.New("condition satisfaction has conflicting input history")
			}
			wait.updateReceipt = payload.InputReceiptSequence
			wait.clock = clock
			step.resolved, step.resolvedAt = event.Recorded, event.Sequence
			return nil
		}
		input := wait.signal
		if input == nil {
			// Native can consume a signal through a condition wait without
			// writing SignalApplied when the run has no captured signal contract.
			input = pending[payload.ConditionSignalID]
		}
		if input == nil || payload.ConditionSignalID != input.receipt.SignalID ||
			payload.SignalName != input.receipt.SignalName || wait.stream != "instance:"+input.receipt.WorkflowID {
			return errors.New("condition satisfaction differs from its open wait or applied signal")
		}
		wait.signal = input
		wait.clock = clock
		wait.reopened = payload.ConditionReopened
		if input.application == 0 {
			input.application = event.Sequence
		}
		input.applied = true
		delete(pending, input.receipt.SignalID)
		step.resolved, step.resolvedAt = input.at, event.Sequence
	}
	return nil
}

func (step *replayStep) acceptConditionSignal(claim *claimedSignal, pending map[string]*conditionSignal, resolvesWait bool) error {
	input := pending[claim.ID]
	wait := step.condition
	if input == nil || wait.signal != nil || !step.resolved.IsZero() || input.receipt.RunID != claim.Run ||
		input.receipt.SignalName != claim.Name || input.receipt.CommandID != claim.Command {
		return errors.New("condition signal claim does not match a pending receipt")
	}
	matches, err := sameSignalEnvelope(input.receipt.Arguments, claim.Arguments)
	if err != nil || !matches {
		return errors.New("condition signal claim does not match a pending receipt")
	}
	wait.signal = input
	if resolvesWait {
		step.resolved, step.resolvedAt = input.at, input.sequence
	}
	return nil
}

// recordSelectionConditionTimer records a selection condition's timeout
// timer. A condition that lost its selection keeps its timer, which can
// fire or close with the run.
func (step *replayStep) recordSelectionConditionTimer(event historyEvent, payload stepEvent) error {
	if step.condition == nil {
		return errors.New("condition timer does not identify a selection condition wait")
	}
	if step.lostSelection() && step.resolved.IsZero() && event.Kind == "TimerCancelled" {
		wait := step.condition
		if !step.matchesConditionTimer(payload) || wait.timerID != payload.TimerID || wait.fired || wait.cancelled {
			return errors.New("condition timer cancellation differs from its schedule")
		}
		wait.cancelled = true
		return nil
	}
	return step.recordConditionTimer(event, payload)
}

// recordLostConditionWake checks Native's satisfaction of a condition that
// lost its selection.
func (step *replayStep) recordLostConditionWake(payload stepEvent) error {
	wait := step.condition
	if payload.ConditionID != step.id || payload.Occurrence != wait.Occurrence || payload.Key != wait.Key ||
		payload.Revision != wait.Revision || wait.lostWake {
		return errors.New("condition satisfaction differs from its losing selection wait")
	}
	wait.lostWake = true
	return nil
}
