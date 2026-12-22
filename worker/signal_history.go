package worker

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"time"

	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/internal/workflowcontext"
	payloadcodec "go.durable-workflow.com/sdk/payload"
)

type claimedSignal struct {
	ResumeKind string          `json:"resume_source_kind"`
	Name       string          `json:"signal_name"`
	ID         string          `json:"workflow_signal_id"`
	Command    string          `json:"workflow_command_id"`
	Arguments  json.RawMessage `json:"signal_arguments"`
	Run        string          `json:"-"`
}

type signalPayload struct {
	SignalName string          `json:"signal_name"`
	WaitID     string          `json:"signal_wait_id"`
	SignalID   string          `json:"signal_id"`
	CommandID  string          `json:"workflow_command_id"`
	RunID      string          `json:"workflow_run_id"`
	WorkflowID string          `json:"workflow_instance_id"`
	Arguments  json.RawMessage `json:"arguments"`
	Value      json.RawMessage `json:"value"`
	Stream     string          `json:"stream_key"`
	Previous   *int            `json:"previous_position"`
	Position   int             `json:"new_position"`
}

type signalStep struct {
	index              int
	name               string
	received           time.Time
	event              signalPayload
	input              avro.Value
	protected          bool
	advanced           bool
	pendingApplication bool
	// keptApplied records the application of a kept signal (keptSignal).
	keptApplied     bool
	receiptSequence int
	// opened and openedSequence record when a wait that took a buffered
	// receipt opened. The wait can't resolve before it opened.
	opened         time.Time
	openedSequence int
}

// resolution is when the signal resolved its wait: the receipt, or the
// opening of a wait that took a buffered receipt.
func (signal *signalStep) resolution() (time.Time, int) {
	if signal.opened.After(signal.received) {
		return signal.opened, max(signal.receiptSequence, signal.openedSequence)
	}
	return signal.received, max(signal.receiptSequence, signal.openedSequence)
}

func (step *replayStep) recordSignal(ctx context.Context, event historyEvent, payload stepEvent, reader replayPayloadReader) error {
	kind, at := event.Kind, event.Recorded
	signal := step.signal
	if signal == nil || !step.resolved.IsZero() {
		return errors.New("signal event does not match a pending signal wait")
	}

	switch kind {
	case "SignalReceived":
		if payload.WaitID != step.id || payload.SignalName != signal.name || payload.SignalID == "" ||
			payload.CommandID == "" || payload.RunID == "" || payload.WorkflowID == "" ||
			at.IsZero() || !signal.received.IsZero() {
			return errors.New("signal receipt does not match its open wait")
		}
		arguments, protected, err := reader.signalArguments(ctx, payload.Arguments)
		if err != nil {
			return &workflowHistoryDecodeError{event: kind, sequence: event.Sequence, cause: err}
		}
		if len(arguments) != 1 {
			return &workflowHistoryDecodeError{event: kind, sequence: event.Sequence, cause: errors.New("Go signals require exactly one input argument")}
		}
		signal.event, signal.received, signal.input = payload.signalPayload, at, arguments[0]
		signal.protected = protected
		signal.receiptSequence = event.Sequence
	case "MessageCursorAdvanced":
		if signal.received.IsZero() || signal.advanced || payload.Previous == nil ||
			payload.Position <= *payload.Previous || payload.Stream != "instance:"+signal.event.WorkflowID {
			return errors.New("input cursor does not match its received signal")
		}
		signal.advanced = true
	case "SignalApplied":
		if !signal.advanced || payload.Index != signal.index || payload.WaitID != step.id ||
			payload.SignalName != signal.name || payload.SignalID != signal.event.SignalID ||
			payload.CommandID != signal.event.CommandID || len(payload.Value) == 0 {
			return errors.New("applied signal does not match its received signal")
		}
		matches, err := reader.matchesSignalApplication(ctx, signal.event.Arguments, payload.Value, signal.input, signal.protected)
		if err != nil {
			return &workflowHistoryDecodeError{event: kind, sequence: event.Sequence, cause: err}
		}
		if !matches {
			return errors.New("applied signal input differs from its received arguments")
		}
		step.resolved, _ = signal.resolution()
	}
	return nil
}

func (r *workflowReplay) awaitSignal(name string, destination any, source workflowcontext.Source) error {
	_, err := r.awaitSignalReceipt(name, destination, source)
	return err
}

// awaitSignalReceipt is awaitSignal that also returns the history sequence
// of the SignalReceived event it bound.
func (r *workflowReplay) awaitSignalReceipt(name string, destination any, source workflowcontext.Source) (int, error) {
	if err := r.canRun(); err != nil {
		return 0, err
	}
	scope := r.takeScope()
	if scope != rootScope && !r.hasDeliveredSignal(name) {
		// A signal delivered earlier opens no wait, so it needs no member.
		if err := r.scopeMember(scope, signalWaitMember); err != nil {
			return 0, err
		}
	}
	if err := r.beforeSchedule("signal", scope, source); err != nil {
		return 0, err
	}
	if delivery := r.takeDeliveredSignal(name); delivery != nil {
		arguments, err := r.deliveryArguments(delivery)
		if err == nil && len(arguments) != 1 {
			err = errors.New("Go signals require exactly one input argument")
		}
		if err == nil {
			err = arguments[0].Decode(destination)
		}
		if err != nil {
			r.fault = &workflowHistoryDecodeError{
				event: "SignalReceived", sequence: delivery.receiptSequence, reason: "payload_type_mismatch",
				value: signalValue(name, destination), cause: err,
			}
			return 0, r.fault
		}
		return delivery.receiptSequence, nil
	}
	if r.cursor == len(r.steps) {
		return 0, r.yield(&workflowCommand{
			Type: "open_signal_wait", Sequence: r.nextSequence(), SignalName: name, source: source,
			scopeCommand: memberScope(scope),
		})
	}
	step := r.steps[r.cursor]
	if step.signal == nil {
		return 0, r.wrongCommand("signal", step.kind(), source)
	}
	if step.signal.name != name {
		r.fault = shapeMismatch(r.cursor+1, "signal "+name, "signal "+step.signal.name,
			"signal_wait_identity_mismatch", "workflow changed the signal name", source)
		return 0, r.fault
	}
	if err := r.sameScope(step, scope, "signal", source); err != nil {
		return 0, err
	}
	if err := r.atWait(step, "signal", source); err != nil {
		return 0, err
	}
	if step.waitStop != nil {
		return 0, r.raiseStoppedWait(step)
	}
	if step.resolved.IsZero() {
		return 0, r.yield(nil)
	}
	if err := step.signal.input.Decode(destination); err != nil {
		// The applied event confirms the receipt's argument value.
		r.fault = &workflowHistoryDecodeError{
			event: "SignalReceived", sequence: step.signal.receiptSequence, reason: "payload_type_mismatch",
			value: signalValue(name, destination), cause: err,
		}
		return 0, r.fault
	}
	return step.signal.receiptSequence, r.advance(step.resolved)
}

func (step *replayStep) acceptClaimedSignal(claim *claimedSignal) error {
	signal := step.signal
	if signal == nil || signal.received.IsZero() || !step.resolved.IsZero() ||
		signal.event.RunID != claim.Run || signal.name != claim.Name ||
		signal.event.SignalID != claim.ID || signal.event.CommandID != claim.Command {
		return errors.New("signal claim does not match the received input for its wait")
	}
	matches, err := sameSignalEnvelope(signal.event.Arguments, claim.Arguments)
	if err != nil || !matches {
		return errors.New("signal claim does not match the received input for its wait")
	}
	signal.pendingApplication = true
	step.resolved, step.resolvedAt = signal.resolution()
	return nil
}

func (reader replayPayloadReader) signalArguments(ctx context.Context, arguments json.RawMessage) ([]avro.Value, bool, error) {
	envelope, err := parseReplayEnvelope(arguments)
	if err != nil {
		return nil, false, err
	}
	value, blob, err := reader.openEnvelope(ctx, payloadcodec.SignalInput, envelope)
	if err != nil {
		return nil, false, err
	}
	items, ok := value.Items()
	if !ok {
		return nil, false, errors.New("signal arguments must be an Avro array")
	}
	if reader.codec.Protector == nil || len(blob) < 16 {
		return items, false, nil
	}
	// The first four base64 groups contain the complete Avro frame header.
	var header [12]byte
	n, err := base64.StdEncoding.Decode(header[:], []byte(blob[:16]))
	return items, err == nil && avro.IsProtectedValue(header[:n]), nil
}

func sameSignalEnvelope(left, right json.RawMessage) (bool, error) {
	original, err := parseReplayEnvelope(left)
	if err != nil {
		return false, err
	}
	other, err := parseReplayEnvelope(right)
	return err == nil && original == other, err
}

func (reader replayPayloadReader) matchesSignalApplication(ctx context.Context, arguments, applied json.RawMessage, received avro.Value, protected bool) (bool, error) {
	if protected {
		// Native reuses the full, already authenticated signal arguments
		// as its application value, including the original object reference.
		return sameSignalEnvelope(arguments, applied)
	}
	value, err := reader.readEnvelope(ctx, payloadcodec.SignalInput, applied)
	return err == nil && value.Equal(received), err
}

// bufferedSignalWait is the prefix of the wait identity Native gives a signal
// that arrives while no wait for its name is open. A later wait for that name
// takes the identity and receives the signal.
const bufferedSignalWait = "signal-command:"

// bufferedSignal is a signal receipt recorded before the wait that takes it.
type bufferedSignal struct {
	event   historyEvent
	payload stepEvent
}

// bufferedSignalReceipt reports whether a SignalReceived event waits for a
// later wait rather than resolving the last recorded one. An open condition
// wait keeps its existing pending-signal handling.
func bufferedSignalReceipt(steps []replayStep, receipt signalPayload) bool {
	if !strings.HasPrefix(receipt.WaitID, bufferedSignalWait) {
		return false
	}
	return openConditionStep(steps) < 0
}

// bufferSignal keeps a receipt until a signal wait takes its identity. A
// condition wait opened later reads it from the shared pending receipts.
func bufferSignal(event historyEvent, payload stepEvent, pending map[string]*conditionSignal) (bufferedSignal, error) {
	receipt := payload.signalPayload
	if receipt.SignalID == "" || receipt.SignalName == "" || receipt.CommandID == "" || receipt.RunID == "" ||
		receipt.WorkflowID == "" || receipt.WaitID == bufferedSignalWait || event.Recorded.IsZero() || pending[receipt.SignalID] != nil {
		return bufferedSignal{}, errors.New("invalid buffered signal receipt")
	}
	pending[receipt.SignalID] = &conditionSignal{receipt: receipt, at: event.Recorded, sequence: event.Sequence}
	return bufferedSignal{event: event, payload: payload}, nil
}

// takeBufferedSignal gives a newly opened signal wait the buffered receipt
// whose identity it took.
func (step *replayStep) takeBufferedSignal(ctx context.Context, opened historyEvent, buffered []bufferedSignal, pending map[string]*conditionSignal, reader replayPayloadReader) ([]bufferedSignal, error) {
	if !strings.HasPrefix(step.id, bufferedSignalWait) {
		return buffered, nil
	}
	if opened.Recorded.IsZero() {
		return nil, errors.New("signal wait that took a buffered receipt has no opening time")
	}
	step.signal.opened, step.signal.openedSequence = opened.Recorded, opened.Sequence
	for i, receipt := range buffered {
		if receipt.payload.WaitID != step.id {
			continue
		}
		if receipt.payload.SignalName != step.signal.name {
			return nil, errors.New("signal wait took a buffered receipt for another signal")
		}
		if err := step.recordSignal(ctx, receipt.event, receipt.payload, reader); err != nil {
			return nil, err
		}
		delete(pending, receipt.payload.SignalID)
		return slices.Delete(buffered, i, i+1), nil
	}
	return nil, errors.New("signal wait took an unknown buffered receipt")
}
