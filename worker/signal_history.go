package worker

import (
	"encoding/base64"
	"errors"
	"time"

	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/internal/workflowcontext"
	payloadcodec "go.durable-workflow.com/sdk/payload"
)

type claimedSignal struct {
	ResumeKind string       `json:"resume_source_kind"`
	Name       string       `json:"signal_name"`
	ID         string       `json:"workflow_signal_id"`
	Command    string       `json:"workflow_command_id"`
	Arguments  avroEnvelope `json:"signal_arguments"`
	Run        string       `json:"-"`
}

type signalPayload struct {
	SignalName string       `json:"signal_name"`
	WaitID     string       `json:"signal_wait_id"`
	SignalID   string       `json:"signal_id"`
	CommandID  string       `json:"workflow_command_id"`
	RunID      string       `json:"workflow_run_id"`
	WorkflowID string       `json:"workflow_instance_id"`
	Arguments  avroEnvelope `json:"arguments"`
	Value      avroEnvelope `json:"value"`
	Stream     string       `json:"stream_key"`
	Previous   *int         `json:"previous_position"`
	Position   int          `json:"new_position"`
}

type signalStep struct {
	index              int
	name               string
	received           time.Time
	event              signalPayload
	input              avro.Value
	advanced           bool
	pendingApplication bool
	receiptSequence    int
}

func (step *replayStep) recordSignal(event historyEvent, payload stepEvent, reader replayPayloadReader) error {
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
		input, err := reader.singleSignalInput(payload.Arguments)
		if err != nil {
			return &workflowHistoryDecodeError{event: kind, sequence: event.Sequence, cause: err}
		}
		signal.event, signal.received, signal.input = payload.signalPayload, at, input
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
			payload.CommandID != signal.event.CommandID || payload.Value.Codec != "avro" {
			return errors.New("applied signal does not match its received signal")
		}
		matches, err := reader.matchesSignalApplication(signal.event.Arguments, payload.Value, signal.input)
		if err != nil {
			return &workflowHistoryDecodeError{event: kind, sequence: event.Sequence, cause: err}
		}
		if !matches {
			return errors.New("applied signal input differs from its received arguments")
		}
		step.resolved = signal.received
	}
	return nil
}

func (r *workflowReplay) awaitSignal(name string, destination any, source workflowcontext.Source) error {
	if err := r.canRun(); err != nil {
		return err
	}
	if err := r.cancellationBeforeSchedule("signal", source); err != nil {
		return err
	}
	if r.cursor == len(r.steps) {
		return r.yield(&workflowCommand{
			Type: "open_signal_wait", Sequence: r.nextSequence(), SignalName: name, source: source,
		})
	}
	step := r.steps[r.cursor]
	if step.signal == nil {
		return r.wrongCommand("signal", step.kind(), source)
	}
	if step.signal.name != name {
		r.fault = shapeMismatch(r.cursor+1, "signal "+name, "signal "+step.signal.name,
			"signal_wait_identity_mismatch", "workflow changed the signal name", source)
		return r.fault
	}
	if err := r.cancellationAtWait(step); err != nil {
		return err
	}
	if step.resolved.IsZero() {
		return r.yield(nil)
	}
	if err := step.signal.input.Decode(destination); err != nil {
		// The applied event confirms the receipt's argument value.
		r.fault = &workflowHistoryDecodeError{
			event: "SignalReceived", sequence: step.signal.receiptSequence, reason: "payload_type_mismatch", cause: err,
		}
		return r.fault
	}
	return r.advance(step.resolved)
}

func (step *replayStep) acceptClaimedSignal(claim *claimedSignal) error {
	signal := step.signal
	if signal == nil || signal.received.IsZero() || !step.resolved.IsZero() ||
		signal.event.RunID != claim.Run || signal.name != claim.Name ||
		signal.event.SignalID != claim.ID || signal.event.CommandID != claim.Command ||
		signal.event.Arguments != claim.Arguments {
		return errors.New("signal claim does not match the received input for its wait")
	}
	signal.pendingApplication = true
	step.resolved = signal.received
	return nil
}

func (reader replayPayloadReader) singleSignalInput(arguments avroEnvelope) (avro.Value, error) {
	items, err := reader.signalArguments(arguments)
	if err != nil {
		return avro.Value{}, err
	}
	if len(items) != 1 {
		return avro.Value{}, errors.New("Go signals require exactly one input argument")
	}
	return items[0], nil
}

func (reader replayPayloadReader) signalArguments(arguments avroEnvelope) ([]avro.Value, error) {
	if arguments.Codec != "avro" {
		return nil, errors.New("signal arguments require the Avro codec")
	}
	value, err := reader.read(payloadcodec.SignalInput, arguments.Blob)
	if err != nil {
		return nil, err
	}
	items, ok := value.Items()
	if !ok {
		return nil, errors.New("signal arguments must be an Avro array")
	}
	return items, nil
}

func (reader replayPayloadReader) matchesSignalApplication(arguments, applied avroEnvelope, received avro.Value) (bool, error) {
	if reader.codec.Protector != nil {
		frame, err := base64.StdEncoding.DecodeString(arguments.Blob)
		if err == nil && avro.IsProtectedValue(frame) {
			// Native reuses the full, already authenticated signal arguments
			// as the application value. Its reader owns the plaintext.
			return applied == arguments, nil
		}
	}
	value, err := reader.read(payloadcodec.SignalInput, applied.Blob)
	return err == nil && value.Equal(received), err
}
