package worker

import (
	"errors"
	"time"

	"github.com/durable-workflow/sdk-go/avro"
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
	index    int
	name     string
	received time.Time
	event    signalPayload
	input    avro.Value
	advanced bool
}

func (step *replayStep) recordSignal(kind string, at time.Time, payload stepEvent) error {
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
		input, err := singleSignalInput(payload.Arguments)
		if err != nil {
			return err
		}
		signal.event, signal.received, signal.input = payload.signalPayload, at, input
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
		value, err := avro.DecodeBlob(payload.Value.Blob)
		if err != nil {
			return err
		}
		if !value.Equal(signal.input) {
			return errors.New("applied signal input differs from its received arguments")
		}
		step.resolved = signal.received
	}
	return nil
}

func (step *replayStep) acceptClaimedSignal(claim *claimedSignal) error {
	signal := step.signal
	if signal == nil || signal.received.IsZero() || !step.resolved.IsZero() ||
		signal.event.RunID != claim.Run || signal.name != claim.Name ||
		signal.event.SignalID != claim.ID || signal.event.CommandID != claim.Command ||
		signal.event.Arguments != claim.Arguments {
		return errors.New("signal claim does not match the received input for its wait")
	}
	step.resolved = signal.received
	return nil
}

func singleSignalInput(arguments avroEnvelope) (avro.Value, error) {
	if arguments.Codec != "avro" {
		return avro.Value{}, errors.New("signal arguments require the Avro codec")
	}
	value, err := avro.DecodeBlob(arguments.Blob)
	if err != nil {
		return avro.Value{}, err
	}
	items, ok := value.Items()
	if !ok || len(items) != 1 {
		return avro.Value{}, errors.New("Go signals require exactly one input argument")
	}
	return items[0], nil
}
