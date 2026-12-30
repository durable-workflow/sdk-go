package worker

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"

	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/payload"
)

const invalidSignalArguments = "invalid_signal_arguments"

// unfitSignal is a signal whose arguments don't fit worker.RegisterSignal, or
// can't be opened although the worker has the keys. The Server withdraws it, and
// the run goes on as if it hadn't come (durable-workflow/server#2331).
type unfitSignal struct {
	name, id string
	sequence int
	reason   string
}

// Error never has the value.
func (unfit *unfitSignal) Error() string {
	return fmt.Sprintf("Signal %s: %s", unfit.name, unfit.reason)
}

// checkSignals finds the first signal that is new to the workflow and that
// doesn't fit. That's before the workflow runs, so the signal has ended no wait,
// decided no race and run no handler. A signal that a recorded step follows
// stays: the workflow may have acted on it.
func (r *workflowReplay) checkSignals(history []historyEvent, log *messageLog) *unfitSignal {
	if r.offline || r.observing || r.taskID == "" {
		return nil
	}
	// A task that rejected a signal didn't finish. What it applied is still new.
	open := []string{r.taskID}
	for _, event := range history {
		if event.Kind == "SignalRejected" {
			open = append(open, selectionTaskID(event.TaskID))
		}
	}
	messages, last := slices.Clone(log.messages), 0
	for _, step := range r.steps {
		last = max(last, step.openedAt)
		if step.signal != nil && step.signal.message != nil {
			messages = append(messages, step.signal.message)
		}
	}
	slices.SortFunc(messages, func(one, other *workflowMessage) int { return one.applied - other.applied })
	for _, message := range messages {
		if message.signal == nil || message.taskID == "" || !slices.Contains(open, message.taskID) || message.applied < last {
			continue
		}
		handler, declared := r.signalHandlers[message.signal.SignalName]
		if !declared {
			continue
		}
		if reason := r.unfit(message.signal, handler.unitInput, handler.validateArgument); reason != "" {
			return &unfitSignal{name: message.signal.SignalName, id: message.signal.SignalID, sequence: message.signal.sequence, reason: reason}
		}
	}
	return nil
}

// unfit says why a signal doesn't fit, or nothing. If the key is missing, or the
// stored object is missing or damaged, nobody knows yet: the run waits once the
// workflow reads the signal.
func (r *workflowReplay) unfit(signal *signalReceipt, unit bool, validate func([]byte) error) string {
	arguments, err := signal.read(r.taskContext, r.reader)
	var unread *payloadReferenceReadError
	switch {
	case r.taskContext.Err() != nil, errors.As(err, &unread), errors.Is(err, payload.ErrKeyUnavailable), errors.Is(err, payload.ErrInvalidContext),
		err != nil && r.reader.codec.Protector == nil && encrypted(signal.Arguments):
		return ""
	case err != nil:
		return "its arguments can't be opened: " + errorCode(err)
	case len(arguments) != 1 && (len(arguments) != 0 || !unit):
		return fmt.Sprintf("it takes one argument, not %d", len(arguments))
	}
	frame, err := positionalArgumentFrame(arguments, unit)
	if err == nil {
		err = validate(frame)
	}
	if err != nil {
		return "its argument has the wrong type: " + errorCode(err)
	}
	return ""
}

func encrypted(arguments json.RawMessage) bool {
	envelope, err := parseReplayEnvelope(arguments)
	return err == nil && avro.IsProtectedValue(frameHeader(envelope.blob))
}

// errorCode describes an error without its text, which can have the value.
func errorCode(err error) string {
	var invalid *avro.Error
	if errors.As(err, &invalid) {
		return string(invalid.Code)
	}
	for _, known := range []error{payload.ErrProtectionRequired, payload.ErrAuthenticationFailed, payload.ErrPlaintextInvalid} {
		if errors.Is(err, known) {
			return known.Error()
		}
	}
	return "unreadable"
}

// withoutWithdrawn leaves out the events of the signals that the Server withdrew.
// They stay as events that replay skips, because the positions count.
func withoutWithdrawn(history []historyEvent) ([]historyEvent, error) {
	var gone []int
	for _, event := range history {
		if event.Kind != "SignalRejected" {
			continue
		}
		var rejection struct {
			Withdrawn []int `json:"withdrawn_history_sequences"`
		}
		if err := json.Unmarshal(event.Payload, &rejection); err != nil {
			return nil, fmt.Errorf("decode SignalRejected at history sequence %d: %w", event.Sequence, err)
		}
		gone = append(gone, rejection.Withdrawn...)
	}
	if len(gone) == 0 {
		return history, nil
	}
	history = slices.Clone(history)
	for index, event := range history {
		if slices.Contains(gone, event.Sequence) {
			history[index] = historyEvent{ID: event.ID, Sequence: event.Sequence, Recorded: event.Recorded, Kind: "SignalRejected", Payload: json.RawMessage("{}")}
		}
	}
	return history, nil
}
