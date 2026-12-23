package worker

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/internal/workflowcontext"
)

// signalDelivery is a declared signal that Native applied while no wait of
// the workflow could take it, for example while an activity or timer ran.
// Native offers such a signal on its own workflow task and records its
// application when that task completes. The Go workflow keeps it until the
// next AwaitCondition applies its handler, or the next AwaitSignal for its
// name returns it.
type signalDelivery struct {
	receipt         signalPayload
	received        time.Time
	receiptSequence int
	// applied is the SignalApplied sequence. It is zero for the signal the
	// current workflow task applies, which history doesn't record yet.
	applied   int
	arguments *[]avro.Value
	consumed  bool
}

// deliveredWithoutWait reports whether a SignalApplied event records a
// pending receipt that no open wait took.
func deliveredWithoutWait(steps []replayStep, applied historyEvent, pending map[string]*conditionSignal) bool {
	if applied.Kind != "SignalApplied" {
		return false
	}
	var payload signalPayload
	var identity struct {
		SignalID string `json:"signal_id"`
	}
	if json.Unmarshal(applied.Payload, &payload) != nil || json.Unmarshal(applied.Payload, &identity) != nil {
		return false
	}
	input := pending[identity.SignalID]
	if input == nil || payload.WaitID != input.receipt.WaitID || !strings.HasPrefix(input.receipt.WaitID, bufferedSignalWait) {
		return false
	}
	return openConditionStep(steps) < 0
}

// openConditionStep returns the index of the open condition wait that takes
// a signal: the last recorded wait, or a selection member whose selection
// is still waiting. It returns -1 when there is none.
func openConditionStep(steps []replayStep) int {
	for index := len(steps) - 1; index >= 0; index-- {
		step := steps[index]
		if step.condition == nil || !step.resolved.IsZero() || step.parallelCondition.base != 0 {
			continue
		}
		if step.lostSelection() {
			// Native still satisfies a condition that lost its selection,
			// but the workflow no longer waits on it.
			return -1
		}
		if index == len(steps)-1 || step.selectionHistory != nil {
			return index
		}
		return -1
	}
	return -1
}

// checkDeliveryCursor validates the instance cursor advance that precedes a
// signal applied without a wait.
func checkDeliveryCursor(cursor stepEvent, applied historyEvent, pending map[string]*conditionSignal) error {
	var identity struct {
		SignalID string `json:"signal_id"`
	}
	if json.Unmarshal(applied.Payload, &identity) != nil {
		return errors.New("invalid signal application payload")
	}
	input := pending[identity.SignalID]
	if input == nil || cursor.Previous == nil || cursor.Position <= *cursor.Previous ||
		cursor.Stream != "instance:"+input.receipt.WorkflowID {
		return errors.New("input cursor does not match the signal it applies")
	}
	return nil
}

// recordSignalDelivery checks a signal applied without a wait against its
// receipt and keeps it for the workflow's next wait.
func recordSignalDelivery(ctx context.Context, event historyEvent, payload stepEvent, pending map[string]*conditionSignal, reader replayPayloadReader) (*signalDelivery, error) {
	var identity struct {
		SignalID string `json:"signal_id"`
	}
	if json.Unmarshal(event.Payload, &identity) != nil {
		return nil, errors.New("invalid signal application payload")
	}
	input := pending[identity.SignalID]
	if input == nil || payload.SignalName != input.receipt.SignalName || payload.CommandID != input.receipt.CommandID ||
		len(payload.Value) == 0 || event.Recorded.IsZero() {
		return nil, errors.New("signal applied without a wait does not match its receipt")
	}
	arguments, protected, err := reader.signalArguments(ctx, input.receipt.Arguments)
	if err != nil {
		return nil, &workflowHistoryDecodeError{event: "SignalReceived", sequence: input.sequence, reason: "payload_type_mismatch", cause: err}
	}
	// Native records true as the application value of a signal with no
	// arguments.
	received := avro.Bool(true)
	switch len(arguments) {
	case 1:
		received = arguments[0]
	case 0:
	default:
		return nil, &workflowHistoryDecodeError{event: "SignalReceived", sequence: input.sequence, reason: "payload_type_mismatch",
			cause: errors.New("Go signals support at most one input argument")}
	}
	matches, err := reader.matchesSignalApplication(ctx, input.receipt.Arguments, payload.Value, received, protected)
	if err != nil {
		return nil, &workflowHistoryDecodeError{event: event.Kind, sequence: event.Sequence, reason: "payload_type_mismatch", cause: err}
	}
	if !matches {
		return nil, errors.New("signal applied without a wait differs from its receipt")
	}
	delete(pending, identity.SignalID)
	return &signalDelivery{
		receipt: input.receipt, received: input.at, receiptSequence: input.sequence,
		applied: event.Sequence, arguments: &arguments,
	}, nil
}

// claimHasWait reports whether the workflow's last recorded command is an
// open wait that takes the claimed signal.
func claimHasWait(steps []replayStep, claim *claimedSignal) bool {
	if len(steps) == 0 {
		return false
	}
	if openConditionStep(steps) >= 0 {
		return true
	}
	last := steps[len(steps)-1]
	if !last.resolved.IsZero() || last.lostSelection() {
		return false
	}
	return last.condition != nil || last.signal != nil && last.signal.name == claim.Name
}

// claimSignalDelivery is the signal a workflow task applies while no wait of
// the workflow can take it. Completing the task records its application.
func claimSignalDelivery(claim *claimedSignal, pending map[string]*conditionSignal) (*signalDelivery, error) {
	input := pending[claim.ID]
	if input == nil || input.receipt.RunID != claim.Run || input.receipt.SignalName != claim.Name ||
		input.receipt.CommandID != claim.Command {
		return nil, errors.New("signal claim does not match a pending receipt")
	}
	matches, err := sameSignalEnvelope(input.receipt.Arguments, claim.Arguments)
	if err != nil || !matches {
		return nil, errors.New("signal claim does not match a pending receipt")
	}
	return &signalDelivery{receipt: input.receipt, received: input.at, receiptSequence: input.sequence}, nil
}

// deliveryAvailable reports whether the workflow code at the replay cursor
// can see a delivered signal: Native applied it before the next recorded
// command, or the current task applies it.
func (r *workflowReplay) deliveryAvailable(delivery *signalDelivery) bool {
	if delivery.consumed {
		return false
	}
	if r.cursor == len(r.steps) {
		return true
	}
	return delivery.applied != 0 && delivery.applied < r.steps[r.cursor].openedAt
}

func (r *workflowReplay) deliveryArguments(delivery *signalDelivery) ([]avro.Value, error) {
	if delivery.arguments == nil {
		arguments, _, err := r.reader.signalArguments(r.taskContext, delivery.receipt.Arguments)
		if err != nil {
			return nil, err
		}
		delivery.arguments = &arguments
	}
	return *delivery.arguments, nil
}

// applyDeliveredSignals runs the registered handler of each delivered signal
// the workflow can see, in application order, before a condition evaluates.
func (r *workflowReplay) applyDeliveredSignals(view workflowcontext.ReadOnlyContext) error {
	for _, delivery := range r.deliveries {
		if !r.deliveryAvailable(delivery) {
			continue
		}
		if _, ok := r.signalHandlers[delivery.receipt.SignalName]; !ok {
			// AwaitSignal for this name takes it instead.
			continue
		}
		delivery.consumed = true
		signal := &conditionSignal{
			receipt: delivery.receipt, arguments: delivery.arguments, at: delivery.received,
			sequence: delivery.receiptSequence, application: delivery.applied, applied: delivery.applied != 0,
		}
		if err := r.applyConditionSignal(signal, view); err != nil {
			r.fault = err
			return err
		}
	}
	return nil
}

// hasDeliveredSignal reports whether takeDeliveredSignal would return a
// signal for name.
func (r *workflowReplay) hasDeliveredSignal(name string) bool {
	for _, delivery := range r.deliveries {
		if delivery.receipt.SignalName == name && r.deliveryAvailable(delivery) {
			return true
		}
	}
	return false
}

// takeDeliveredSignal returns the earliest delivered signal for name that the
// workflow can see, or nil.
func (r *workflowReplay) takeDeliveredSignal(name string) *signalDelivery {
	for _, delivery := range r.deliveries {
		if delivery.receipt.SignalName == name && r.deliveryAvailable(delivery) {
			delivery.consumed = true
			return delivery
		}
	}
	return nil
}

// decodeDeliveredSignal decodes the input of a delivered signal for name.
func (r *workflowReplay) decodeDeliveredSignal(delivery *signalDelivery, name string, destination any) error {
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
		return r.fault
	}
	return nil
}
