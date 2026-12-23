package worker

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"go.durable-workflow.com/sdk/internal/workflowcontext"
	"go.durable-workflow.com/sdk/payload"
	"go.durable-workflow.com/sdk/workflow"
)

type conditionBranch struct {
	Group uint64 `json:"group_ordinal"`
	Child uint64 `json:"child_position"`
}

// The version in a condition wait's ID says what the workflow clock shows after
// a signal or an update has made the condition true. With v1 the clock stays at
// the time before the wait. With v2 it shows when that signal or update arrived,
// as after AwaitSignal. A recorded wait keeps its version.
const (
	keepsClockPrefix = "go:condition:v1:"
	inputClockPrefix = "go:condition:v2:"
)

// conditionOccurrence is the ID of a new wait. This release still opens v1
// waits, so that a worker of the release before can continue the run.
func (r *workflowReplay) conditionOccurrence(branch []conditionBranch, ordinal uint64) string {
	if r.opensInputClock {
		return conditionOccurrence(inputClockPrefix, branch, ordinal)
	}
	return conditionOccurrence(keepsClockPrefix, branch, ordinal)
}

func conditionOccurrence(prefix string, branch []conditionBranch, ordinal uint64) string {
	var id strings.Builder
	id.WriteString(prefix)
	for _, member := range branch {
		id.WriteString(strconv.FormatUint(member.Group, 10))
		id.WriteByte('.')
		id.WriteString(strconv.FormatUint(member.Child, 10))
		id.WriteByte('/')
	}
	id.WriteString(strconv.FormatUint(ordinal, 10))
	return id.String()
}

type conditionFields struct {
	Key        string `json:"condition_key,omitempty"`
	Revision   string `json:"condition_definition_fingerprint,omitempty"`
	Occurrence string `json:"condition_wait_occurrence_id,omitempty"`
	Timeout    *int64 `json:"timeout_seconds,omitempty"`
	Policy     string `json:"deadline_policy,omitempty"`
	Budget     *int64 `json:"condition_wait_timeout_budget_seconds,omitempty"`
}

// sameWait reports whether an ID names this wait, in either version.
func (fields conditionFields) sameWait(occurrence string) bool {
	place := func(id string) string { return strings.Replace(id, inputClockPrefix, keepsClockPrefix, 1) }
	return place(fields.Occurrence) == place(occurrence)
}

// follow takes the version of the same wait's recorded ID.
func (fields *conditionFields) follow(recorded string) {
	if fields.sameWait(recorded) {
		fields.Occurrence = recorded
	}
}

// keepLimit takes the time limit of the recorded wait, whatever the workflow
// says now, and returns it as a duration.
func (fields *conditionFields) keepLimit(recorded conditionStep) time.Duration {
	fields.Policy, fields.Budget, fields.Timeout = recorded.Policy, recorded.Budget, recorded.Timeout
	switch {
	case recorded.Budget != nil:
		return time.Duration(*recorded.Budget) * time.Second
	case recorded.Timeout != nil:
		return time.Duration(*recorded.Timeout) * time.Second
	default:
		return 0
	}
}

// clockAfterInput is the workflow clock after an input that arrived at the
// given time has made the condition true. The Server's clock is the time that
// history records for the wait itself, if there is one.
func (fields conditionFields) clockAfterInput(now, arrived, server time.Time) time.Time {
	switch {
	case !server.IsZero():
		return server
	case strings.HasPrefix(fields.Occurrence, inputClockPrefix) && arrived.After(now):
		return arrived
	default:
		return now
	}
}

func makeCondition(options workflowcontext.Condition, occurrence string) (conditionFields, error) {
	if options.Key == "" || strings.TrimSpace(options.Key) != options.Key || !utf8.ValidString(options.Key) ||
		utf8.RuneCountInString(options.Key) > 191 || strings.ContainsRune(options.Key, 0) {
		return conditionFields{}, errors.New("condition key must be 1 to 191 UTF-8 characters without surrounding whitespace or NUL")
	}
	if !workflowRevisionPattern.MatchString(options.Revision) {
		return conditionFields{}, errors.New("condition requires a valid authored predicate revision")
	}
	if options.Timeout < 0 || options.Timeout%time.Second != 0 {
		return conditionFields{}, errors.New("condition timeout must be a non-negative whole-second duration")
	}
	condition := conditionFields{Key: options.Key, Revision: "revision:v1:" + options.Revision, Occurrence: occurrence}
	if options.Timeout > 0 {
		seconds := int64(options.Timeout / time.Second)
		condition.Timeout = &seconds
	}
	return condition, nil
}

func (r *workflowReplay) awaitCondition(options workflowcontext.Condition, predicate func() bool, view workflowcontext.ReadOnlyContext, source workflowcontext.Source) (bool, error) {
	if err := r.canRun(); err != nil {
		return false, err
	}
	scope := r.takeScope()
	ordinal := r.nextCondition
	fields, err := makeCondition(options, r.conditionOccurrence(nil, ordinal))
	if predicate == nil {
		err = errors.New("condition requires a predicate")
	}
	if err != nil {
		r.fault = err
		return false, err
	}
	r.nextCondition++
	if err := r.applyDeliveredSignals(view); err != nil {
		return false, err
	}
	var deadline time.Time
	var wakeClock time.Time
	first := true
	for {
		var recorded *conditionStep
		// A group's wait is never this one. It follows a wait that already
		// holds and so recorded nothing, or one that a signal satisfied.
		groupNext := r.cursor < len(r.steps) && r.steps[r.cursor].parallelCondition.base != 0
		if r.cursor < len(r.steps) && !groupNext {
			recorded = r.steps[r.cursor].condition
		}
		if first && recorded != nil {
			for _, binding := range r.conditionBindings {
				if binding.GoOccurrence == ordinal && binding.Key == options.Key &&
					binding.GoRevision == options.Revision && recorded.Key == binding.Key &&
					recorded.Revision == binding.RecordedFingerprint &&
					recorded.Occurrence == binding.RecordedOccurrence {
					fields.Revision, fields.Occurrence = recorded.Revision, recorded.Occurrence
					break
				}
			}
		}
		if first && recorded != nil {
			fields.follow(recorded.Occurrence)
		}
		if first && recorded != nil && (recorded.Occurrence == fields.Occurrence || recorded.Occurrence == "") {
			options.Timeout = fields.keepLimit(*recorded)
			fields.Occurrence = recorded.Occurrence
		}
		continues := recorded != nil && recorded.Occurrence == fields.Occurrence && (first || fields.Occurrence != "")
		if continues {
			if err := r.matchCondition(fields, *recorded, options.Timeout, source); err != nil {
				return false, err
			}
		}
		satisfied := r.evaluateCondition(predicate)
		if r.fault != nil {
			return false, r.fault
		}
		if satisfied {
			if continues {
				return false, r.conditionMismatch("condition_wait_predicate_mismatch", "predicate resolved before a recorded condition open", source)
			}
			if !wakeClock.IsZero() {
				if wakeClock.Before(r.now) {
					return false, r.conditionMismatch("condition_wait_resolution_clock_invalid", "recorded condition resolution moved the replay clock backwards", source)
				}
				r.now = wakeClock
			}
			return true, nil
		}
		if groupNext {
			return false, r.wrongCommand("condition wait", "parallel condition", source)
		}
		if scope != rootScope {
			// A predicate that already holds opens no wait, so it needs no
			// member.
			if err := r.scopeMember(scope, conditionWaitMember); err != nil {
				return false, err
			}
		}
		if err := r.beforeSchedule("condition", scope, source); err != nil {
			return false, err
		}
		if r.cursor == len(r.steps) {
			if first && r.anchorConditions && fields.Timeout != nil {
				fields.Policy, fields.Budget = "occurrence", fields.Timeout
			}
			if fields.Policy == "occurrence" && !r.anchorConditions && !r.offline {
				r.fault = errors.New("condition reopen requires the Server's occurrence deadline support")
				return false, r.fault
			}
			return false, r.yield(&workflowCommand{
				Type: "open_condition_wait", Sequence: r.nextSequence(), conditionFields: fields, source: source,
				scopeCommand: memberScope(scope),
			})
		}
		if recorded == nil {
			return false, r.wrongCommand("condition wait", r.steps[r.cursor].kind(), source)
		}
		if recorded.Occurrence != fields.Occurrence {
			return false, r.conditionMismatch("condition_wait_occurrence_history_mismatch", "recorded condition belongs to another logical wait", source)
		}
		if !continues {
			if err := r.matchCondition(fields, *recorded, options.Timeout, source); err != nil {
				return false, err
			}
		}
		step := r.steps[r.cursor]
		if err := r.sameScope(step, scope, "condition wait", source); err != nil {
			return false, err
		}
		if err := r.atWait(step, "condition", source); err != nil {
			return false, err
		}
		if step.waitStop != nil {
			return false, r.raiseStoppedWait(step)
		}
		// Native settles only a condition wait outside every scope from an
		// update. A scoped wait stays open until a signal, its timeout or
		// its scope's cancellation.
		if recorded.updateReceipt != 0 || (step.resolved.IsZero() && step.id == r.conditionUpdateWait && step.scope == "") {
			if len(step.updates) == 0 {
				return false, r.conditionMismatch("recorded_command_detail_mismatch", "condition wake has no committed update for this wait", source)
			}
			accepted := step.updates[len(step.updates)-1].accepted
			receipt := accepted.sequence
			if recorded.updateReceipt != 0 && receipt != recorded.updateReceipt {
				return false, r.conditionMismatch("recorded_command_detail_mismatch", "condition settlement does not match its committed update", source)
			}
			if err := r.applyRecordedUpdates(); err != nil {
				return false, err
			}
			ready := r.evaluateCondition(predicate)
			if r.fault != nil {
				return false, r.fault
			}
			if recorded.updateReceipt != 0 {
				if !ready {
					return false, r.conditionMismatch("condition_wait_predicate_mismatch", "committed updates no longer satisfy the recorded condition", source)
				}
				return true, r.advanceAfterUpdates(fields.clockAfterInput(r.now, accepted.at, recorded.clock))
			}
			if !ready {
				return false, r.yieldAfterUpdates(nil)
			}
			r.prefix = append(r.prefix, workflowCommand{
				Type: "resolve_condition_wait", ConditionID: step.id, Satisfied: true,
				InputReceipt: receipt, source: source,
			})
			return true, r.advanceAfterUpdates(fields.clockAfterInput(r.now, accepted.at, time.Time{}))
		}
		if step.resolved.IsZero() {
			return false, r.yield(nil)
		}
		if deadline.IsZero() {
			deadline = recorded.deadline
		}
		if recorded.fired {
			clock := step.resolved
			if recorded.embeddedTimedOut && recorded.keepTimeoutClock {
				clock = r.now
			}
			if err := r.advance(clock); err != nil {
				return false, err
			}
			if recorded.embeddedTimedOut {
				return false, nil
			}
			satisfied := r.evaluateCondition(predicate)
			return satisfied, r.fault
		}
		// Signal handlers and false wakes see the previous clock. A recorded
		// resolution advances time only when the predicate becomes true.
		if err := r.advance(r.now); err != nil {
			return false, err
		}
		if err := r.applyConditionSignal(recorded.signal, view); err != nil {
			r.fault = err
			return false, err
		}
		wakeClock = fields.clockAfterInput(r.now, recorded.signal.at, recorded.clock)
		fields.Timeout = remainingConditionTime(deadline, recorded.signal.at, options.Timeout)
		first = false
	}
}

func (r *workflowReplay) evaluateCondition(predicate func() bool) bool {
	r.evaluatingCondition = true
	defer func() { r.evaluatingCondition = false }()
	return predicate()
}

func (r *workflowReplay) matchCondition(authored conditionFields, recorded conditionStep, original time.Duration, source workflowcontext.Source) error {
	switch {
	case authored.Occurrence != recorded.Occurrence:
		return r.conditionMismatch("condition_wait_occurrence_history_mismatch", "recorded condition belongs to another logical wait", source)
	case authored.Key != recorded.Key:
		return r.conditionMismatch("condition_wait_key_mismatch", "workflow changed the recorded condition key", source)
	case authored.Revision != recorded.Revision:
		return r.conditionMismatch("condition_wait_definition_history_mismatch", "workflow changed the recorded predicate revision", source)
	case !sameConditionSeconds(authored.Timeout, recorded.Timeout), authored.Policy != recorded.Policy,
		!sameConditionSeconds(authored.Budget, recorded.Budget), recorded.Budget != nil && *recorded.Budget != int64(original/time.Second):
		return r.conditionMismatch("condition_wait_timeout_delay_mismatch", "workflow changed the recorded condition timeout", source)
	}
	return nil
}

func sameConditionSeconds(left, right *int64) bool {
	if left == nil || right == nil {
		return left == right
	}
	return *left == *right
}

func remainingConditionTime(deadline, now time.Time, budget time.Duration) *int64 {
	if deadline.IsZero() {
		return nil
	}
	remaining := min(max(deadline.Sub(now), 0), budget)
	seconds := int64(remaining / time.Second)
	if remaining%time.Second != 0 {
		seconds++
	}
	return &seconds
}

func (r *workflowReplay) conditionMismatch(reason, detail string, source workflowcontext.Source) error {
	r.fault = shapeMismatch(r.cursor+1, "condition wait", "condition wait", reason, detail, source)
	return r.fault
}

func (r *workflowReplay) applyConditionSignal(signal *conditionSignal, view workflowcontext.ReadOnlyContext) error {
	if signal == nil {
		return errors.New("condition wake is missing its signal")
	}
	handler, ok := r.signalHandlers[signal.receipt.SignalName]
	if !ok {
		return &conditionSignalFault{reason: "signal_handler_unavailable", sequence: signal.sequence,
			message: "Go workflow signal handler is not registered"}
	}
	var frame []byte
	var err error
	if signal.arguments != nil {
		frame, err = positionalArgumentFrame(*signal.arguments, handler.unitInput)
	} else {
		frame, err = r.reader.handlerArgument(r.taskContext, payload.SignalInput, "avro", signal.receipt.Arguments, handler.unitInput)
	}
	if err == nil {
		err = r.executeConditionSignal(handler, view, frame, !signal.applied)
		if err == nil {
			return nil
		}
		var inputError *handlerInputError
		if !errors.As(err, &inputError) {
			fault := &conditionSignalFault{reason: "signal_handler_failed", message: "Go workflow signal handler failed",
				sequence: signal.sequence, cause: err}
			if signal.applied {
				fault.reason = "recorded_command_detail_mismatch"
				fault.message = "Go workflow signal handler no longer reproduces the recorded application"
			}
			return fault
		}
	}
	return &workflowHistoryDecodeError{
		event: "SignalReceived", sequence: signal.sequence, reason: "payload_type_mismatch", cause: err,
	}
}

func (r *workflowReplay) executeConditionSignal(handler registeredHandler[workflow.Context], view workflowcontext.ReadOnlyContext, frame []byte, live bool) (err error) {
	defer func() {
		if cause := recover(); cause != nil {
			err = fmt.Errorf("workflow signal handler panicked: %v", cause)
		}
	}()
	ctx, stop := r.handlerContext(view, live)
	defer stop()
	_, err = handler.execute(workflow.Context(ctx), frame, r.watch.run)
	return err
}

type conditionSignalFault struct {
	reason, message string
	sequence        int
	cause           error
}

func (err *conditionSignalFault) Error() string {
	if err.cause == nil {
		return err.message
	}
	return fmt.Sprintf("%s: %v", err.message, err.cause)
}

func (err *conditionSignalFault) Unwrap() error { return err.cause }
