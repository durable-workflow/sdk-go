package worker

import (
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"go.durable-workflow.com/sdk/internal/names"
	"go.durable-workflow.com/sdk/internal/workflowcontext"
	"go.durable-workflow.com/sdk/workflow"
)

type conditionFields struct {
	Key      string `json:"condition_key,omitempty"`
	Revision string `json:"condition_definition_fingerprint,omitempty"`
	Timeout  *int64 `json:"timeout_seconds,omitempty"`
}

// conditionWait is a condition that the workflow waits for.
type conditionWait struct {
	fields    conditionFields
	predicate func() bool
	source    workflowcontext.Source
	// step is the index of its recorded wait.
	step int
	// satisfied is the wait's result, once it has ended.
	satisfied, ended bool
}

func newConditionWait(options workflowcontext.Condition, predicate func() bool, source workflowcontext.Source) (*conditionWait, error) {
	if options.Key == "" || strings.TrimSpace(options.Key) != options.Key || !names.Text(options.Key) ||
		utf8.RuneCountInString(options.Key) > 191 {
		return nil, workflowcontext.WrongAt(source, "condition key must be 1 to 191 characters of UTF-8, without a space at its start or end and without NUL", options.Key)
	}
	if !workflowRevisionPattern.MatchString(options.Revision) {
		return nil, workflowcontext.WrongAt(source, "condition revision must be 1 to 128 letters, digits, dots, underscores and hyphens, and begin with a letter or digit", options.Revision)
	}
	if predicate == nil {
		return nil, workflowcontext.WrongAt(source, "condition requires a predicate", nil)
	}
	wait := &conditionWait{predicate: predicate, source: source,
		fields: conditionFields{Key: options.Key, Revision: "revision:v1:" + options.Revision}}
	if options.Limit != nil {
		seconds := wholeSeconds(*options.Limit)
		wait.fields.Timeout = &seconds
	}
	return wait, nil
}

func (wait *conditionWait) open(sequence int) workflowCommand {
	return workflowCommand{Type: "open_condition_wait", Sequence: sequence, conditionFields: wait.fields, source: wait.source}
}

// hasNoTime says that the wait's time limit is over when it begins.
func (wait *conditionWait) hasNoTime() bool {
	return wait.fields.Timeout != nil && *wait.fields.Timeout == 0
}

func (wait *conditionWait) resolve(sequence int) workflowCommand {
	return workflowCommand{Type: resolveConditionCommand, Sequence: sequence, source: wait.source}
}

const resolveConditionCommand = "resolve_condition_wait"

func later(left, right time.Time) time.Time {
	if right.After(left) {
		return right
	}
	return left
}

func (r *workflowReplay) awaitCondition(options workflowcontext.Condition, predicate func() bool, _ workflowcontext.ReadOnlyContext, source workflowcontext.Source) (bool, error) {
	if err := r.canRun(); err != nil {
		return false, err
	}
	scope := r.takeScope()
	wait, err := newConditionWait(options, predicate, source)
	if err != nil {
		r.fault = err
		return false, err
	}
	r.beginCondition()
	// In a cancelled scope no wait opens, so the next recorded one isn't this one.
	if r.scopes.delivered(scope, r.cursor) != nil || !r.recordsCondition(wait) {
		return r.openCondition(wait, scope, source)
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
	wait.step = r.cursor
	if !step.resolved.IsZero() {
		if err := r.endCondition(wait, 1); err != nil {
			return false, err
		}
		return wait.satisfied, r.advance(r.now)
	}
	if err := r.resolveConditions([]*conditionWait{wait}, 1); err != nil {
		return false, err
	}
	if !wait.ended {
		return false, r.yield(nil)
	}
	return true, r.advance(r.now)
}

// openCondition goes on at once if the condition holds, and opens its wait if
// it doesn't.
func (r *workflowReplay) openCondition(wait *conditionWait, scope string, source workflowcontext.Source) (bool, error) {
	if holds, err := r.conditionHolds(wait, scope); holds || err != nil {
		return holds, err
	}
	if err := r.scopeMember(scope, conditionWaitMember); err != nil {
		return false, err
	}
	if err := r.beforeSchedule("condition", scope, source); err != nil {
		return false, err
	}
	if r.cursor == len(r.steps) {
		command := wait.open(r.nextSequence())
		command.scopeCommand = memberScope(scope)
		return false, r.yield(&command)
	}
	return false, r.wrongCondition(wait)
}

// recordsCondition reports whether the next recorded step is this condition's
// own wait.
func (r *workflowReplay) recordsCondition(wait *conditionWait) bool {
	if r.cursor == len(r.steps) {
		return false
	}
	step := r.steps[r.cursor]
	return step.condition != nil && step.selectionHistory == nil && step.parallelCondition.base == 0 &&
		r.sameCondition(wait, step.condition)
}

func (r *workflowReplay) sameCondition(wait *conditionWait, recorded *conditionStep) bool {
	return recorded.Key == wait.fields.Key && recorded.Revision == wait.fields.Revision
}

// conditionHolds reports whether a condition is already true when the
// workflow reaches it. A workflow task then records its wait together with
// its end, and the workflow goes on. History records nothing for one in a
// scope that is already cancelled, where no step can follow.
func (r *workflowReplay) conditionHolds(wait *conditionWait, scope string) (bool, error) {
	if !r.evaluateCondition(wait.predicate) || r.fault != nil {
		return false, r.fault
	}
	if r.scopes.delivered(scope, r.cursor) != nil {
		return true, nil
	}
	if r.cursor < len(r.steps) {
		return false, r.wrongCondition(wait)
	}
	if r.decided {
		r.fault = shapeMismatch(r.cursor+1, "condition wait", "end of the run", "recorded_command_mismatch",
			"workflow authored a condition wait that history doesn't have", wait.source)
		return false, r.fault
	}
	if r.offline || r.observing {
		return true, nil
	}
	command := wait.open(r.nextSequence())
	command.scopeCommand = memberScope(scope)
	r.prefix = append(r.prefix, command, wait.resolve(command.Sequence))
	r.now = later(r.now, r.taskStarted)
	return true, nil
}

// endCondition replays the recorded end of a condition's wait. The messages
// before it made the condition true, or left it false until its time limit.
func (r *workflowReplay) endCondition(wait *conditionWait, span int) error {
	step := r.steps[wait.step]
	if err := r.runMessages(span, step.resolvedAt); err != nil {
		return err
	}
	if step.condition.fired {
		r.now = later(r.now, step.resolved)
	}
	wait.satisfied, wait.ended = r.evaluateCondition(wait.predicate), true
	if r.fault != nil {
		return r.fault
	}
	if step.condition.fired {
		return nil
	}
	if !wait.satisfied {
		return r.conditionMismatch("condition_wait_predicate_mismatch", "the condition is recorded as true, and now it is false", wait.source)
	}
	r.now = later(r.now, step.condition.time)
	return nil
}

// resolveConditions evaluates the open conditions with everything that has
// arrived, and ends the wait of each one that is true.
func (r *workflowReplay) resolveConditions(waits []*conditionWait, span int) error {
	if err := r.runMessages(span, 0); err != nil {
		return err
	}
	if r.offline || r.observing || r.stepAfter(span) < len(r.steps) {
		return r.yield(nil)
	}
	for _, wait := range waits {
		if wait.ended {
			continue
		}
		if !r.evaluateCondition(wait.predicate) || r.fault != nil {
			if r.fault != nil {
				return r.fault
			}
			continue
		}
		wait.satisfied, wait.ended = true, true
		r.prefix = append(r.prefix, wait.resolve(wait.step+1))
		r.now = later(r.now, r.taskStarted)
	}
	return nil
}

// settleConditions has the Server record the ends of conditions that it may
// refuse, before the task runs a side effect. Another member of the condition's
// race or group, or its time limit, can end while the task runs. The Server
// then hands the task out again, and what it ran would run a second time. The
// claim replays once the ends are recorded.
func (r *workflowReplay) settleConditions() (settling bool) {
	last := -1
	for index, command := range r.prefix {
		if command.Type == resolveConditionCommand && r.contested(&command) {
			last = index
		}
	}
	commands := r.prefix[:last+1]
	if len(commands) == 0 {
		return false
	}
	r.scopeIntent = &scopeIntent{route: settleRoute, checkpoint: slices.Clone(commands), start: len(r.steps) + 1}
	return true
}

// maxUnrecordedEvents is far below the 5,000 events that the Server writes for
// one completion or checkpoint by default.
const maxUnrecordedEvents = 1000

// recordsFirst says that what this task did so far is recorded before the next
// local activity runs: the Server can refuse one of the steps, or together they
// are larger than one payload may be, or make many events. So no completion
// outgrows the Server's limits, and no local activity runs behind a step that
// can't be recorded. It looks only at the steps since the last call.
func (r *workflowReplay) recordsFirst() (bool, error) {
	for ; r.measured < len(r.prefix); r.measured++ {
		command := &r.prefix[r.measured]
		if r.refusable(command) {
			return true, nil
		}
		frame, err := json.Marshal(command)
		if err != nil {
			return false, err
		}
		r.unrecorded += len(frame)
		r.unrecordedEvents += command.events()
	}
	return r.unrecorded > r.payloadLimits.payload() || r.unrecordedEvents > maxUnrecordedEvents, nil
}

// events is about how many events the command writes: a local activity its
// schedule, and for each attempt the start, the heartbeats and the end.
func (command *workflowCommand) events() int {
	events := 1
	for _, attempt := range command.Attempts {
		events += 2 + len(attempt.Heartbeats)
	}
	return events
}

// contested says that something else can have ended the condition: its race or
// group, or its time limit.
func (r *workflowReplay) contested(end *workflowCommand) bool {
	if end.Sequence > len(r.steps) {
		return false
	}
	step := r.steps[end.Sequence-1]
	return step.selectionHistory != nil || step.parallelCondition.base != 0 || step.condition.Timeout != nil
}

// refusable says that the Server can refuse the command. No local activity runs
// behind one before the Server has recorded it: the outcome would be lost with
// the refusal, and the activity would run again on every try.
func (r *workflowReplay) refusable(command *workflowCommand) bool {
	switch command.Type {
	case localActivityCommand, versionMarkerCommand, cancelSelectionCommand:
		return false
	case resolveConditionCommand:
		return r.contested(command)
	case "record_side_effect":
		return command.WorkflowStream != nil
	}
	return true
}

// recordPrefix has the Server record what this task did so far. The workflow
// goes on in the same task, from the history with it.
func (r *workflowReplay) recordPrefix() error {
	r.scopeIntent = &scopeIntent{route: settleRoute, checkpoint: slices.Clone(r.prefix), start: len(r.steps) + 1}
	return r.yield(nil)
}

func (r *workflowReplay) evaluateCondition(predicate func() bool) bool {
	r.evaluatingCondition = true
	defer func() { r.evaluatingCondition = false }()
	return predicate()
}

// wrongCondition says how the next recorded step differs from a condition
// that waits.
func (r *workflowReplay) wrongCondition(wait *conditionWait) error {
	step := r.steps[r.cursor]
	switch {
	case step.condition == nil:
		return r.wrongCommand("condition wait", step.kind(), wait.source)
	case step.parallelCondition.base != 0:
		return r.wrongCommand("condition wait", "parallel condition", wait.source)
	case step.selectionHistory != nil:
		return r.wrongCommand("condition wait", "selection", wait.source)
	}
	if err := r.matchCondition(wait, step); err != nil {
		return err
	}
	return r.conditionMismatch("condition_wait_occurrence_history_mismatch", "recorded condition belongs to another logical wait", wait.source)
}

// matchCondition compares a condition with its recorded wait.
func (r *workflowReplay) matchCondition(wait *conditionWait, step replayStep) error {
	recorded := step.condition
	switch {
	case wait.fields.Key != recorded.Key:
		return r.conditionMismatch("condition_wait_key_mismatch", "workflow changed the recorded condition key", wait.source)
	case wait.fields.Revision != recorded.Revision:
		return r.conditionMismatch("condition_wait_definition_history_mismatch", "workflow changed the recorded predicate revision", wait.source)
	}
	return nil
}

func (r *workflowReplay) conditionMismatch(reason, detail string, source workflowcontext.Source) error {
	r.fault = shapeMismatch(r.cursor+1, "condition wait", "condition wait", reason, detail, source)
	return r.fault
}

func (r *workflowReplay) executeSignalHandler(handler registeredHandler[workflow.Context], view workflowcontext.ReadOnlyContext, frame []byte, live bool) (err error) {
	defer func() {
		if cause := recover(); cause != nil {
			err = fmt.Errorf("workflow signal handler panicked: %v", cause)
		}
	}()
	ctx, stop := r.handlerContext(view, live)
	defer stop()
	// The handler can hide the error of a mistake, and nobody else gets one.
	var mistake error
	ctx = workflowcontext.WithRefusal(ctx, func(err error) error {
		if mistake == nil {
			mistake = err
		}
		return err
	})
	if _, err = handler.execute(workflow.Context(ctx), frame, r.watch.run); mistake != nil {
		return mistake
	}
	return err
}

type signalHandlerFault struct {
	sequence int
	cause    error
}

func (err *signalHandlerFault) Error() string {
	return fmt.Sprintf("Go workflow signal handler failed: %v", err.cause)
}

func (err *signalHandlerFault) Unwrap() error { return err.cause }
