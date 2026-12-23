package worker

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/internal/names"
	"go.durable-workflow.com/sdk/internal/workflowcontext"
	"go.durable-workflow.com/sdk/workflow"
)

// inProcessTaskLimit stops a workflow that never ends.
const inProcessTaskLimit = 10_000

// InProcessOption says what happens to a workflow while RunWorkflowInProcess
// runs it.
type InProcessOption func(*inProcessPlan) error

type inProcessPlan struct {
	inputs   []inProcessInput
	children map[string]childFake
	open     map[string]bool
	external map[string]*workflow.ExternalSignalError
	// inputClock opens condition waits that move the clock, see conditionOccurrence.
	inputClock bool
}

type childFake func(ctx context.Context, arguments *avroEnvelope) (*avroEnvelope, error)

// inProcessInput is a signal, or the request to cancel the run.
type inProcessInput struct {
	after     time.Duration
	signal    string
	arguments *avroEnvelope
	value     *avroEnvelope
	reason    string
}

// InProcessSignal sends a signal once so much of the workflow's time has
// passed. A timer of an hour fires before a signal that comes after two hours.
// With after 0 the signal is there when the workflow waits for the first time.
// If the workflow continues as new before that, the next run receives it.
func InProcessSignal[In any](ref dw.SignalRef[In], input In, after time.Duration) InProcessOption {
	return func(plan *inProcessPlan) error {
		value, err := avro.ValueOf(input)
		if err != nil {
			return fmt.Errorf("encode the input of signal %q: %w", ref.Name(), err)
		}
		arguments, err := avro.EncodeBlob(avro.Array(value))
		if err != nil {
			return fmt.Errorf("encode the input of signal %q: %w", ref.Name(), err)
		}
		applied, err := avro.EncodeBlob(value)
		if err != nil {
			return fmt.Errorf("encode the input of signal %q: %w", ref.Name(), err)
		}
		plan.inputs = append(plan.inputs, inProcessInput{
			after: max(after, 0), signal: names.TrimWire(ref.Name()),
			arguments: &avroEnvelope{Codec: "avro", Blob: arguments}, value: &avroEnvelope{Codec: "avro", Blob: applied},
		})
		return nil
	}
}

// InProcessCancellation requests the cancellation of the run once so much of
// the workflow's time has passed. The step that the workflow waits for returns
// a [workflow.CancellationError], and the workflow can clean up.
func InProcessCancellation(reason string, after time.Duration) InProcessOption {
	return func(plan *inProcessPlan) error {
		if reason == "" {
			return errors.New("in-process cancellation requires a reason")
		}
		plan.inputs = append(plan.inputs, inProcessInput{after: max(after, 0), reason: reason})
		return nil
	}
}

// InProcessChild answers the calls of a child workflow. An error fails the
// child. The child's own workflow code doesn't run; test it on its own.
func InProcessChild[In, Out any](ref dw.WorkflowRef[In, Out], fake func(context.Context, In) (Out, error)) InProcessOption {
	return func(plan *inProcessPlan) error {
		if fake == nil {
			return fmt.Errorf("the fake of child workflow %q is nil", ref.Name())
		}
		plan.children[names.TrimWire(ref.Name())] = func(ctx context.Context, arguments *avroEnvelope) (*avroEnvelope, error) {
			var input In
			value, err := avro.DecodeBlob(arguments.Blob)
			if err == nil {
				if items, listed := value.Items(); listed && len(items) == 1 {
					err = items[0].Decode(&input)
				} else {
					err = errors.New("expected one argument")
				}
			}
			if err != nil {
				return nil, fmt.Errorf("decode the input of child workflow %q: %w", ref.Name(), err)
			}
			output, err := fake(ctx, input)
			if err != nil {
				return nil, err
			}
			if value, err = avro.ValueOf(output); err != nil {
				return nil, fmt.Errorf("encode the result of child workflow %q: %w", ref.Name(), err)
			}
			blob, err := avro.EncodeBlob(value)
			return &avroEnvelope{Codec: "avro", Blob: blob}, err
		}
		return nil
	}
}

// InProcessNeverFinishes leaves every call of an activity or a child workflow
// open, for example so that a timer or a signal wins the race against it.
func InProcessNeverFinishes(ref interface{ Name() string }) InProcessOption {
	return func(plan *inProcessPlan) error {
		plan.open[names.TrimWire(ref.Name())] = true
		return nil
	}
}

// InProcessExternalSignal sets the outcome of the signals that the workflow
// sends to another workflow. Without it, every signal is delivered.
func InProcessExternalSignal(workflowID string, outcome workflow.ExternalSignalOutcome, reason string) InProcessOption {
	return func(plan *inProcessPlan) error {
		plan.external[workflowID] = &workflow.ExternalSignalError{Outcome: outcome, Reason: reason}
		return nil
	}
}

// InProcessSentSignal is a signal that the workflow sent to another workflow.
type InProcessSentSignal struct {
	WorkflowID string
	RunID      string
	SignalName string
	// Input is the decoded input: a map, a list, a string, a number or a bool.
	Input any
}

// inProcessStep is a command that is still open.
type inProcessStep struct {
	command workflowCommand
	id      string
	fields  map[string]any
	// due is when the step ends or its next attempt starts. never is set for
	// a step that ends only by an input.
	due     time.Time
	never   bool
	attempt int
	record  map[string]any
	timer   map[string]any
}

type inProcessRun struct {
	inProcessHistory
	ctx        context.Context
	registered registryDeclaration
	plan       inProcessPlan
	now        time.Time
	begin      time.Time
	open       map[int]*inProcessStep
	deadlines  map[string]time.Time
	inputs     int // signals received
	sent       []InProcessSentSignal
	pending    *receivedSignal
	reached    map[string]string // the parents of scopes that aren't shielded
	cancelled  bool
	delivered  bool
	cleanupEnd time.Time
	// cancellation is the recorded context, and delivery the event that
	// interrupted a step.
	cancellation     map[string]any
	delivery         string
	deliverySequence int
}

// groupFields are the parallel or selection metadata of a command.
func groupFields(command *workflowCommand) (map[string]any, error) {
	body, err := json.Marshal(command.parallelGroup)
	if err != nil {
		return nil, err
	}
	fields := map[string]any{}
	if err := json.Unmarshal(body, &fields); err != nil {
		return nil, err
	}
	if command.MemberScope != "" {
		fields["cancellation_scope_id"] = command.MemberScope
	}
	return fields, nil
}

// opensStep reports whether the workflow waits for the outcome of a command.
func opensStep(command string) bool {
	switch command {
	case "start_timer", "schedule_activity", "start_child_workflow", "open_signal_wait", "open_condition_wait":
		return true
	}
	return false
}

// recordCommands records the commands of a workflow task and opens the steps
// that end later.
func (run *inProcessRun) recordCommands(commands []workflowCommand) error {
	for index := range commands {
		command := commands[index]
		if command.Sequence == 0 {
			command.Sequence = run.nextSequence()
		}
		fields, err := groupFields(&command)
		if err != nil {
			return err
		}
		fields["sequence"] = command.Sequence
		step := &inProcessStep{command: command, fields: fields, due: run.now}
		switch command.Type {
		case "start_timer":
			err = run.openTimer(step)
		case "schedule_activity", preparedLocalGroupCommand:
			err = run.openActivity(step)
		case "start_child_workflow":
			err = run.openChild(step)
		case "open_signal_wait":
			step.id, step.never = fmt.Sprintf("signal-wait-%d", command.Sequence), true
			fields["signal_name"], fields["signal_wait_id"] = command.SignalName, step.id
			err = run.record("SignalWaitOpened", run.now, fields)
		case "open_condition_wait":
			err = run.openCondition(step)
		case cancelSelectionCommand:
			err = run.cancelMember(command)
			step = nil
		case externalSignalCommand:
			err = run.signalExternal(command, fields)
			step = nil
		default:
			err = run.recordPrefix(run.now, commands[index:index+1])
			step = nil
		}
		if err != nil {
			return err
		}
		if step != nil {
			run.open[command.Sequence] = step
		}
	}
	return nil
}

func (run *inProcessRun) openTimer(step *inProcessStep) error {
	command := step.command
	step.due = run.now.Add(time.Duration(command.DelaySeconds) * time.Second)
	if step.due.Year() > 9999 {
		return errors.New("in-process workflow timer exceeded the history timestamp range")
	}
	step.id = fmt.Sprintf("timer-%d", command.Sequence)
	maps.Copy(step.fields, map[string]any{"timer_id": step.id, "delay_seconds": command.DelaySeconds, "fire_at": step.due})
	step.timer = map[string]any{
		"id": step.id, "sequence": command.Sequence, "status": "pending", "delay_seconds": command.DelaySeconds,
		"created_at": run.now, "fire_at": step.due, "fired_at": nil,
	}
	run.timers = append(run.timers, step.timer)
	return run.record("TimerScheduled", run.now, step.fields)
}

func (run *inProcessRun) openCondition(step *inProcessStep) error {
	command := step.command
	step.id = fmt.Sprintf("condition-wait-%d", command.Sequence)
	fields, err := jsonFields(command.conditionFields)
	if err != nil {
		return err
	}
	maps.Copy(step.fields, fields)
	step.fields["condition_wait_id"] = step.id
	step.never = command.Timeout == nil
	if step.never {
		return run.record("ConditionWaitOpened", run.now, step.fields)
	}
	deadline, reopened := run.deadlines[command.Occurrence]
	if !reopened {
		deadline = run.now.Add(time.Duration(*command.Timeout) * time.Second)
		run.deadlines[command.Occurrence] = deadline
	}
	step.due = deadline
	if err := run.record("ConditionWaitOpened", run.now, with(step.fields, map[string]any{"occurrence_deadline_at": deadline})); err != nil {
		return err
	}
	timerID := fmt.Sprintf("timer-%d", command.Sequence)
	step.timer = map[string]any{
		"id": timerID, "sequence": command.Sequence, "status": "pending", "delay_seconds": *command.Timeout,
		"created_at": run.now, "fire_at": deadline, "fired_at": nil,
	}
	run.timers = append(run.timers, step.timer)
	return run.record("TimerScheduled", run.now, step.conditionTimer())
}

// conditionTimer are the fields of a condition's timeout.
func (step *inProcessStep) conditionTimer() map[string]any {
	fields := with(step.fields, map[string]any{
		"timer_id": step.timer["id"], "delay_seconds": step.timer["delay_seconds"], "fire_at": step.timer["fire_at"],
		"timer_kind": "condition_timeout",
	})
	delete(fields, "timeout_seconds")
	return fields
}

func jsonFields(value any) (map[string]any, error) {
	body, err := json.Marshal(value)
	if err != nil {
		return nil, err
	}
	fields := map[string]any{}
	return fields, json.Unmarshal(body, &fields)
}

func (run *inProcessRun) signalExternal(command workflowCommand, fields map[string]any) error {
	value, err := avro.DecodeBlob(command.Arguments.Blob)
	if err != nil {
		return fmt.Errorf("decode the input of external signal %q: %w", command.SignalName, err)
	}
	if items, listed := value.Items(); listed && len(items) == 1 {
		value = items[0]
	}
	run.sent = append(run.sent, InProcessSentSignal{
		WorkflowID: command.TargetWorkflowID, RunID: command.TargetRunID, SignalName: command.SignalName, Input: value.Interface(),
	})
	maps.Copy(fields, map[string]any{
		"target_workflow_instance_id": command.TargetWorkflowID, "signal_name": command.SignalName,
		"arguments": command.Arguments, "request_id": fmt.Sprintf("external-signal-%d", command.Sequence),
	})
	if command.TargetRunID != "" {
		fields["target_workflow_run_id"] = command.TargetRunID
	}
	if err := run.record("ExternalSignalRequested", run.now, fields); err != nil {
		return err
	}
	if refused := run.plan.external[command.TargetWorkflowID]; refused != nil {
		return run.record("ExternalSignalFailed", run.now, with(fields, map[string]any{"outcome": refused.Outcome, "reason": refused.Reason}))
	}
	if command.TargetRunID == "" {
		fields["target_workflow_run_id"] = command.TargetWorkflowID + "-run"
	}
	return run.record("ExternalSignalDelivered", run.now, with(fields, map[string]any{"outcome": "delivered"}))
}

// cancelMember stops the member that lost a selection.
func (run *inProcessRun) cancelMember(command workflowCommand) error {
	step := run.open[command.SelectionBase]
	if step == nil {
		return errors.New("in-process workflow cancelled a selection member that isn't open")
	}
	delete(run.open, command.SelectionBase)
	kind, fields := "TimerCancelled", with(step.fields, map[string]any{"cancelled_at": run.now})
	if step.command.Type == "schedule_activity" {
		kind = "ActivityCancelled"
		delete(fields, "activity")
		step.record["status"], step.record["closed_at"] = "cancelled", run.now
	} else {
		step.timer["status"] = "cancelled"
	}
	if err := run.record(kind, run.now, fields); err != nil {
		return err
	}
	receipt, err := jsonFields(command.selectionReceipt)
	if err != nil {
		return err
	}
	return run.record("SelectionOperationCancelled", run.now, with(receipt, map[string]any{"cancelled_at": run.now}))
}

// goOn ends what is due next, until the workflow can go on.
func (run *inProcessRun) goOn() (*claimedSignal, error) {
	if err := run.scopeCancelled(); err != nil {
		return nil, err
	}
	for {
		var next *inProcessStep
		for _, sequence := range slices.Sorted(maps.Keys(run.open)) {
			if step := run.open[sequence]; !step.never && (next == nil || step.due.Before(next.due)) {
				next = step
			}
		}
		if len(run.plan.inputs) != 0 {
			input := run.plan.inputs[0]
			if at := run.begin.Add(input.after); next == nil || !at.After(next.due) {
				run.plan.inputs = run.plan.inputs[1:]
				if at.After(run.now) {
					run.now = at
				}
				if input.signal == "" {
					return nil, run.requestCancellation(input.reason)
				}
				return run.receive(input)
			}
		}
		if next == nil {
			return nil, fmt.Errorf("the workflow waits for %s, and nothing in this test ends the wait: send a signal with InProcessSignal", run.waitsFor())
		}
		if run.cancelled && next.due.After(run.cleanupEnd) {
			return nil, fmt.Errorf("the workflow's cleanup didn't end in %s: it still waits for %s", inProcessCleanup, run.waitsFor())
		}
		if next.due.After(run.now) {
			run.now = next.due
		}
		ended, err := run.end(next)
		if err != nil || ended {
			return nil, err
		}
	}
}

// waitsFor names the open steps for an error message.
func (run *inProcessRun) waitsFor() string {
	var waits []string
	for _, sequence := range slices.Sorted(maps.Keys(run.open)) {
		command := run.open[sequence].command
		switch command.Type {
		case "open_signal_wait":
			waits = append(waits, fmt.Sprintf("signal %q", command.SignalName))
		case "open_condition_wait":
			waits = append(waits, fmt.Sprintf("condition %q", command.Key))
		case "schedule_activity":
			waits = append(waits, fmt.Sprintf("activity %q", command.ActivityType))
		case "start_child_workflow":
			waits = append(waits, fmt.Sprintf("child workflow %q", command.WorkflowType))
		default:
			waits = append(waits, "a timer")
		}
	}
	if len(waits) == 0 {
		return "a step that this test can't end"
	}
	return strings.Join(waits, " and ")
}

// end ends a step, or runs the next attempt of an activity or a child. It
// reports whether the step ended.
func (run *inProcessRun) end(step *inProcessStep) (bool, error) {
	var kind string
	var fields map[string]any
	var err error
	switch step.command.Type {
	case "start_timer":
		kind, fields = "TimerFired", step.fields
	case "open_condition_wait":
		kind, fields = "TimerFired", step.conditionTimer()
	case "schedule_activity":
		kind, fields, err = run.attemptActivity(step)
	case "start_child_workflow":
		kind, fields, err = run.attemptChild(step)
	}
	if err != nil || kind == "" {
		return false, err
	}
	if step.timer != nil {
		step.timer["status"], step.timer["fired_at"] = "fired", run.now
	}
	delete(run.open, step.command.Sequence)
	if err := run.record(kind, run.now, fields); err != nil {
		return false, err
	}
	failed := kind == "ActivityFailed" || kind == "ChildRunFailed"
	if err := run.resolveSelection(step, !failed); err != nil || !failed {
		return true, err
	}
	return true, run.cancelRemaining(step)
}

// cancelRemaining stops the open activities and timers of a group with that
// policy after its first failure. The failure is the last event.
func (run *inProcessRun) cancelRemaining(failed *inProcessStep) error {
	group := failed.command.parallelGroup
	if group.Policy != groupPolicyCancelRemaining || len(group.Path) == 0 {
		return nil
	}
	outer := group.Path[0]
	member := failed.command.Sequence - outer.Base
	cause := groupCancellationCause{
		Schema: groupCancellationSchema, Policy: group.Policy, FailureSequence: len(run.events), FailedMember: &member,
	}
	for sequence := outer.Base; sequence < outer.Base+outer.Size; sequence++ {
		step := run.open[sequence]
		if step == nil {
			continue
		}
		kind := "TimerCancelled"
		switch step.command.Type {
		case "schedule_activity":
			kind = "ActivityCancelled"
			step.record["status"], step.record["closed_at"] = "cancelled", run.now
		case "start_timer":
			step.timer["status"] = "cancelled"
		default:
			continue
		}
		delete(run.open, sequence)
		if err := run.record(kind, run.now, with(step.fields, map[string]any{
			"cancelled_at": run.now, "parallel_group_cancellation": cause,
		})); err != nil {
			return err
		}
	}
	return nil
}

// resolveSelection records the winner of the selection that the step belongs
// to, if the step decided it. The step's own event is the last one.
func (run *inProcessRun) resolveSelection(step *inProcessStep, completed bool) error {
	path := step.command.Path
	if len(path) == 0 || path[0].Mode != "select" {
		return nil
	}
	frame := path[0]
	member := frame.selectionMemberFields
	for _, event := range run.events {
		var winner selectionWinner
		if event.Kind == "SelectionResolved" && json.Unmarshal(event.Payload, &winner) == nil && winner.SelectionGroupID == frame.ID {
			return nil
		}
	}
	identity := step.id
	switch member.Kind {
	case "group":
		for sequence := member.Base; completed && sequence < member.Base+member.Size; sequence++ {
			if run.open[sequence] != nil {
				return nil
			}
		}
		identity = fmt.Sprintf("group:%d:%d", member.Base, member.Size)
	case "condition":
		identity = fmt.Sprintf("condition-wait-%d", member.Base)
	}
	outcome := "completed"
	if !completed {
		outcome = "failed"
	}
	last := run.events[len(run.events)-1]
	return run.record("SelectionResolved", run.now, map[string]any{
		"selection_group_id": frame.ID, "selection_group_base_sequence": frame.Base, "selection_group_size": frame.Size,
		"member_key": member.Key, "member_index": member.Index, "member_base_sequence": member.Base, "member_size": member.Size,
		"operation_kind": member.Kind, "operation_identity": identity,
		"outcome": outcome, "resolution_event_id": last.ID, "resolution_event_type": last.Kind,
	})
}

// receive records a signal and returns the claim of the workflow task that
// delivers it.
func (run *inProcessRun) receive(input inProcessInput) (*claimedSignal, error) {
	run.inputs++
	command := fmt.Sprintf("signal-%d", run.inputs)
	wait := bufferedSignalWait + command
	for _, sequence := range slices.Sorted(maps.Keys(run.open)) {
		if step := run.open[sequence]; step.command.Type == "open_signal_wait" && step.command.SignalName == input.signal {
			wait = step.id
			break
		}
	}
	arguments, err := json.Marshal(input.arguments)
	if err != nil {
		return nil, err
	}
	fields := run.signalFields(input, command, wait)
	fields["workflow_instance_id"], fields["workflow_run_id"], fields["arguments"] = run.workflowID, run.runID, input.arguments
	if err := run.record("SignalReceived", run.now, fields); err != nil {
		return nil, err
	}
	run.pending = &receivedSignal{input: input, command: command, wait: wait}
	return &claimedSignal{ResumeKind: "workflow_signal", Name: input.signal, ID: command + "-id", Command: command, Arguments: arguments, Run: run.runID}, nil
}

type receivedSignal struct {
	input         inProcessInput
	command, wait string
}

func (run *inProcessRun) signalFields(input inProcessInput, command, wait string) map[string]any {
	return map[string]any{
		"workflow_command_id": command, "signal_id": command + "-id", "signal_name": input.signal, "signal_wait_id": wait,
	}
}

// wokenConditions are the condition waits that a signal closes: the last one,
// and the others of its group. An older one stays open, for example the loser
// of a race.
func (run *inProcessRun) wokenConditions() []*inProcessStep {
	var woken []*inProcessStep
	for _, sequence := range slices.Backward(slices.Sorted(maps.Keys(run.open))) {
		step := run.open[sequence]
		if step.command.Type != "open_condition_wait" {
			continue
		}
		if len(woken) != 0 {
			last, path := woken[0].command.Path, step.command.Path
			if len(last) == 0 || len(path) == 0 || last[0].Mode == "select" || last[0].ID != path[0].ID {
				continue
			}
		}
		woken = append(woken, step)
	}
	slices.Reverse(woken)
	return woken
}

// apply records that the workflow task delivered a signal, before the task's
// commands. If the workflow waits on, its commands open the wait again.
func (run *inProcessRun) apply(signal *receivedSignal, commands []workflowCommand) error {
	if err := run.record("MessageCursorAdvanced", run.now, map[string]any{
		"stream_key": "instance:" + run.workflowID, "previous_position": run.inputs - 1, "new_position": run.inputs,
	}); err != nil {
		return err
	}
	fields := run.signalFields(signal.input, signal.command, signal.wait)
	fields["value"] = signal.input.value
	var taken *inProcessStep
	for _, step := range run.open {
		if step.command.Type == "open_signal_wait" && step.id == signal.wait {
			taken = step
			fields["sequence"] = step.command.Sequence
		}
	}
	if err := run.record("SignalApplied", run.now, fields); err != nil {
		return err
	}
	if taken != nil {
		delete(run.open, taken.command.Sequence)
		return run.resolveSelection(taken, true)
	}
	for _, step := range run.wokenConditions() {
		delete(run.open, step.command.Sequence)
		reopened := slices.ContainsFunc(commands, func(command workflowCommand) bool {
			return command.Type == "open_condition_wait" && command.Occurrence == step.command.Occurrence
		})
		satisfied := with(step.fields, map[string]any{
			"workflow_signal_id": signal.command + "-id", "signal_name": signal.input.signal, "signal_wait_id": signal.wait,
			"condition_wait_reopened": reopened,
		})
		if step.timer != nil {
			satisfied["timer_id"] = step.timer["id"]
		}
		if err := run.record("ConditionWaitSatisfied", run.now, satisfied); err != nil {
			return err
		}
		if !reopened {
			if err := run.resolveSelection(step, true); err != nil {
				return err
			}
		}
		if step.timer != nil {
			step.timer["status"] = "cancelled"
			if err := run.record("TimerCancelled", run.now, with(step.conditionTimer(), map[string]any{"cancelled_at": run.now})); err != nil {
				return err
			}
		}
	}
	return nil
}

func (run *inProcessRun) openChild(step *inProcessStep) error {
	command := step.command
	name := command.WorkflowType
	step.never = run.plan.open[name]
	if !step.never && run.plan.children[name] == nil {
		return fmt.Errorf("no fake for child workflow %q: add one with InProcessChild", name)
	}
	workflowID := command.TargetWorkflowID
	if workflowID == "" {
		workflowID = fmt.Sprintf("%s-child-%d", run.workflowID, command.Sequence)
	}
	maps.Copy(step.fields, map[string]any{
		"child_call_id": fmt.Sprintf("child-call-%d", command.Sequence), "child_workflow_instance_id": workflowID,
		"child_workflow_type": name, "child_workflow_class": name,
		"parent_close_policy": childPolicy(command.ParentClosePolicy), "cancellation_policy": childPolicy(command.CancellationPolicy),
	})
	if command.TargetWorkflowID != "" {
		step.fields["requested_child_id"] = command.TargetWorkflowID
	}
	step.nextChildRun(run.runID)
	if err := run.record("ChildWorkflowScheduled", run.now, step.fields); err != nil {
		return err
	}
	step.fields["child_run_number"] = step.attempt
	return run.record("ChildRunStarted", run.now, step.fields)
}

func (step *inProcessStep) nextChildRun(parent string) {
	step.attempt++
	step.id = fmt.Sprintf("%s-child-%d-run-%d", parent, step.command.Sequence, step.attempt)
	step.fields["child_workflow_run_id"], step.fields["workflow_link_id"] = step.id, step.id+"-link"
}

func (run *inProcessRun) attemptChild(step *inProcessStep) (string, map[string]any, error) {
	name := step.command.WorkflowType
	result, failed := run.plan.children[name](run.ctx, step.command.Arguments)
	if err := run.ctx.Err(); err != nil {
		return "", nil, err
	}
	if failed == nil {
		return "ChildRunCompleted", with(step.fields, map[string]any{"child_status": "completed", "closed_reason": "completed", "result": result}), nil
	}
	report := workflowRunFailure(failed)
	policy := step.command.RetryPolicy
	if policy != nil && step.attempt < policy.MaxAttempts && !report.NonRetryable && !slices.Contains(policy.NonRetryableErrorTypes, report.Type) {
		step.due = run.now.Add(time.Duration(localBackoff(policy, step.attempt)) * time.Second)
		previous := step.id
		step.nextChildRun(run.runID)
		step.fields["child_run_number"], step.fields["retry_of_child_workflow_run_id"] = step.attempt, previous
		return "", nil, run.record("ChildRunStarted", run.now, step.fields)
	}
	return "ChildRunFailed", with(step.fields, map[string]any{
		"child_status": "failed", "closed_reason": "failed", "failure_id": step.id + "-failure", "failure_category": "application",
		"exception_class": "ApplicationError", "exception_type": report.Type, "message": report.Message,
		"non_retryable": report.NonRetryable, "exception": report,
	}), nil
}

// openLocals opens the local activities of a group or a scope. The Server
// admits them one by one, so they wait like other activities.
func (run *inProcessRun) openLocals(intent *preparedIntent) error {
	commands := slices.Clone(intent.group)
	for index := range commands {
		commands[index].Sequence = intent.groupStart + index
	}
	for _, call := range intent.calls {
		if run.open[call.sequence] == nil {
			command := call.descriptor
			command.Type, command.Sequence = preparedLocalGroupCommand, call.sequence
			commands = append(commands, command)
		}
	}
	return run.recordCommands(commands)
}

func (run *inProcessRun) openActivity(step *inProcessStep) error {
	command := &step.command
	name := command.ActivityType
	step.never = run.plan.open[name]
	if _, found := run.registered.ActivityHandlers[name]; !found && !step.never {
		return fmt.Errorf("no in-process activity fake is registered for %q", name)
	}
	step.id = fmt.Sprintf("activity-%d", command.Sequence)
	maps.Copy(step.fields, map[string]any{"activity_type": name, "activity_execution_id": step.id})
	schedule := map[string]any{"arguments": command.Arguments}
	if command.Type == preparedLocalGroupCommand {
		// From here on it differs from other activities only in the history.
		command.Type = "schedule_activity"
		step.fields["execution_mode"], step.fields["local_activity"], schedule["execution_mode"] = "local", true, "local"
	}
	if command.TaskQueue != "" {
		schedule["queue"] = command.TaskQueue
	}
	if command.CancellationPolicy != "" {
		schedule["cancellation_policy"] = command.CancellationPolicy
	}
	if command.WorkerSession != nil {
		schedule["worker_session"] = command.WorkerSession
	}
	if command.RetryPolicy != nil || command.ActivityTimeouts != (workflowcontext.ActivityTimeouts{}) {
		var recorded activitySchedule
		if command.RetryPolicy != nil {
			recorded.Policy.ActivityRetryPolicy = *command.RetryPolicy
		}
		recorded.Policy.ActivityTimeouts = command.ActivityTimeouts
		schedule["retry_policy"] = recorded.Policy
	}
	step.record = map[string]any{
		"id": step.id, "sequence": command.Sequence, "activity_type": name,
		"status": "pending", "payload_codec": "avro", "arguments": command.Arguments, "result": nil,
		"created_at": run.now, "started_at": nil, "closed_at": nil,
	}
	if step.fields["local_activity"] == true {
		step.record["execution_mode"] = "local"
	}
	run.activities = append(run.activities, step.record)
	return run.record("ActivityScheduled", run.now, with(step.fields, map[string]any{"activity": schedule}))
}

// attemptActivity runs the fake once.
func (run *inProcessRun) attemptActivity(step *inProcessStep) (string, map[string]any, error) {
	command := &step.command
	arguments, err := json.Marshal(command.Arguments)
	if err != nil {
		return "", nil, err
	}
	step.attempt++
	attemptID := inProcessAttemptID("attempt", command.Sequence, step.attempt)
	step.fields["activity_attempt_id"] = attemptID
	if err := run.record("ActivityStarted", run.now, step.fields); err != nil {
		return "", nil, err
	}
	attempt := map[string]any{"id": attemptID, "status": "running", "started_at": run.now, "closed_at": nil}
	attempts, _ := step.record["attempts"].([]map[string]any)
	if attempts == nil {
		step.record["started_at"] = run.now
	}
	step.record["status"], step.record["attempts"] = "running", append(attempts, attempt)
	step.record["attempt_count"], step.record["current_attempt_id"] = step.attempt, attemptID
	info := ActivityAttemptInfo{ActivityInfo: ActivityInfo{ExecutionID: step.id, AttemptID: attemptID, AttemptNumber: step.attempt}, ActivityType: command.ActivityType}
	result, failed := invokeActivity(context.WithValue(run.ctx, activityInfoKey{}, info.ActivityInfo), run.registered.ActivityHandlers[command.ActivityType],
		&activityClaim{PayloadCodec: "avro", Arguments: arguments}, replayPayloadReader{}, nil, info)
	if err := run.ctx.Err(); err != nil {
		return "", nil, err
	}
	attempt["closed_at"] = run.now
	if failed == nil {
		payload := avroEnvelope{Codec: "avro", Blob: base64.StdEncoding.EncodeToString(result)}
		attempt["status"], step.record["status"], step.record["result"], step.record["closed_at"] = "completed", "completed", payload, run.now
		return "ActivityCompleted", with(step.fields, map[string]any{"result": payload}), nil
	}
	attempt["status"] = "failed"
	run.fakeErrors[attemptID] = failed
	report, retried := inProcessFailure(failed, command.RetryPolicy, step.attempt)
	fields := inProcessFailureFields(step.fields, attemptID, report)
	if !retried {
		step.record["status"], step.record["closed_at"] = "failed", run.now
		return "ActivityFailed", fields, nil
	}
	step.due = run.now.Add(time.Duration(localBackoff(command.RetryPolicy, step.attempt)) * time.Second)
	if step.due.Year() > 9999 {
		return "", nil, errors.New("in-process workflow retry exceeded the history timestamp range")
	}
	return "", nil, run.record("ActivityRetryScheduled", run.now, fields)
}
