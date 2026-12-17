package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"

	"go.durable-workflow.com/sdk/avro"
)

const selectionSize = 2

type selectionMemberFields struct {
	Key   *json.RawMessage `json:"selection_member_key,omitempty"`
	Index *int             `json:"selection_member_index,omitempty"`
	Base  int              `json:"selection_member_base_sequence,omitempty"`
	Size  int              `json:"selection_member_size,omitempty"`
	Kind  string           `json:"selection_member_kind,omitempty"`
}

type selectionMember struct {
	base  int
	index int
	key   string
	kind  string
	// group is the selection's kind: signal for two signals, else mixed.
	group string
}

// selectionPair reports whether two member kinds form a selection Native
// admits, and that selection's group kind.
func selectionPair(first, second string) (string, bool) {
	switch first + "+" + second {
	case "activity+timer", "timer+activity", "child+signal", "signal+child":
		return "mixed", true
	case "signal+signal":
		return "signal", true
	}
	return "", false
}

func (member selectionMember) id() string {
	return fmt.Sprintf("select-calls:%d:%d", member.base, selectionSize)
}

func (member selectionMember) wire() parallelGroup {
	index := member.index
	key := json.RawMessage(member.key)
	frame := parallelGroupFrame{
		ID: member.id(), Kind: member.group, Mode: "select", Base: member.base, Size: selectionSize, Index: &index,
		selectionMemberFields: selectionMemberFields{
			Key: &key, Index: &index, Base: member.base + index, Size: 1, Kind: member.kind,
		},
	}
	return parallelGroup{parallelGroupFrame: frame, Path: []parallelGroupFrame{frame}}
}

func selectionKey(key *json.RawMessage) string {
	if key == nil {
		return ""
	}
	var name string
	if json.Unmarshal(*key, &name) == nil && name != "" {
		encoded, _ := json.Marshal(name)
		return string(encoded)
	}
	var number int64
	if json.Unmarshal(*key, &number) == nil && string(*key) != "null" && number >= 0 {
		return strconv.FormatInt(number, 10)
	}
	return ""
}

func (group parallelGroup) selection(sequence int, kind string) (selectionMember, error) {
	top := group.parallelGroupFrame
	selection := top.Mode == "select"
	for _, frame := range group.Path {
		selection = selection || frame.Mode == "select"
	}
	if !selection {
		return selectionMember{}, nil
	}
	invalid := errors.New("workflow history has invalid or unsupported selection metadata")
	known := kind == "activity" || kind == "timer" || kind == "child" || kind == "signal"
	if len(group.Path) != 1 || top.Index == nil || !known || (top.Kind != "mixed" && (top.Kind != "signal" || kind != "signal")) ||
		top.Base < 1 || top.Base > math.MaxInt-selectionSize || *top.Index < 0 || *top.Index >= selectionSize {
		return selectionMember{}, invalid
	}
	member := selectionMember{base: top.Base, index: *top.Index, key: selectionKey(top.Key), kind: kind, group: top.Kind}
	if member.key == "" || sequence != member.base+member.index ||
		!member.matchesFrame(top) || !member.matchesFrame(group.Path[0]) {
		return selectionMember{}, invalid
	}
	return member, nil
}

func (member selectionMember) matchesFrame(frame parallelGroupFrame) bool {
	return frame.ID == member.id() && frame.Kind == member.group && frame.Mode == "select" && frame.Policy == "" &&
		frame.Base == member.base && frame.Size == selectionSize && frame.Index != nil && *frame.Index == member.index &&
		frame.selectionMemberFields.Index != nil && *frame.selectionMemberFields.Index == member.index &&
		frame.selectionMemberFields.Size == 1 && frame.selectionMemberFields.Base == member.base+member.index &&
		frame.selectionMemberFields.Kind == member.kind && selectionKey(frame.Key) == member.key
}

type selectionReceipt struct {
	SelectionGroupID  string           `json:"selection_group_id"`
	SelectionKey      *json.RawMessage `json:"member_key"`
	SelectionIndex    *int             `json:"member_index"`
	SelectionBase     int              `json:"member_base_sequence"`
	SelectionSize     int              `json:"member_size"`
	SelectionKind     string           `json:"operation_kind"`
	SelectionIdentity string           `json:"operation_identity"`
}

func (receipt selectionReceipt) matches(step replayStep) bool {
	member := step.selection
	return member.base != 0 && receipt.SelectionGroupID == member.id() && receipt.SelectionIndex != nil &&
		*receipt.SelectionIndex == member.index && receipt.SelectionBase == member.base+member.index && receipt.SelectionSize == 1 &&
		receipt.SelectionKind == member.kind && selectionKey(receipt.SelectionKey) == member.key && receipt.SelectionIdentity == step.selectionIdentity()
}

// selectionIdentity is the operation identity Native records for a
// selection member: a child's run ID, or the step's durable ID.
func (step replayStep) selectionIdentity() string {
	if step.child != nil {
		return step.child.identity.ChildRunID
	}
	return step.id
}

func (member selectionMember) cancellation(identity string) *selectionReceipt {
	index := member.index
	key := json.RawMessage(member.key)
	return &selectionReceipt{
		SelectionGroupID: member.id(), SelectionKey: &key, SelectionIndex: &index, SelectionBase: member.base + index, SelectionSize: 1,
		SelectionKind: member.kind, SelectionIdentity: identity,
	}
}

type selectionWinner struct {
	selectionReceipt
	GroupBase int    `json:"selection_group_base_sequence"`
	GroupSize int    `json:"selection_group_size"`
	Outcome   string `json:"outcome"`
	EventID   string `json:"resolution_event_id"`
	EventType string `json:"resolution_event_type"`
}

type selectionHistory struct {
	winner       int
	resolvedAt   int
	stopAt       int
	cancelledAt  int
	closeCleanup bool
	applied      bool
	cancelTurn   int
	cancelCursor int
	consumed     bool
}

func selectionSteps(steps []replayStep, base int) ([]replayStep, bool) {
	if base < 1 || len(steps)-base+1 < selectionSize {
		return nil, false
	}
	pair := steps[base-1 : base-1+selectionSize]
	left, right := pair[0].selection, pair[1].selection
	group, admitted := selectionPair(left.kind, right.kind)
	return pair, pair[0].selectionHistory != nil && admitted && left.group == group && right.group == group &&
		left.base == base && right.base == base && left.index == 0 && right.index == 1 &&
		left.key != right.key && pair[0].selectionHistory == pair[1].selectionHistory
}

func recordSelectionWinner(history []historyEvent, event historyEvent, steps []replayStep) error {
	invalid := errors.New("selection winner does not reference its first physical terminal event")
	var winner selectionWinner
	if json.Unmarshal(event.Payload, &winner) != nil || winner.SelectionIndex == nil ||
		*winner.SelectionIndex < 0 || *winner.SelectionIndex >= selectionSize || winner.GroupSize != selectionSize {
		return invalid
	}
	pair, complete := selectionSteps(steps, winner.GroupBase)
	if !complete {
		return invalid
	}
	selected, other := pair[*winner.SelectionIndex], pair[1-*winner.SelectionIndex]
	group := selected.selectionHistory
	if group.resolvedAt != 0 || !winner.selectionReceipt.matches(selected) ||
		selected.resolvedAt < 1 || selected.resolvedAt != event.Sequence-1 ||
		(other.resolvedAt != 0 && other.resolvedAt < selected.resolvedAt) {
		return invalid
	}
	terminal := history[selected.resolvedAt-1]
	outcome := "completed"
	switch terminal.Kind {
	case "ActivityFailed", "ActivityTimedOut", "ChildRunFailed", "ChildRunCancelled", "ChildRunTerminated":
		outcome = "failed"
	}
	if terminal.ID == "" || winner.EventID != terminal.ID || winner.EventType != terminal.Kind ||
		winner.Outcome != outcome {
		return invalid
	}
	group.winner, group.resolvedAt = *winner.SelectionIndex, event.Sequence
	return nil
}

func recordSelectionOutcome(ctx context.Context, event historyEvent, payload stepEvent, steps []replayStep, reader replayPayloadReader, kind string) error {
	step := &steps[payload.Index-1]
	_, complete := selectionSteps(steps, step.selection.base)
	// Native records a child's start right after its schedule, before the
	// other member is scheduled.
	complete = complete || event.Kind == "ChildRunStarted"
	member, err := payload.parallelGroup.selection(payload.Index, kind)
	group := step.selectionHistory
	if err != nil || !complete || member != step.selection || (group.stopAt != 0 && group.winner != member.index) {
		return errors.New("selection outcome has no matching open member")
	}
	if kind == "child" {
		return step.recordChild(ctx, event, payload, reader)
	}
	if err := step.record(ctx, event, payload, reader); err != nil {
		return err
	}
	if !step.resolved.IsZero() {
		step.resolvedAt = event.Sequence
	}
	return nil
}

// lostSelection reports whether the step is a selection member whose
// selection another member already won.
func (step replayStep) lostSelection() bool {
	group := step.selectionHistory
	return group != nil && group.resolvedAt != 0 && group.winner != step.selection.index
}

// delivery is a signal Native applied to a losing selection wait, for the
// next AwaitSignal of its name. applied is zero for the signal the current
// task applies.
func (signal *signalStep) delivery(applied int) *signalDelivery {
	arguments := []avro.Value{signal.input}
	return &signalDelivery{
		receipt: signal.event, received: signal.received, receiptSequence: signal.receiptSequence,
		applied: applied, arguments: &arguments,
	}
}

// selectionSignalStep finds the open selection signal wait a signal event
// belongs to: by wait ID, or for an input cursor, the wait whose receipt it
// follows. It returns -1 when no selection wait takes the event.
func selectionSignalStep(steps []replayStep, kind string, payload stepEvent) int {
	for index := len(steps) - 1; index >= 0; index-- {
		step := steps[index]
		if step.selectionHistory == nil || step.signal == nil || !step.resolved.IsZero() {
			continue
		}
		if kind == "MessageCursorAdvanced" {
			if !step.signal.received.IsZero() && !step.signal.advanced {
				return index
			}
			continue
		}
		if payload.WaitID == step.id {
			return index
		}
	}
	return -1
}

func recordSelectionStop(event historyEvent, payload stepEvent, steps []replayStep, closing bool) error {
	invalid := errors.New("selection cancellation does not match its recorded losing member")
	step := &steps[payload.Index-1]
	_, complete := selectionSteps(steps, step.selection.base)
	group := step.selectionHistory
	member, err := payload.parallelGroup.selection(payload.Index, step.selection.kind)
	if err != nil || !complete || member != step.selection || group.resolvedAt == 0 || group.stopAt != 0 ||
		group.winner == step.selection.index || step.resolvedAt != 0 || event.CommandID != "" ||
		event.ID == "" || event.Recorded.IsZero() {
		return invalid
	}
	if step.activity != nil {
		activity := step.activity
		attempt := activity.attempt
		if attempt == "" {
			attempt = activity.previousAttempt
		}
		if event.Kind != "ActivityCancelled" || payload.ActivityID != step.id || payload.Activity != activity.name ||
			payload.AttemptID != attempt || activity.stop != nil {
			return invalid
		}
		activity.stop = &activityStopHistory{eventID: event.ID, attemptID: attempt, recordedAt: event.Recorded}
	} else if event.Kind != "TimerCancelled" || payload.TimerID != step.id || payload.Delay != step.delay {
		return invalid
	}
	group.stopAt = event.Sequence
	group.closeCleanup = closing
	return nil
}

func workflowClosingTask(kind string, task json.RawMessage) string {
	switch kind {
	case "WorkflowCompleted", "WorkflowFailed", "WorkflowContinuedAsNew":
		return selectionTaskID(task)
	}
	return ""
}

func selectionTaskID(task json.RawMessage) string {
	var identity string
	if json.Unmarshal(task, &identity) != nil {
		return ""
	}
	return identity
}

// A run's own terminal command settles its remaining open work. Only a
// trailing timer stop on the closing task or a run-close activity stop can
// belong to that cleanup.
func runCloseCleanupStart(history []historyEvent, task string) int {
	end := len(history)
	if task == "" {
		return end
	}
	for end > 0 {
		event := history[end-1]
		switch event.Kind {
		case "ActivityCancelled":
			var stop struct {
				Reason string `json:"cancellation_reason"`
			}
			if json.Unmarshal(event.Payload, &stop) != nil || stop.Reason != "run_closed" {
				return end
			}
		case "TimerCancelled":
			if selectionTaskID(event.TaskID) != task {
				return end
			}
		default:
			return end
		}
		end--
	}
	return end
}

func recordSelectionCancellation(event historyEvent, steps []replayStep) error {
	invalid := errors.New("selection cancellation receipt does not match its physical stop")
	var receipt selectionReceipt
	if json.Unmarshal(event.Payload, &receipt) != nil || receipt.SelectionBase < 1 || receipt.SelectionBase > len(steps) {
		return invalid
	}
	step := steps[receipt.SelectionBase-1]
	if !receipt.matches(step) {
		return invalid
	}
	group := step.selectionHistory
	if group.resolvedAt == 0 || group.winner == step.selection.index || group.cancelledAt != 0 || group.closeCleanup ||
		group.stopAt != event.Sequence-1 {
		return invalid
	}
	group.cancelledAt = event.Sequence
	group.cancelCursor = len(steps)
	return nil
}

func nextSelection(steps []replayStep, member selectionMember) (*selectionHistory, bool) {
	if member.base == 0 {
		return nil, true
	}
	if member.index == 0 {
		return &selectionHistory{}, acceptsNextSchedule(steps, parallelBarrierMember{})
	}
	if len(steps) == 0 {
		return nil, false
	}
	previous := steps[len(steps)-1]
	group, admitted := selectionPair(previous.selection.kind, member.kind)
	return previous.selectionHistory, admitted && previous.selection.group == group && member.group == group &&
		previous.selection.base == member.base && previous.selection.index == 0 && previous.selection.key != member.key
}

func checkSelectionHistory(steps []replayStep) error {
	for _, step := range steps {
		if step.selection.index != 0 || step.selectionHistory == nil {
			continue
		}
		paired, complete := selectionSteps(steps, step.selection.base)
		if !complete {
			return errors.New("workflow history ends inside a selection schedule")
		}
		group := step.selectionHistory
		if group.resolvedAt == 0 && (paired[0].resolvedAt != 0 || paired[1].resolvedAt != 0) {
			return errors.New("selection terminal event is missing its recorded winner")
		}
		if group.stopAt != 0 && group.cancelledAt == 0 && !group.closeCleanup {
			return errors.New("selection stop is missing its cancellation receipt")
		}
	}
	return nil
}
