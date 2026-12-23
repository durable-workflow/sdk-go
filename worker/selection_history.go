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

// selectionSize is the number of members in a selection. A child group
// member spans one command sequence per child.
const selectionSize = 2

type selectionMemberFields struct {
	Key   *json.RawMessage `json:"selection_member_key,omitempty"`
	Index *int             `json:"selection_member_index,omitempty"`
	Base  int              `json:"selection_member_base_sequence,omitempty"`
	Size  int              `json:"selection_member_size,omitempty"`
	Kind  string           `json:"selection_member_kind,omitempty"`
}

// selectionMember is one command sequence of a selection.
type selectionMember struct {
	base int
	// size is the selection's width in command sequences.
	size int
	// index is the sequence's offset in the selection.
	index int
	// member is the logical member, 0 or 1, and memberBase and memberSize
	// the sequences it spans: more than one for a child group.
	member     int
	memberBase int
	memberSize int
	key        string
	// kind is the member's kind: activity, timer, child, signal, condition
	// or group.
	kind string
	// group is the selection's kind: signal for two signals, else mixed.
	group string
	// reopen marks a later physical wait of a condition member after a
	// false wake. Its frame names the member's original position.
	reopen bool
}

// selectionPair reports whether two member kinds form a selection Native
// admits, and that selection's group kind. It includes the pairs Native
// 3.67.0 added (see selectionPairAdded).
func selectionPair(first, second string) (string, bool) {
	switch first + "+" + second {
	case "activity+timer", "timer+activity", "child+signal", "signal+child",
		"child+condition", "condition+child", "group+condition", "condition+group",
		"group+signal", "signal+group",
		"child+timer", "timer+child", "group+timer", "timer+group", "timer+condition", "condition+timer":
		return "mixed", true
	case "signal+signal":
		return "signal", true
	}
	return "", false
}

// selectionPairAdded reports a pair that a Server admits only when its
// server_capabilities.selection_member_pairs lists it (Server #1808, Native
// 3.67.0). A Server without the list admits only the original six.
func selectionPairAdded(first, second string) bool {
	switch first + "+" + second {
	case "child+timer", "timer+child", "group+timer", "timer+group", "timer+condition", "condition+timer":
		return true
	}
	return false
}

// selectionMemberKinds are the kinds a selection_member_pairs entry names.
var selectionMemberKinds = []string{"activity", "child", "group", "timer", "signal", "condition"}

// selectionPairs is a Server's selection_member_pairs: each listed pair, in
// both orders. A nil set stands for a Server without the list.
type selectionPairs map[string]bool

// readSelectionPairs reads selection_member_pairs. An absent or null list
// is nil. A malformed list admits no pair.
func readSelectionPairs(raw json.RawMessage) selectionPairs {
	if len(raw) == 0 || string(raw) == "null" {
		return nil
	}
	pairs := selectionPairs{}
	var listed [][]string
	if json.Unmarshal(raw, &listed) != nil {
		return pairs
	}
	for _, pair := range listed {
		if len(pair) != 2 {
			continue
		}
		if _, known := selectionPair(pair[0], pair[1]); known {
			pairs[pair[0]+"+"+pair[1]], pairs[pair[1]+"+"+pair[0]] = true, true
		}
	}
	return pairs
}

// lists reports whether the Server admits the pair, in either order.
func (pairs selectionPairs) lists(first, second string) bool {
	if pairs == nil {
		_, admitted := selectionPair(first, second)
		return admitted && !selectionPairAdded(first, second)
	}
	return pairs[first+"+"+second]
}

// intersect keeps the pairs that both lists admit. A registration reads the
// list from discovery and from its registration reply.
func (pairs selectionPairs) intersect(other selectionPairs) selectionPairs {
	if pairs == nil && other == nil {
		return nil
	}
	result := selectionPairs{}
	for _, first := range selectionMemberKinds {
		for _, second := range selectionMemberKinds {
			if pairs.lists(first, second) && other.lists(first, second) {
				result[first+"+"+second] = true
			}
		}
	}
	return result
}

func (member selectionMember) id() string {
	return fmt.Sprintf("select-calls:%d:%d", member.base, member.size)
}

// position is the member's authored command sequence.
func (member selectionMember) position() int {
	return member.base + member.index
}

// sameMember reports whether two sequences belong to one logical member.
func (member selectionMember) sameMember(other selectionMember) bool {
	return member.base == other.base && member.size == other.size && member.member == other.member &&
		member.memberBase == other.memberBase && member.memberSize == other.memberSize &&
		member.key == other.key && member.kind == other.kind && member.group == other.group
}

func (member selectionMember) frame() parallelGroupFrame {
	index, logical := member.index, member.member
	key := json.RawMessage(member.key)
	return parallelGroupFrame{
		ID: member.id(), Kind: member.group, Mode: "select", Base: member.base, Size: member.size, Index: &index,
		selectionMemberFields: selectionMemberFields{
			Key: &key, Index: &logical, Base: member.memberBase, Size: member.memberSize, Kind: member.kind,
		},
	}
}

// childFrame is a group child's frame in its child-only barrier.
func (member selectionMember) childFrame() parallelGroupFrame {
	index := member.position() - member.memberBase
	return parallelGroupFrame{
		ID:   fmt.Sprintf("%s:%d:%d", parallelBarrierPrefix("child"), member.memberBase, member.memberSize),
		Kind: "child", Base: member.memberBase, Size: member.memberSize, Index: &index,
	}
}

// wire is the member's command metadata. A group child's top-level fields
// repeat its barrier frame, inside the selection frame (Server
// parallel-all-groups contract).
func (member selectionMember) wire() parallelGroup {
	outer := member.frame()
	if member.kind != "group" {
		return parallelGroup{parallelGroupFrame: outer, Path: []parallelGroupFrame{outer}}
	}
	inner := member.childFrame()
	return parallelGroup{parallelGroupFrame: inner, Path: []parallelGroupFrame{outer, inner}}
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

// selection reads a command's selection metadata. kind is the command's own
// kind. A condition whose sequence follows its authored position is a
// reopened wait.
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
	known := kind == "activity" || kind == "timer" || kind == "child" || kind == "signal" || kind == "condition"
	if len(group.Path) == 0 || !known {
		return selectionMember{}, invalid
	}
	outer := group.Path[0]
	fields := outer.selectionMemberFields
	if outer.Index == nil || fields.Index == nil {
		return selectionMember{}, invalid
	}
	member := selectionMember{
		base: outer.Base, size: outer.Size, index: *outer.Index, member: *fields.Index,
		memberBase: fields.Base, memberSize: fields.Size, key: selectionKey(fields.Key), kind: fields.Kind, group: outer.Kind,
	}
	if member.base < 1 || member.size < selectionSize || member.size > parallelBatchLimit || member.base > math.MaxInt-member.size ||
		member.index < 0 || member.index >= member.size || (member.member != 0 && member.member != 1) ||
		member.memberBase < member.base || member.memberSize < 1 || member.memberBase+member.memberSize > member.base+member.size ||
		member.position() < member.memberBase || member.position() >= member.memberBase+member.memberSize ||
		(member.group != "mixed" && (member.group != "signal" || kind != "signal")) || member.key == "" {
		return selectionMember{}, invalid
	}
	if (member.kind == "group" && kind != "child") || (member.kind != "group" && (member.kind != kind || member.memberSize != 1)) {
		return selectionMember{}, invalid
	}
	member.reopen = kind == "condition" && sequence > member.position()
	if (sequence != member.position() && !member.reopen) || !member.matchesFrame(outer) {
		return selectionMember{}, invalid
	}
	if member.kind == "group" {
		inner := member.childFrame()
		if len(group.Path) != 2 || !sameFrame(group.Path[1], inner) || !sameFrame(top, inner) {
			return selectionMember{}, invalid
		}
		return member, nil
	}
	if len(group.Path) != 1 || !member.matchesFrame(top) {
		return selectionMember{}, invalid
	}
	return member, nil
}

func (member selectionMember) matchesFrame(frame parallelGroupFrame) bool {
	return frame.ID == member.id() && frame.Kind == member.group && frame.Mode == "select" && frame.Policy == "" &&
		frame.Base == member.base && frame.Size == member.size && frame.Index != nil && *frame.Index == member.index &&
		frame.selectionMemberFields.Index != nil && *frame.selectionMemberFields.Index == member.member &&
		frame.selectionMemberFields.Size == member.memberSize && frame.selectionMemberFields.Base == member.memberBase &&
		frame.selectionMemberFields.Kind == member.kind && selectionKey(frame.Key) == member.key
}

// sameFrame compares a recorded frame without selection fields to an
// expected one.
func sameFrame(recorded, expected parallelGroupFrame) bool {
	fields := recorded.selectionMemberFields
	return recorded.ID == expected.ID && recorded.Kind == expected.Kind && recorded.Mode == expected.Mode &&
		recorded.Policy == expected.Policy && recorded.Base == expected.Base && recorded.Size == expected.Size &&
		recorded.Index != nil && expected.Index != nil && *recorded.Index == *expected.Index &&
		fields.Key == nil && fields.Index == nil && fields.Base == 0 && fields.Size == 0 && fields.Kind == ""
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
	return receipt.matchesMember(step.selection, step.selectionIdentity())
}

func (receipt selectionReceipt) matchesMember(member selectionMember, identity string) bool {
	return member.base != 0 && receipt.SelectionGroupID == member.id() && receipt.SelectionIndex != nil &&
		*receipt.SelectionIndex == member.member && receipt.SelectionBase == member.memberBase &&
		receipt.SelectionSize == member.memberSize && receipt.SelectionKind == member.kind &&
		selectionKey(receipt.SelectionKey) == member.key && receipt.SelectionIdentity == identity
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
	index := member.member
	key := json.RawMessage(member.key)
	return &selectionReceipt{
		SelectionGroupID: member.id(), SelectionKey: &key, SelectionIndex: &index, SelectionBase: member.memberBase,
		SelectionSize: member.memberSize, SelectionKind: member.kind, SelectionIdentity: identity,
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
	// winner is the winning logical member and terminal the history index
	// of the step whose terminal event won: a group's deciding child, or a
	// condition's physical wait.
	winner       int
	terminal     int
	resolvedAt   int
	stopAt       int
	cancelledAt  int
	closeCleanup bool
	applied      bool
	cancelTurn   int
	cancelCursor int
	consumed     bool
	// claimed says that the task's signal decides the selection, and that the
	// task has recorded a step after it. The Server records the winner when
	// the task completes.
	claimed bool
	// condition is the history index of a condition member's latest
	// physical wait, and reopens counts its reopened waits.
	condition int
	reopens   int
}

// selectionSteps returns the steps a selection authored at base opened
// together, one per command sequence, and whether they form a selection
// Native admits.
func selectionSteps(steps []replayStep, base int) ([]replayStep, bool) {
	if base < 1 || base > len(steps) {
		return nil, false
	}
	first := steps[base-1].selection
	size := first.size
	if size < selectionSize || len(steps)-base+1 < size {
		return nil, false
	}
	block := steps[base-1 : base-1+size]
	last := block[size-1].selection
	history := block[0].selectionHistory
	group, admitted := selectionPair(first.kind, last.kind)
	if history == nil || !admitted || first.group != group || first.member != 0 || last.member != 1 ||
		first.key == last.key || first.memberBase != base || last.memberBase+last.memberSize != base+size {
		return block, false
	}
	for index, step := range block {
		member := step.selection
		owner := first
		if member.member == 1 {
			owner = last
		}
		if step.selectionHistory != history || member.reopen || member.index != index || !member.sameMember(owner) {
			return block, false
		}
	}
	return block, true
}

// selectionSpan is the number of steps from the start of a selection: its
// command block and a condition member's reopened waits.
func selectionSpan(steps []replayStep, first int) int {
	end := first + steps[first].selection.size
	for end < len(steps) && steps[end].selectionHistory == steps[first].selectionHistory && steps[end].selection.reopen {
		end++
	}
	return end - first
}

// selectionMemberSteps returns the history indexes of a logical member's
// steps: its command block positions, then any reopened waits.
func selectionMemberSteps(steps []replayStep, history *selectionHistory, base, member int) []int {
	var indexes []int
	for index := base - 1; index < len(steps); index++ {
		if steps[index].selectionHistory == history && steps[index].selection.member == member {
			indexes = append(indexes, index)
		}
	}
	return indexes
}

func recordSelectionWinner(history []historyEvent, event historyEvent, steps []replayStep) error {
	invalid := errors.New("selection winner does not reference its first physical terminal event")
	var winner selectionWinner
	if json.Unmarshal(event.Payload, &winner) != nil || winner.SelectionIndex == nil ||
		*winner.SelectionIndex < 0 || *winner.SelectionIndex >= selectionSize {
		return invalid
	}
	block, complete := selectionSteps(steps, winner.GroupBase)
	if !complete || winner.GroupSize != len(block) {
		return invalid
	}
	group := block[0].selectionHistory
	index := *winner.SelectionIndex
	terminalAt := event.Sequence - 1
	var member selectionMember
	selected := -1
	for _, position := range selectionMemberSteps(steps, group, winner.GroupBase, index) {
		if !steps[position].selection.reopen {
			member = steps[position].selection
		}
		if steps[position].resolvedAt == terminalAt {
			selected = position
		}
	}
	if group.resolvedAt != 0 || selected < 0 || terminalAt < 1 {
		return invalid
	}
	identity := steps[selected].selectionIdentity()
	switch member.kind {
	case "group":
		identity = fmt.Sprintf("group:%d:%d", member.memberBase, member.memberSize)
	case "condition":
		// A reopened condition keeps its original wait's identity.
		identity = steps[member.position()-1].id
	}
	if !winner.selectionReceipt.matchesMember(member, identity) {
		return invalid
	}
	if member.memberSize == 1 && member.kind != "condition" {
		other := block[0]
		if index == 0 {
			other = block[len(block)-1]
		}
		if other.selection.kind != "condition" && other.selection.kind != "group" &&
			other.resolvedAt != 0 && other.resolvedAt < terminalAt {
			return invalid
		}
	}
	terminal := history[terminalAt-1]
	outcome := "completed"
	switch terminal.Kind {
	case "ActivityFailed", "ActivityTimedOut", "ChildRunFailed", "ChildRunCancelled", "ChildRunTerminated":
		outcome = "failed"
	}
	if terminal.ID == "" || winner.EventID != terminal.ID || winner.EventType != terminal.Kind ||
		winner.Outcome != outcome {
		return invalid
	}
	if member.kind == "group" && outcome == "completed" {
		// A group wins when its last child completes.
		for _, position := range selectionMemberSteps(steps, group, winner.GroupBase, index) {
			child := steps[position].child
			if child == nil || steps[position].resolvedAt == 0 || child.failure != nil {
				return invalid
			}
		}
	}
	group.winner, group.terminal, group.resolvedAt = index, selected, event.Sequence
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
	if err != nil || !complete || member != step.selection || (group.stopAt != 0 && group.winner != member.member) {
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
	return group != nil && group.resolvedAt != 0 && group.winner != step.selection.member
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
		group.winner == step.selection.member || step.resolvedAt != 0 || event.CommandID != "" ||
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
	case "WorkflowCompleted", "WorkflowFailed", "WorkflowContinuedAsNew", "WorkflowTimedOut":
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
	if group.resolvedAt == 0 || group.winner == step.selection.member || group.cancelledAt != 0 || group.closeCleanup ||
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
		return &selectionHistory{}, member.member == 0 && member.memberBase == member.base &&
			acceptsNextSchedule(steps, parallelBarrierMember{})
	}
	if len(steps) == 0 {
		return nil, false
	}
	previous := steps[len(steps)-1]
	last := previous.selection
	if previous.selectionHistory == nil || last.reopen || last.base != member.base || last.size != member.size ||
		last.group != member.group || last.index+1 != member.index {
		return nil, false
	}
	if last.member == member.member {
		return previous.selectionHistory, last.sameMember(member)
	}
	group, admitted := selectionPair(last.kind, member.kind)
	return previous.selectionHistory, admitted && group == member.group && last.member == 0 && member.member == 1 &&
		last.key != member.key && member.memberBase == member.position() && member.memberBase+member.memberSize == member.base+member.size
}

// reopenSelectionCondition binds a condition member's reopened wait. Native
// records it in the task that recorded the false wake, with the frame of the
// member's original position.
func reopenSelectionCondition(steps []replayStep, member selectionMember, step *replayStep) error {
	invalid := errors.New("reopened selection condition does not follow a false wake of its member")
	block, complete := selectionSteps(steps, member.base)
	if !complete || step.condition == nil {
		return invalid
	}
	original := block[member.index]
	group := original.selectionHistory
	if !original.selection.sameMember(member) || original.selection.kind != "condition" || group.resolvedAt != 0 || group.condition == 0 {
		return invalid
	}
	previous := steps[group.condition-1]
	wait, next := previous.condition, step.condition
	if previous.resolved.IsZero() || wait.fired || wait.signal == nil || !wait.reopened ||
		wait.Key != next.Key || wait.Revision != next.Revision || wait.Occurrence == "" || wait.Occurrence != next.Occurrence ||
		wait.Policy != next.Policy || !sameConditionSeconds(wait.Budget, next.Budget) ||
		(wait.Policy == "" && !sameConditionSeconds(wait.Timeout, next.Timeout)) {
		return invalid
	}
	step.selection, step.selectionHistory = member, group
	group.condition = len(steps) + 1
	group.reopens++
	return nil
}

func checkSelectionHistory(steps []replayStep) error {
	for _, step := range steps {
		if step.selection.index != 0 || step.selection.reopen || step.selectionHistory == nil {
			continue
		}
		block, complete := selectionSteps(steps, step.selection.base)
		if !complete {
			return errors.New("workflow history ends inside a selection schedule")
		}
		group := step.selectionHistory
		for _, member := range block {
			// A group child or a condition's false wake can resolve without
			// winning.
			single := member.selection.kind != "group" && member.selection.kind != "condition"
			if group.resolvedAt == 0 && !group.claimed && single && member.resolvedAt != 0 {
				return errors.New("selection terminal event is missing its recorded winner")
			}
		}
		if group.stopAt != 0 && group.cancelledAt == 0 && !group.closeCleanup {
			return errors.New("selection stop is missing its cancellation receipt")
		}
	}
	return nil
}
