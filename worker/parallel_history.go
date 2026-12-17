package worker

import (
	"errors"
	"fmt"
	"math"
)

const parallelBatchLimit = 1000

type parallelGroupFrame struct {
	selectionMemberFields
	ID     string `json:"parallel_group_id,omitempty"`
	Kind   string `json:"parallel_group_kind,omitempty"`
	Base   int    `json:"parallel_group_base_sequence,omitempty"`
	Size   int    `json:"parallel_group_size,omitempty"`
	Index  *int   `json:"parallel_group_index,omitempty"`
	Mode   string `json:"parallel_group_mode,omitempty"`
	Policy string `json:"parallel_group_policy,omitempty"`
}

type parallelGroup struct {
	parallelGroupFrame
	Path []parallelGroupFrame `json:"parallel_group_path,omitempty"`
}

type parallelPosition struct {
	base  int
	size  int
	index int
}

type parallelBarrierMember struct {
	parallelPosition
	kind string
}

func (member parallelBarrierMember) wire() parallelGroup {
	return member.wireWithKind(member.kind,
		fmt.Sprintf("%s:%d:%d", parallelBarrierPrefix(member.kind), member.base, member.size))
}

// parallelBarrierPrefix names a group's ID by its kind: one kind of leaf,
// or "mixed" for activities and timers together (Server parallel-all-groups
// contract).
func parallelBarrierPrefix(kind string) string {
	switch kind {
	case "activity":
		return "parallel-activities"
	case "child":
		return "parallel-children"
	case "mixed":
		return "parallel-calls"
	}
	return "parallel-timers"
}

func (member parallelBarrierMember) belongsTo(group parallelBarrierMember) bool {
	return member.base == group.base && member.size == group.size && member.kind == group.kind
}

func (member parallelPosition) wireWithKind(kind, id string) parallelGroup {
	index := member.index
	frame := parallelGroupFrame{ID: id, Kind: kind, Base: member.base, Size: member.size, Index: &index}
	return parallelGroup{parallelGroupFrame: frame, Path: []parallelGroupFrame{frame}}
}

// barrier reads a leaf's group membership. kind is the leaf's own kind; the
// member takes its group's kind, which is "mixed" for a group of
// activities and timers.
func (group parallelGroup) barrier(sequence int, kind string) (parallelBarrierMember, error) {
	if group.Kind == "mixed" && (kind == "activity" || kind == "timer" || kind == "child") {
		kind = "mixed"
	}
	position, err := group.position(kind, parallelBarrierPrefix(kind))
	if err != nil || position.base == 0 {
		return parallelBarrierMember{}, err
	}
	if sequence != position.base+position.index {
		return parallelBarrierMember{}, errors.New("parallel member sequence does not match its authored position")
	}
	return parallelBarrierMember{parallelPosition: position, kind: kind}, nil
}

func (group parallelGroup) position(kind, prefix string) (parallelPosition, error) {
	top := group.parallelGroupFrame
	if top == (parallelGroupFrame{}) && group.Path == nil {
		return parallelPosition{}, nil
	}
	invalid := errors.New("workflow history has invalid or unsupported parallel group metadata")
	if len(group.Path) != 1 || top.Index == nil || group.Path[0].Index == nil ||
		top.Kind != kind || top.Base < 1 || top.Size < 1 || top.Size > parallelBatchLimit ||
		top.Base > math.MaxInt-top.Size ||
		*top.Index < 0 || *top.Index >= top.Size ||
		(top.Mode != "" && top.Mode != "all") || top.Policy != "" {
		return parallelPosition{}, invalid
	}
	member := parallelPosition{base: top.Base, size: top.Size, index: *top.Index}
	path := group.Path[0]
	if top.ID != fmt.Sprintf("%s:%d:%d", prefix, top.Base, top.Size) || path.ID != top.ID || path.Kind != top.Kind ||
		path.Base != top.Base || path.Size != top.Size || *path.Index != member.index ||
		(path.Mode != "" && path.Mode != "all") || path.Policy != "" {
		return parallelPosition{}, invalid
	}
	return member, nil
}

func acceptsNextSchedule(steps []replayStep, member parallelBarrierMember) bool {
	beginning := member.base == 0 || member.index == 0
	// A scope cancellation request is not a wait. An update handler can
	// record one while an earlier operation is still open.
	for len(steps) != 0 && steps[len(steps)-1].scopeStep != nil && steps[len(steps)-1].scopeStep.request {
		steps = steps[:len(steps)-1]
	}
	if len(steps) == 0 {
		return beginning
	}
	previous := steps[len(steps)-1]
	if previous.cancellation != nil && (previous.selectionHistory != nil || previous.parallelBarrier.base != 0) {
		// A cancellation delivered at the group settled it.
		return beginning && (previous.selectionHistory == nil || previous.selection.index == selectionSize-1) &&
			(previous.parallelBarrier.base == 0 || previous.parallelBarrier.index == previous.parallelBarrier.size-1)
	}
	if previous.selectionHistory != nil {
		return beginning && previous.selection.index == selectionSize-1 && previous.selectionHistory.resolvedAt != 0
	}
	group := previous.parallelBarrier
	if group.base == 0 {
		return beginning && !previous.resolved.IsZero()
	}
	if !beginning {
		return member.belongsTo(group) && member.index == group.index+1
	}
	if group.index != group.size-1 {
		return false
	}
	return barrierOutcome(steps[group.base-1:]).sequence != 0
}

type parallelBarrierOutcome struct {
	sequence int
	member   int
	failed   bool
}

// A barrier wakes on its first recorded activity failure or the last success.
func barrierOutcome(steps []replayStep) parallelBarrierOutcome {
	var last, failure parallelBarrierOutcome
	allResolved := true
	for index, step := range steps {
		if step.resolvedAt == 0 {
			allResolved = false
			continue
		}
		failed := step.activity != nil && step.activity.failure != nil || step.child != nil && step.child.failure != nil
		if failed && (failure.sequence == 0 || step.resolvedAt < failure.sequence) {
			failure = parallelBarrierOutcome{sequence: step.resolvedAt, member: index, failed: true}
		}
		if step.resolvedAt > last.sequence {
			last = parallelBarrierOutcome{sequence: step.resolvedAt, member: index}
		}
	}
	if failure.failed {
		return failure
	}
	if allResolved {
		return last
	}
	return parallelBarrierOutcome{}
}

// Native cancels outstanding activities as part of failing the whole run.
// That cleanup is retained history, not a command or a barrier outcome.
func recordBarrierCloseCleanup(event historyEvent, payload stepEvent, steps []replayStep) error {
	invalid := errors.New("activity close cleanup does not match a pending barrier sibling")
	if event.CommandID != "" || event.Recorded.IsZero() || payload.Index < 1 || payload.Index > len(steps) {
		return invalid
	}
	step := &steps[payload.Index-1]
	group := step.parallelBarrier
	member, err := payload.parallelGroup.barrier(payload.Index, "activity")
	if err != nil || group.base == 0 || member != group || len(steps)-group.base+1 < group.size ||
		step.activity == nil || step.activity.stop != nil || step.resolvedAt != 0 ||
		payload.ActivityID != step.id || payload.Activity != step.activity.name ||
		!barrierOutcome(steps[group.base-1:group.base-1+group.size]).failed {
		return invalid
	}
	attempt := step.activity.attempt
	if attempt == "" {
		attempt = step.activity.previousAttempt
	}
	if payload.AttemptID != attempt {
		return invalid
	}
	step.activity.stop = &activityStopHistory{eventID: event.ID, attemptID: attempt, recordedAt: event.Recorded}
	return nil
}
