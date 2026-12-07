package worker

import (
	"errors"
	"fmt"
)

const parallelBatchLimit = 1000

type parallelGroupFrame struct {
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

type parallelTimerMember struct {
	base  int
	size  int
	index int
}

func (member parallelTimerMember) id() string {
	return fmt.Sprintf("parallel-timers:%d:%d", member.base, member.size)
}

func (member parallelTimerMember) wire() parallelGroup {
	index := member.index
	frame := parallelGroupFrame{ID: member.id(), Kind: "timer", Base: member.base, Size: member.size, Index: &index}
	return parallelGroup{parallelGroupFrame: frame, Path: []parallelGroupFrame{frame}}
}

func (group parallelGroup) timer(sequence int) (parallelTimerMember, error) {
	top := group.parallelGroupFrame
	if top == (parallelGroupFrame{}) && group.Path == nil {
		return parallelTimerMember{}, nil
	}
	invalid := errors.New("workflow history has invalid or unsupported parallel timer metadata")
	if len(group.Path) != 1 || top.Index == nil || group.Path[0].Index == nil ||
		top.Kind != "timer" || top.Base < 1 || top.Size < 1 || top.Size > parallelBatchLimit ||
		*top.Index < 0 || *top.Index >= top.Size || sequence-top.Base != *top.Index ||
		(top.Mode != "" && top.Mode != "all") || top.Policy != "" {
		return parallelTimerMember{}, invalid
	}
	member := parallelTimerMember{base: top.Base, size: top.Size, index: *top.Index}
	path := group.Path[0]
	if top.ID != member.id() || path.ID != top.ID || path.Kind != top.Kind ||
		path.Base != top.Base || path.Size != top.Size || *path.Index != member.index ||
		(path.Mode != "" && path.Mode != "all") || path.Policy != "" {
		return parallelTimerMember{}, invalid
	}
	return member, nil
}

func acceptsNextSchedule(steps []replayStep, member parallelTimerMember) bool {
	beginning := member.base == 0 || member.index == 0
	if len(steps) == 0 {
		return beginning
	}
	previous := steps[len(steps)-1]
	group := previous.parallelTimer
	if group.base == 0 {
		return beginning && !previous.resolved.IsZero()
	}
	if !beginning {
		return member.base == group.base && member.size == group.size && member.index == group.index+1
	}
	if group.index != group.size-1 {
		return false
	}
	for i := group.base - 1; i < len(steps); i++ {
		if steps[i].resolved.IsZero() {
			return false
		}
	}
	return true
}
