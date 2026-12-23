package worker

import (
	"context"
	"errors"
	"fmt"
)

type parallelConditionMember parallelPosition

func (member parallelConditionMember) wire() parallelGroup {
	return parallelPosition(member).wireWithKind("condition", fmt.Sprintf("parallel-calls:%d:%d", member.base, member.size))
}

func (group parallelGroup) condition() (parallelConditionMember, error) {
	member, err := group.position("condition", "parallel-calls")
	return parallelConditionMember(member), err
}

// The recorded group positions stay fixed when Native replaces physical waits.
// Each position holds the command sequence of its latest wait.
type conditionGroupHistory struct {
	base, initial      int
	latest             []int
	waitIDs            map[string]struct{}
	stream             string
	signal, lastSignal *conditionSignal
	lastReopen         int
}

func (group *conditionGroupHistory) openStep(steps []replayStep) *replayStep {
	for _, index := range group.latest {
		if index != 0 && steps[index-1].resolved.IsZero() {
			return &steps[index-1]
		}
	}
	return nil
}

func (group *conditionGroupHistory) complete(steps []replayStep) bool {
	return group.initial == len(group.latest) && group.stream == "" && group.openStep(steps) == nil
}

func startGroupedCondition(steps []replayStep, member parallelConditionMember, current *conditionGroupHistory) (*conditionGroupHistory, error) {
	if current != nil && current.base == member.base {
		return current, nil
	}
	if member.index != 0 || member.base != len(steps)+1 ||
		(current != nil && !current.complete(steps)) ||
		(current == nil && !acceptsNextSchedule(steps, parallelBarrierMember{})) {
		return nil, errors.New("condition group does not start at its authored sequence")
	}
	return &conditionGroupHistory{
		base: member.base, latest: make([]int, member.size), waitIDs: make(map[string]struct{}), lastReopen: -1,
	}, nil
}

func (group *conditionGroupHistory) add(steps []replayStep, step replayStep) error {
	member := step.parallelCondition
	if member.size != len(group.latest) || step.condition.Occurrence == "" {
		return errors.New("grouped condition is missing its authored position or occurrence")
	}
	if _, exists := group.waitIDs[step.id]; exists {
		return errors.New("condition group reused a physical wait identity")
	}
	previous := group.latest[member.index]
	if previous == 0 {
		if member.index != group.initial || member.base+member.index != len(steps)+1 {
			return errors.New("condition group starts with an incomplete or reordered schedule")
		}
		for _, sequence := range group.latest[:group.initial] {
			sibling := steps[sequence-1]
			if sibling.condition.Occurrence == step.condition.Occurrence {
				return errors.New("condition group reused a sibling's occurrence identity")
			}
		}
		group.initial++
	} else {
		old := steps[previous-1]
		wait := old.condition
		next := step.condition
		if group.stream != "" || group.lastSignal == nil ||
			wait.signal != group.lastSignal || old.resolved.IsZero() || member.index <= group.lastReopen ||
			wait.Key != next.Key || wait.Revision != next.Revision ||
			wait.Occurrence != next.Occurrence || wait.Policy != next.Policy ||
			!sameConditionSeconds(wait.Budget, next.Budget) ||
			(wait.Policy == "" && !sameConditionSeconds(wait.Timeout, next.Timeout)) {
			return errors.New("condition reopen does not match the original group member")
		}
		group.lastReopen = member.index
	}
	group.waitIDs[step.id] = struct{}{}
	group.latest[member.index] = len(steps) + 1
	return nil
}

func (group *conditionGroupHistory) match(steps []replayStep, payload stepEvent) (*replayStep, error) {
	if payload.Index < 1 || payload.Index > len(steps) {
		return nil, errors.New("grouped condition event has no matching physical wait")
	}
	member, err := payload.parallelGroup.condition()
	if err != nil {
		return nil, err
	}
	step := &steps[payload.Index-1]
	if member.base != group.base || member.size != len(group.latest) || member != step.parallelCondition ||
		group.latest[member.index] != payload.Index {
		return nil, errors.New("grouped condition event does not match its authored sibling")
	}
	return step, nil
}

func (group *conditionGroupHistory) recordSignal(ctx context.Context, steps []replayStep, event historyEvent, payload stepEvent, pending map[string]*conditionSignal, reader replayPayloadReader) error {
	step := group.openStep(steps)
	if step == nil || group.initial != len(group.latest) {
		return errors.New("grouped condition input has no open sibling")
	}
	switch event.Kind {
	case "SignalReceived":
		return step.recordConditionSignal(ctx, event, payload, pending, reader)
	case "MessageCursorAdvanced":
		if group.stream != "" {
			return errors.New("grouped condition signal has an unfinished cursor advance")
		}
		if err := step.recordConditionSignal(ctx, event, payload, pending, reader); err != nil {
			return err
		}
		group.stream = step.condition.stream
		return nil
	case "SignalApplied":
		if group.stream == "" || group.signal != nil {
			return errors.New("grouped condition signal application has no unique cursor advance")
		}
		if err := step.recordConditionSignal(ctx, event, payload, pending, reader); err != nil {
			return err
		}
		group.signal = step.condition.signal
	case "ConditionWaitSatisfied":
		var err error
		step, err = group.match(steps, payload)
		if err != nil {
			return err
		}
		if group.stream == "" || payload.InputReceiptSequence != 0 {
			return errors.New("grouped condition satisfaction has no shared signal cursor")
		}
		step.condition.stream, step.condition.signal = group.stream, group.signal
		if err := step.recordConditionSignal(ctx, event, payload, pending, reader); err != nil {
			return err
		}
		group.signal = step.condition.signal
		if group.openStep(steps) == nil {
			group.lastSignal, group.lastReopen = group.signal, -1
			group.signal, group.stream = nil, ""
		}
	}
	return nil
}

func (group *conditionGroupHistory) bindSignal(steps []replayStep, claim *claimedSignal, pending map[string]*conditionSignal) error {
	if group.openStep(steps) == nil {
		return errors.New("grouped condition claim has no open sibling")
	}
	for _, index := range group.latest {
		step := &steps[index-1]
		if step.resolved.IsZero() {
			if err := step.acceptConditionSignal(claim, pending, true); err != nil {
				return err
			}
		}
	}
	return nil
}

// endWithSignal ends the open members with the group's applied signal. The
// workflow went on after the group, so that signal met every condition. A step
// that the task recorded while it ran can stand before their own records.
func (group *conditionGroupHistory) endWithSignal(steps []replayStep) {
	if group.signal == nil {
		return
	}
	for _, index := range group.latest {
		if step := &steps[index-1]; step.resolved.IsZero() {
			step.condition.stream, step.condition.signal = group.stream, group.signal
			step.resolved, step.resolvedAt = group.signal.at, group.signal.application
		}
	}
	group.lastSignal, group.lastReopen = group.signal, -1
	group.signal, group.stream = nil, ""
}
