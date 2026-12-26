package worker

import (
	"encoding/json"
	"errors"
	"strings"
	"time"
)

type childCancellationEvent struct {
	Policy         string    `json:"policy"`
	ParentRequest  string    `json:"parent_request_id"`
	RootRequest    string    `json:"root_request_id"`
	Deadline       time.Time `json:"cleanup_deadline_at"`
	ChildInstance  string    `json:"child_workflow_instance_id"`
	ChildRun       string    `json:"child_workflow_run_id"`
	ChildRequest   string    `json:"child_request_id"`
	ChildRoot      string    `json:"child_root_request_id"`
	ChildDeadline  time.Time `json:"child_cleanup_deadline_at"`
	RequestOutcome string    `json:"request_outcome"`
	ChildStatus    string    `json:"child_status"`
	TerminalID     string    `json:"child_terminal_history_event_id"`
	TerminalKind   string    `json:"child_terminal_event_type"`
}

func recordChildCancellation(event historyEvent, operation int, steps []replayStep, cancel *cancellationReplay) error {
	if cancel == nil || operation < 1 || operation > len(steps) || steps[operation-1].lastOfItsWait(operation) != len(steps) ||
		event.Sequence <= cancel.request || event.CommandID != cancel.cause.RequestID || event.ID == "" || event.Recorded.IsZero() ||
		(cancel.delivery != 0 && (!cancel.covers(operation) && (cancel.Kind != "child" || operation != cancel.Operation) ||
			event.Sequence >= cancel.delivery || event.Recorded.After(cancel.at))) {
		return errors.New("child cancellation event is outside its recorded request")
	}
	step := &steps[operation-1]
	marker, err := step.childCancellation(event)
	if err != nil {
		return err
	}
	if marker.ParentRequest != cancel.cause.RequestID || cancel.rootID == "" || marker.RootRequest != cancel.rootID ||
		!marker.Deadline.Equal(cancel.cause.CleanupDeadline) {
		return errors.New("child cancellation event does not match its recorded call")
	}
	return step.recordChildStop(event, marker, cancel.request)
}

// lastOfItsWait is the sequence of the last member of the group or race that
// the operation belongs to, or the operation itself.
func (step replayStep) lastOfItsWait(operation int) int {
	if group := step.parallelBarrier; group.base != 0 {
		return group.base + group.size - 1
	}
	if step.selectionHistory != nil {
		return step.selection.base + step.selection.size - 1
	}
	return operation
}

// childCancellation reads the cancellation of the step's active child.
func (step replayStep) childCancellation(event historyEvent) (childCancellationEvent, error) {
	var marker childCancellationEvent
	child := step.child
	if child == nil || child.identity.RunNumber == 0 {
		return marker, errors.New("child cancellation event has no active child")
	}
	if _, err := decodeHistoryJSON(event.Payload); err != nil {
		return marker, err
	}
	if err := json.Unmarshal(event.Payload, &marker); err != nil ||
		marker.Policy != child.identity.Cancellation || (marker.Policy != "try_cancel" && marker.Policy != "wait_cancellation_completed") ||
		marker.ChildInstance != child.identity.InstanceID || marker.ChildRun != child.identity.ChildRunID {
		return marker, errors.New("child cancellation event does not match its recorded call")
	}
	return marker, nil
}

// recordChildStop keeps the request to an open child, or that the child has
// ended after the request, which history has at the given sequence.
func (step *replayStep) recordChildStop(event historyEvent, marker childCancellationEvent, request int) error {
	child := step.child
	if event.Kind == "ChildCancellationRequested" {
		if child.requestedStop != nil || child.terminalKind != "" || marker.RequestOutcome == "" ||
			(marker.RequestOutcome == "accepted" && (marker.ChildRequest == "" || marker.ChildRoot != marker.RootRequest ||
				!marker.ChildDeadline.Equal(marker.Deadline))) {
			return errors.New("child cancellation request does not match an open child")
		}
		child.requestedStop = &marker
		return nil
	}
	terminal := strings.TrimPrefix(child.terminalKind, "ChildRun")
	if child.resolvedStop || step.resolvedAt <= request || marker.TerminalID == "" ||
		marker.TerminalKind != "Workflow"+terminal || marker.ChildStatus != strings.ToLower(terminal) {
		return errors.New("child cancellation resolution does not match its recorded terminal outcome")
	}
	if request := child.requestedStop; request != nil && request.RequestOutcome == "accepted" &&
		(marker.ChildRequest != request.ChildRequest || marker.ChildRoot != request.ChildRoot ||
			!marker.ChildDeadline.Equal(request.ChildDeadline)) {
		return errors.New("child cancellation resolution does not match the accepted child request")
	}
	child.resolvedStop = true
	return nil
}

func (step replayStep) validateChildCancellation() error {
	child := step.child
	switch childPolicy(child.identity.Cancellation) {
	case "abandon":
		return nil
	case "try_cancel", "wait_cancellation_completed":
		// The wait for a child ends at its limit, also if the child is still open.
		if child.resolvedStop || (child.requestedStop != nil && child.terminalKind == "") {
			return nil
		}
	}
	return errors.New("workflow cancellation lacks the required child request or resolution")
}
