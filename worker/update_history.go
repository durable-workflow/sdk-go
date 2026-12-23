package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"time"

	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/payload"
)

type acceptedWorkflowUpdate struct {
	ID        string          `json:"update_id"`
	CommandID string          `json:"workflow_command_id"`
	RunID     string          `json:"workflow_run_id"`
	Name      string          `json:"update_name"`
	Arguments json.RawMessage `json:"arguments"`
	sequence  int
	at        time.Time
}

type workflowUpdateOutcome struct {
	accepted   acceptedWorkflowUpdate
	appliedAt  int
	finishedAt int
	result     *json.RawMessage
	value      avro.Value
	failure    string
}

// projectWorkflowUpdates separates admitted inputs from committed applications.
// The Server can append an admission while a previous workflow turn is open.
func projectWorkflowUpdates(history []historyEvent, runID string) (map[string]*workflowUpdateOutcome, error) {
	var byID map[string]*workflowUpdateOutcome
	for _, event := range history {
		switch event.Kind {
		case "UpdateAccepted", "UpdateApplied", "UpdateCompleted":
		default:
			continue
		}
		var payload struct {
			acceptedWorkflowUpdate
			Result    *json.RawMessage `json:"result"`
			FailureID string           `json:"failure_id"`
		}
		if err := json.Unmarshal(event.Payload, &payload); err != nil {
			return nil, fmt.Errorf("decode %s at history sequence %d: %w", event.Kind, event.Sequence, err)
		}
		if payload.ID == "" || payload.CommandID == "" || payload.Name == "" || payload.RunID == "" ||
			(runID != "" && payload.RunID != runID) {
			return nil, errors.New("workflow update history is missing its run or command identity")
		}
		outcome := byID[payload.ID]
		if event.Kind == "UpdateAccepted" {
			if outcome != nil || len(payload.Arguments) == 0 {
				return nil, errors.New("invalid or duplicate workflow update admission")
			}
			accepted := payload.acceptedWorkflowUpdate
			accepted.sequence, accepted.at = event.Sequence, event.Recorded
			if byID == nil {
				byID = make(map[string]*workflowUpdateOutcome)
			}
			byID[accepted.ID] = &workflowUpdateOutcome{accepted: accepted}
			continue
		}
		if outcome == nil || outcome.accepted.RunID != payload.RunID ||
			outcome.accepted.Name != payload.Name || outcome.accepted.CommandID != payload.CommandID || outcome.finishedAt != 0 {
			return nil, errors.New("workflow update outcome does not match its pending admission")
		}
		if event.Kind == "UpdateApplied" {
			if outcome.appliedAt != 0 {
				return nil, errors.New("duplicate workflow update application")
			}
			outcome.appliedAt = event.Sequence
			continue
		}
		if (payload.Result == nil) == (payload.FailureID == "") ||
			(payload.Result != nil && outcome.appliedAt == 0) ||
			(payload.FailureID != "" && outcome.appliedAt != 0) {
			return nil, errors.New("workflow update completion has an inconsistent application or result")
		}
		outcome.finishedAt, outcome.result, outcome.failure = event.Sequence, payload.Result, payload.FailureID
	}
	return byID, nil
}

func bindWorkflowUpdates(ctx context.Context, history []historyEvent, steps []replayStep, runID, claimedID string, reader replayPayloadReader) (*acceptedWorkflowUpdate, error) {
	updates, err := projectWorkflowUpdates(history, runID)
	if err != nil {
		return nil, err
	}
	var completed []*workflowUpdateOutcome
	for _, update := range updates {
		if update.appliedAt != 0 {
			if update.finishedAt == 0 {
				return nil, errors.New("workflow update history ends inside an application")
			}
			completed = append(completed, update)
		}
	}
	sort.Slice(completed, func(i, j int) bool { return completed[i].appliedAt < completed[j].appliedAt })
	index := 0
	for _, update := range completed {
		var waitClosedAt int
		for index < len(steps) {
			var next int
			waitClosedAt, next = updateWaitSpan(steps, index)
			if waitClosedAt == 0 || waitClosedAt >= update.appliedAt {
				break
			}
			index = next
		}
		if index == len(steps) || steps[index].openedAt >= update.appliedAt ||
			(waitClosedAt != 0 && waitClosedAt <= update.finishedAt) {
			return nil, errors.New("workflow update application does not belong to an open durable wait")
		}
		step := &steps[index]
		if step.cancellation != nil && update.finishedAt >= step.cancellation.delivery {
			return nil, errors.New("workflow update application overlaps a recorded cancellation")
		}
		value, err := reader.readEnvelope(ctx, payload.UpdateResult, *update.result)
		if err != nil {
			return nil, &workflowHistoryDecodeError{
				event: "UpdateCompleted", sequence: update.finishedAt, reason: "payload_type_mismatch", cause: err,
			}
		}
		update.value = value
		step.updates = append(step.updates, update)
	}
	if claimedID == "" {
		return nil, nil
	}
	claimed := updates[claimedID]
	if claimed == nil || claimed.finishedAt != 0 || claimed.appliedAt != 0 {
		return nil, errors.New("workflow update claim does not identify a pending admission")
	}
	return &claimed.accepted, nil
}

// updateWaitSpan reports when the wait that starts at steps[index] closed,
// and where the next wait starts. An activity/timer group or selection is
// one wait: an update applied while any member is open belongs to the
// group's first member, which replay reaches before the group returns.
func updateWaitSpan(steps []replayStep, index int) (closedAt, next int) {
	step := &steps[index]
	if group := step.selectionHistory; group != nil && step.selection.index == 0 && !step.selection.reopen &&
		index+step.selection.size <= len(steps) {
		return group.resolvedAt, index + selectionSpan(steps, index)
	}
	if step.parallelBarrier.base != 0 {
		end := parallelTurnGroupEnd(steps, index)
		return barrierOutcome(steps[index:end]).sequence, end
	}
	closedAt = step.resolvedAt
	if step.signal != nil && step.signal.pendingApplication {
		// A live signal claim can make the wait runnable using the
		// receipt sequence. The wait stays open in committed history
		// until the Server records its application.
		closedAt = 0
	}
	if step.condition != nil && step.condition.signal != nil && !step.condition.signal.applied {
		// The same holds for a condition wait that a live signal
		// claim resolves: until Native records the application, an
		// update applied after the receipt still belongs to it.
		closedAt = 0
	}
	return closedAt, index + 1
}
