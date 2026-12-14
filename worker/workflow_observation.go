package worker

import (
	"context"
	"encoding/json"
	"errors"
	"slices"

	"go.durable-workflow.com/sdk/payload"
	"go.durable-workflow.com/sdk/workflow"
)

// workflowObservation is the frozen history and clock carried by a read-only task.
type workflowObservation struct {
	workflowTurnProjection
	Run               string          `json:"run_id"`
	Workflow          string          `json:"workflow_type"`
	Codec             string          `json:"payload_codec"`
	WorkflowArguments json.RawMessage `json:"workflow_arguments"`
	History           []historyEvent  `json:"history_events"`
	LastSequence      int             `json:"last_history_sequence"`
	Clock             replayClock     `json:"replay_clock"`
}

func (r *Registration) observedWorkflow(task *workflowObservation) (registeredHandler[workflow.Context], error) {
	handler, registered := r.workflows[task.Workflow]
	if !registered {
		return handler, errors.New("workflow type is not registered")
	}
	if len(task.History) == 0 || task.History[len(task.History)-1].Sequence != task.LastSequence || !task.Clock.validFor(task.Run) {
		return handler, errors.New("observation requires a complete history snapshot and its replay clock")
	}
	return handler, nil
}

func (r *Registration) replayObservation(ctx context.Context, task *workflowObservation, workflowHandler registeredHandler[workflow.Context]) (workflow.ReadOnlyContext, error, bool) {
	reader := r.payloadReader()
	workflowArgs, err := reader.handlerArgument(ctx, payload.WorkflowInput, task.Codec, task.WorkflowArguments, workflowHandler.unitInput)
	if err != nil {
		return workflow.ReadOnlyContext{}, err, false
	}
	prefix := task.History
	if !task.Clock.matchesHistory(prefix) {
		return workflow.ReadOnlyContext{}, errors.New("history does not match its canonical replay clock"), false
	}
	prefix = withoutParentCloseRecords(prefix, func(event historyEvent) string { return event.Kind })
	var turns *replayTurnPlan
	var flags *replayBehaviorFlags
	tail := prefix[len(prefix)-1]
	flagSnapshot := r.flagReader && slices.ContainsFunc(prefix, func(event historyEvent) bool {
		return event.Kind == sdkBehaviorFlagActivation
	})
	// The Server projects turns onto any read-only task once the run has a
	// turn row and the registration reads flags, children, groups or staged
	// patches. Like claimReplayOptions, replay under a turn plan only when
	// the history needs one, and otherwise replay plain history (#334).
	childInputs := r.childTurnInputs && task.workflowTurnProjection.hasChildInputs(prefix, nil)
	parallelInputs := r.turnHistory && hasParallelWaits(prefix)
	needsTurnPlan := r.stagedPatches || childInputs || flagSnapshot || parallelInputs
	if (task.Turns != nil || task.Inputs != nil || flagSnapshot) && needsTurnPlan {
		if len(task.Turns) == 0 || task.Inputs == nil {
			return workflow.ReadOnlyContext{}, errors.New("observation requires a negotiated logical turn snapshot"), false
		}
		if err := r.checkRecordedStagedPatches(prefix); err != nil {
			return workflow.ReadOnlyContext{}, err, false
		}
		flags, err = task.workflowTurnProjection.snapshotBehaviorFlags(prefix, true)
		if err != nil {
			return workflow.ReadOnlyContext{}, err, false
		}
		turns = &replayTurnPlan{projection: task.workflowTurnProjection, readOnly: true}
	} else {
		switch prefix[len(prefix)-1].Kind {
		case "WorkflowCompleted", "WorkflowFailed", "WorkflowContinuedAsNew", "WorkflowTerminated", "WorkflowTimedOut", "WorkflowCancelled":
			prefix = prefix[:len(prefix)-1]
		}
	}
	if err := ctx.Err(); err != nil {
		return workflow.ReadOnlyContext{}, err, false
	}
	replay, abandoned := runWorkflowReplay(ctx, prefix, task.Clock.Start, workflowArgs, workflowHandler, replayOptions{
		offline: true, updateHandlers: r.updates[task.Workflow], runID: task.Run,
		signalHandlers: r.signals[task.Workflow],
		reader:         reader, turnPlan: turns, behaviorFlags: flags,
		observeContext: true,
		closingTask:    workflowClosingTask(tail.Kind, tail.TaskID),
	})
	return replay.observation, replay.err, abandoned
}
