package worker

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/internal/workflowcontext"
	payloadcodec "go.durable-workflow.com/sdk/payload"
)

type stepEvent struct {
	workflowPatchMarker
	parallelGroup
	ConditionClock json.RawMessage `json:"condition_wait_resolution_clock"`

	signalPayload
	conditionFields
	childHistory
	ConditionID          string          `json:"condition_wait_id"`
	ConditionClockPolicy string          `json:"condition_wait_resolution_clock_policy"`
	ConditionInputOrder  string          `json:"condition_wait_input_order"`
	ConditionReopened    bool            `json:"condition_wait_reopened"`
	ConditionSignalID    string          `json:"workflow_signal_id"`
	InputReceiptSequence int             `json:"input_receipt_sequence"`
	UpdateID             string          `json:"update_id"`
	GroupInputRequired   bool            `json:"grouped_workflow_turn_inputs_required"`
	TimerKind            string          `json:"timer_kind"`
	FireAt               time.Time       `json:"fire_at"`
	Index                int             `json:"sequence"`
	TimerID              string          `json:"timer_id"`
	Delay                int64           `json:"delay_seconds"`
	ActivityID           string          `json:"activity_execution_id"`
	Activity             string          `json:"activity_type"`
	AttemptID            string          `json:"activity_attempt_id"`
	LocalActivity        bool            `json:"local_activity"`
	ExecutionMode        string          `json:"execution_mode"`
	Result               json.RawMessage `json:"result"`
	FailureID            string          `json:"failure_id"`
	FailureReason        string          `json:"failure_reason"`
	ExceptionType        string          `json:"exception_type"`
	ExceptionClass       string          `json:"exception_class"`
	Message              string          `json:"message"`
	NonRetryable         bool            `json:"non_retryable"`
	TimeoutKind          string          `json:"timeout_kind"`
	CancellationReason   string          `json:"cancellation_reason"`
	Exception            struct {
		Details json.RawMessage `json:"details"`
		Causes  json.RawMessage `json:"causes"`
	} `json:"exception"`
	Execution        activitySchedule `json:"activity"`
	ReusedFromRunID  string           `json:"reused_from_run_id"`
	ReusedRecordedAt time.Time        `json:"reused_recorded_at"`
	// GroupCancellation names the first failure of the cancel_remaining
	// group that cancelled this member.
	GroupCancellation groupCancellationCause `json:"parallel_group_cancellation"`
}

type workflowHistoryDecodeError struct {
	event    string
	sequence int
	reason   string
	// value names what was read, such as a signal and the Go type it should fit.
	value string
	cause error
}

func (err *workflowHistoryDecodeError) Error() string {
	if err.value != "" {
		return fmt.Sprintf("decode %s of %s at history sequence %d: %v", err.value, err.event, err.sequence, err.cause)
	}
	return fmt.Sprintf("decode %s payload at history sequence %d: %v", err.event, err.sequence, err.cause)
}

// place describes the failure without the decoder's text.
func (err *workflowHistoryDecodeError) place() string {
	value := err.value
	if value == "" {
		value = "its payload"
	}
	return fmt.Sprintf("%s at history sequence %d: %s can't be read. Send values of the type that the workflow expects; "+
		"for this run, change the workflow to accept the recorded value", err.event, err.sequence, value)
}

func signalValue(name string, destination any) string {
	return fmt.Sprintf("signal %q as %s", name, strings.TrimPrefix(fmt.Sprintf("%T", destination), "*"))
}

func (err *workflowHistoryDecodeError) Unwrap() error {
	return err.cause
}

// collectWorkflowSteps projects authored commands and their physical waits from canonical history.
func collectWorkflowSteps(ctx context.Context, history []historyEvent, options replayOptions) ([]replayStep, error) {
	recorded, err := collectWorkflowHistory(ctx, history, options)
	return recorded.steps, err
}

// recordedWorkflowHistory is the replay projection of a run's history: its
// authored commands and the signals Native applied while no wait could take
// them.
type recordedWorkflowHistory struct {
	steps      []replayStep
	deliveries []*signalDelivery
	scopes     *scopeHistory
}

func collectWorkflowHistory(ctx context.Context, history []historyEvent, options replayOptions) (recordedWorkflowHistory, error) {
	scopes, err := readScopeHistory(history, options.runID)
	if err != nil {
		return recordedWorkflowHistory{}, err
	}
	options.scopeHistory = scopes
	steps, deliveries, err := collectHistory(ctx, history, options)
	if err != nil {
		return recordedWorkflowHistory{}, err
	}
	return recordedWorkflowHistory{steps: steps, deliveries: deliveries, scopes: scopes}, nil
}

func collectHistory(ctx context.Context, history []historyEvent, options replayOptions) ([]replayStep, []*signalDelivery, error) {
	start, err := workflowStartLength(history)
	if err != nil {
		return nil, nil, err
	}
	redrive, err := readRedriveStart(history[start-1])
	if err != nil {
		return nil, nil, err
	}
	var steps []replayStep
	var deliveries []*signalDelivery
	deliveryCursor := 0
	var timerCancelled bool
	groupTimers := make(map[int]bool)
	conditionSignals := make(map[string]*conditionSignal)
	var buffered []bufferedSignal
	var conditionGroup *conditionGroupHistory
	var groupInputRequired bool
	var embeddedUpdateAdmissions map[string]int
	closeCleanup := runCloseCleanupStart(history, options.closingTask)
	barrierCleanup := closeCleanup
	if options.closedFailure {
		// Older failed exports can lack a terminal task identity.
		legacyCleanup := len(history)
		for legacyCleanup > start && history[legacyCleanup-1].Kind == "ActivityCancelled" {
			legacyCleanup--
		}
		barrierCleanup = min(barrierCleanup, legacyCleanup)
	}
	flagPositions := make(map[int]struct{})
	if flags := options.behaviorFlags; flags != nil {
		for _, activation := range flags.activations {
			flagPositions[activation.effectiveHistoryFrom] = struct{}{}
		}
	}
	// Scope cancellation requests that an update handler recorded while an
	// operation was open. They join the steps after that operation's events.
	var heldRequests []replayStep
	for i, event := range history {
		if event.Sequence != i+1 {
			return nil, nil, errors.New("workflow history sequence is incomplete or reordered")
		}
	}
	// A step that the task recorded while it ran can have recorded the
	// claimed signal with it.
	claimed := options.signal == nil || signalRecorded(history, options.signal.ID)
	order := newReplayOrder(history, start)
	for order.more() {
		i := order.next()
		event := history[i]
		var payload stepEvent
		if err := json.Unmarshal(event.Payload, &payload); err != nil {
			return nil, nil, errors.New("invalid workflow history payload")
		}
		if payload.ReusedFromRunID != "" || !payload.ReusedRecordedAt.IsZero() {
			if redrive == nil || payload.ReusedFromRunID != redrive.Predecessor || payload.ReusedRecordedAt.IsZero() {
				return nil, nil, errors.New("reused workflow history has inconsistent redrive provenance")
			}
			event.Recorded = payload.ReusedRecordedAt
		}
		if payload.Index > len(steps)+len(heldRequests) && !messageEvent(event.Kind) &&
			(conditionGroup != nil && !conditionGroup.complete(steps) || awaitsMessage(steps)) {
			// This step was recorded while the task that delivers a message
			// was still running, so the message comes first.
			if order.messageFirst(i) {
				continue
			}
			if !claimed && signalReceived(history[:i], options.signal.ID) {
				claimed = true
				if deliveries, err = claimSignal(options, steps, deliveries, conditionGroup, conditionSignals); err != nil {
					return nil, nil, err
				}
				if last := steps[lastOperation(steps)-1]; last.selectionHistory != nil {
					last.selectionHistory.claimed = true
				}
			}
			if conditionGroup != nil {
				conditionGroup.endWithSignal(steps)
			}
		}
		if len(heldRequests) != 0 && payload.Index > len(steps) {
			steps, heldRequests = append(steps, heldRequests...), nil
		}
		if handled, err := collectScopeEvent(event, options.scopeHistory, &steps, &heldRequests); handled {
			if err != nil {
				return nil, nil, err
			}
			continue
		}
		if settledByScope(event, steps) || settledByRunCancellation(event, steps) {
			continue
		}
		if event.Kind == "ConditionWaitSatisfied" && !options.readConditionClock {
			if clock := bytes.TrimSpace(payload.ConditionClock); len(clock) != 0 && !bytes.Equal(clock, []byte("null")) {
				return nil, nil, &UnsupportedConditionClockError{Sequence: event.Sequence}
			}
		}
		if cancellation := options.cancellation; cancellation != nil {
			switch event.Sequence {
			case cancellation.request, cancellation.cleanupStarted():
				continue
			case cancellation.delivery:
				steps, err = cancellation.bind(steps, timerCancelled, groupTimers)
				if err != nil {
					return nil, nil, err
				}
				continue
			}
			underRequest := event.CommandID == cancellation.cause.RequestID
			if event.Kind == "TimerCancelled" && payload.TimerKind == "" && underRequest && cancellation.Kind == "parallel" {
				if err := cancellation.checkGroupTimer(event, payload, steps, groupTimers); err != nil {
					return nil, nil, err
				}
				groupTimers[payload.Index] = true
				continue
			}
			if event.Kind == "TimerFired" && groupTimers[payload.Index] {
				return nil, nil, errors.New("workflow timer fired after its recorded group cancellation")
			}
			if event.Kind == "TimerCancelled" && underRequest && (payload.TimerKind == "" || payload.TimerKind == "condition_timeout") {
				if timerCancelled {
					return nil, nil, errors.New("workflow cancellation repeats its recorded timer cancellation")
				}
				if err := cancellation.checkTimer(event, payload, steps); err != nil {
					return nil, nil, err
				}
				timerCancelled = true
				continue
			}
			if timerCancelled && event.Kind == "TimerFired" && payload.Index == cancellation.Operation {
				return nil, nil, errors.New("workflow timer fired after its recorded cancellation")
			}
		}
		if payload.TimerKind == "condition_timeout" {
			if conditionGroup != nil {
				step, err := conditionGroup.match(steps, payload)
				if err != nil {
					return nil, nil, err
				}
				if err := step.recordConditionTimer(event, payload); err != nil {
					return nil, nil, err
				}
				continue
			}
			if payload.Index >= 1 && payload.Index <= len(steps) && steps[payload.Index-1].selectionHistory != nil {
				if err := steps[payload.Index-1].recordSelectionConditionTimer(event, payload); err != nil {
					return nil, nil, err
				}
				continue
			}
			// An update handler can request the wait's scope cancellation
			// before its timeout fires. The request step follows the wait's.
			wait := lastOperation(steps)
			if wait == 0 || payload.Index != wait {
				return nil, nil, errors.New("condition timer event has no matching wait sequence")
			}
			if err := checkTimeoutScope(event, steps[wait-1]); err != nil {
				return nil, nil, err
			}
			if err := steps[wait-1].recordConditionTimer(event, payload); err != nil {
				return nil, nil, err
			}
			continue
		}
		switch event.Kind {
		case sdkBehaviorFlagActivation:
			if _, bound := flagPositions[event.Sequence]; !bound {
				return nil, nil, errors.New("SDK behavior flag activation has no validated workflow turn")
			}
			continue
		case "StartAccepted":
			// Signal-with-start, or a start with the use-existing duplicate
			// policy, records the returned start on the open run. It authors
			// nothing, and the signal it admitted follows as its own receipt.
			var start struct {
				Outcome string `json:"outcome"`
			}
			if json.Unmarshal(event.Payload, &start) != nil || start.Outcome != "returned_existing_active" {
				return nil, nil, errors.New("workflow history repeats its start")
			}
			continue
		case "StartRejected":
			// A start refused as a duplicate, under either duplicate policy,
			// records the refusal on the run it found. It authors nothing.
			var start struct {
				Outcome string `json:"outcome"`
			}
			if json.Unmarshal(event.Payload, &start) != nil || start.Outcome != "rejected_duplicate" {
				return nil, nil, errors.New("workflow history records an unknown start refusal")
			}
			continue
		case "RepairRequested":
			// A control-plane repair can replace the delivering task while
			// leaving the authored commands and their inputs intact.
			continue
		case "ScheduleTriggered":
			// A schedule records the fire that started this run in the run's
			// own history. It authors nothing; scheduleOrigin reads it.
			continue
		case "SelectionResolved":
			if err := recordSelectionWinner(history, event, steps); err != nil {
				return nil, nil, err
			}
		case "SelectionOperationCancelled":
			if err := recordSelectionCancellation(event, steps); err != nil {
				return nil, nil, err
			}
		case "SelectionCandidateReady":
			// Native records a candidate only for a selection whose condition
			// member reads inputs in durable receipt order. Go conditions
			// don't request that order, so no Go selection reaches it.
			return nil, nil, errors.New("selection candidate needs a condition_wait_input_order condition, which Go workflows don't author")
		case "UpdateAccepted", "UpdateApplied", "UpdateCompleted", "UpdateRejected":
			// The update projection handles outcomes independently of authored
			// workflow commands.
			if options.embeddedHistory && event.Kind == "UpdateAccepted" {
				if embeddedUpdateAdmissions == nil {
					embeddedUpdateAdmissions = make(map[string]int)
				}
				embeddedUpdateAdmissions[payload.UpdateID] = event.Sequence
			}
			continue
		case "ExternalSignalDelivered", "ExternalSignalFailed":
			if len(steps) == 0 {
				return nil, nil, errors.New("external signal outcome has no recorded request")
			}
			if err := steps[len(steps)-1].recordExternalSignalOutcome(event, payload.Index); err != nil {
				return nil, nil, err
			}
		case "ServiceOperationScheduled":
			// Native records the inline (protocol 1.20) shape and never
			// schedules a service call after commit.
			return nil, nil, errors.New("service call history records ServiceOperationScheduled, which Go replay does not read")
		case "ServiceCallCompleted", "ServiceCallFailed", "ServiceCallCancelled":
			if !opensServiceCall(event.Kind, payload.Index, steps) {
				if err := steps[len(steps)-1].recordServiceCallOutcome(ctx, event, options.reader); err != nil {
					return nil, nil, err
				}
				continue
			}
			// An admission that closed the call at once opens and resolves it.
			fallthrough
		case "TimerScheduled", "ActivityScheduled", "ChildWorkflowScheduled", "SideEffectRecorded", "SignalWaitOpened", "ConditionWaitOpened", "VersionMarkerRecorded", "ExternalSignalRequested",
			"ServiceCallStarted", "MemoUpserted", "SearchAttributesUpserted":
			var conditionMember parallelConditionMember
			var selected selectionMember
			if event.Kind == "ConditionWaitOpened" {
				selected, err = payload.parallelGroup.selection(payload.Index, "condition")
				if err == nil && selected.base == 0 {
					conditionMember, err = payload.parallelGroup.condition()
				}
				if err != nil {
					return nil, nil, err
				}
				if selected.base != 0 && payload.ConditionInputOrder != "" {
					return nil, nil, errors.New("selection condition replay requires unordered wait outcomes")
				}
			}
			if selected.reopen {
				if payload.Index != len(steps)+1 {
					return nil, nil, errors.New("reopened selection condition has an unexpected physical wait sequence")
				}
				step, err := recordedStep(ctx, event, payload, options.readConditionClock, options.reader)
				if err != nil {
					return nil, nil, err
				}
				step.openedAt = event.Sequence
				if err := reopenSelectionCondition(steps, selected, &step); err != nil {
					return nil, nil, err
				}
				steps = append(steps, step)
				continue
			}
			if conditionMember.base != 0 {
				if payload.ConditionInputOrder != "" {
					return nil, nil, errors.New("grouped condition replay requires legacy wait outcomes")
				}
				if payload.Index != len(steps)+1 {
					return nil, nil, errors.New("grouped condition has an unexpected physical wait sequence")
				}
				conditionGroup, err = startGroupedCondition(steps, conditionMember, conditionGroup)
				if err != nil {
					return nil, nil, err
				}
				step, err := recordedStep(ctx, event, payload, options.readConditionClock, options.reader)
				if err != nil {
					return nil, nil, err
				}
				step.openedAt, step.parallelCondition = event.Sequence, conditionMember
				if err := conditionGroup.add(steps, step); err != nil {
					return nil, nil, err
				}
				steps = append(steps, step)
				continue
			}
			if conditionGroup != nil && !conditionGroup.complete(steps) {
				return nil, nil, errors.New("new workflow command precedes the condition group outcome")
			}
			conditionGroup = nil
			var member parallelBarrierMember
			if event.Kind == "ChildWorkflowScheduled" || event.Kind == "SignalWaitOpened" {
				kind := "signal"
				if event.Kind == "ChildWorkflowScheduled" {
					kind = "child"
				}
				selected, err = payload.parallelGroup.selection(payload.Index, kind)
				if err != nil {
					return nil, nil, err
				}
				if selected.base == 0 && kind == "child" {
					member, err = payload.parallelGroup.barrier(payload.Index, "child")
					if err != nil {
						return nil, nil, err
					}
				}
			}
			if event.Kind == "TimerScheduled" || event.Kind == "ActivityScheduled" {
				kind := "timer"
				if event.Kind == "ActivityScheduled" {
					kind = "activity"
				}
				selected, err = payload.parallelGroup.selection(payload.Index, kind)
				if err != nil {
					return nil, nil, err
				}
				if selected.base == 0 {
					member, err = payload.parallelGroup.barrier(payload.Index, kind)
					if err != nil {
						return nil, nil, err
					}
				}
			}
			if len(steps) != 0 {
				previous := &steps[len(steps)-1]
				// A cancelled wait can be followed by durable cleanup work.
				// Keep the wait open until then to validate a coalesced signal.
				if previous.cancellation != nil && previous.resolved.IsZero() &&
					previous.parallelBarrier.base == 0 && previous.selectionHistory == nil {
					previous.resolved, previous.resolvedAt = previous.cancellation.at, previous.cancellation.delivery
				}
			}
			group, selectionSchedule := nextSelection(steps, selected)
			if payload.Index != len(steps)+1 || !selectionSchedule ||
				(selected.base == 0 && !acceptsNextSchedule(steps, member)) {
				return nil, nil, errors.New("commands are outside sequential replay order")
			}
			step, err := recordedStep(ctx, event, payload, options.readConditionClock, options.reader)
			if err != nil {
				return nil, nil, err
			}
			if options.embeddedHistory && step.condition != nil {
				step.condition.keepTimeoutClock = payload.ConditionInputOrder == "durable_receipt_order"
			}
			if step.patch != nil {
				step.numericVersion = hasNumericVersionFields(event.Payload)
			}
			if step.signal != nil {
				buffered, err = step.takeBufferedSignal(ctx, event, buffered, conditionSignals, options.reader)
				if err != nil {
					return nil, nil, err
				}
			}
			step.openedAt = event.Sequence
			if event.Kind == "ActivityScheduled" || event.Kind == "TimerScheduled" || event.Kind == "ChildWorkflowScheduled" ||
				event.Kind == "SignalWaitOpened" || event.Kind == "ConditionWaitOpened" {
				scoped, err := readScopedEvent(event)
				if err != nil {
					return nil, nil, err
				}
				step.scope = scoped.ScopeID
				if step.scope == "" {
					step.scope = scoped.Activity.ScopeID
				}
				if step.scope == rootScope {
					step.scope = ""
				}
				if step.scope != "" && options.scopeHistory.scope(step.scope) == nil {
					return nil, nil, errors.New("scoped workflow operation names a scope that was not opened")
				}
			}
			step.selection, step.selectionHistory = selected, group
			if selected.kind == "condition" {
				group.condition = len(steps) + 1
			}
			step.parallelBarrier = member
			groupInputRequired = groupInputRequired || payload.GroupInputRequired
			step.requiresGroupInput = groupInputRequired
			if !step.resolved.IsZero() {
				step.resolvedAt = event.Sequence
			}
			steps = append(steps, step)
		case "ActivityCancelled", "TimerCancelled":
			groupStop := options.cancellation != nil && event.CommandID == options.cancellation.cause.RequestID &&
				options.cancellation.covers(payload.Index)
			if !groupStop && payload.Index >= 1 && payload.Index <= len(steps) && steps[payload.Index-1].selectionHistory != nil {
				if err := recordSelectionStop(event, payload, steps, i >= closeCleanup); err != nil {
					return nil, nil, err
				}
				continue
			}
			if !groupStop && payload.GroupCancellation.Schema != "" {
				if err := recordGroupSiblingCancellation(event, payload, steps); err != nil {
					return nil, nil, err
				}
				continue
			}
			if event.Kind == "TimerCancelled" && i >= closeCleanup {
				if err := recordBarrierTimerCloseCleanup(event, payload, steps); err != nil {
					return nil, nil, err
				}
				continue
			}
			if event.Kind == "TimerCancelled" {
				return nil, nil, fmt.Errorf("workflow history event %q is unsupported by sequential replay", event.Kind)
			}
			fallthrough
		case "ActivityCancellationAcknowledged":
			if i >= barrierCleanup && payload.CancellationReason == "run_closed" {
				if abandoned, err := recordAbandonedCloseCleanup(event, payload, steps); abandoned {
					if err != nil {
						return nil, nil, err
					}
					continue
				}
				if err := recordBarrierCloseCleanup(event, payload, steps); err != nil {
					return nil, nil, err
				}
				continue
			}
			if err := recordActivityStop(event, payload, steps, options.cancellation); err != nil {
				return nil, nil, err
			}
		case "ChildCancellationRequested", "ChildCancellationResolved":
			if err := recordChildCancellation(event, payload.Index, steps, options.cancellation); err != nil {
				return nil, nil, err
			}
		case "TimerFired":
			if payload.Index >= 1 && payload.Index <= len(steps) && steps[payload.Index-1].selectionHistory != nil {
				if err := recordSelectionOutcome(ctx, event, payload, steps, options.reader, "timer"); err != nil {
					return nil, nil, err
				}
				continue
			}
			member, err := payload.parallelGroup.barrier(payload.Index, "timer")
			if err != nil {
				return nil, nil, err
			}
			// An update handler can request a scope's cancellation while
			// the timer runs. The request step follows the timer's.
			if payload.Index < 1 || payload.Index > len(steps) ||
				(member.base == 0 && payload.Index != lastOperation(steps)) || member != steps[payload.Index-1].parallelBarrier ||
				(member.base != 0 && len(steps)-member.base+1 < member.size) {
				return nil, nil, errors.New("timer firing has no matching schedule")
			}
			step := &steps[payload.Index-1]
			if err := step.record(ctx, event, payload, options.reader); err != nil {
				return nil, nil, err
			}
			step.resolvedAt = event.Sequence
		case "ActivityStarted", "ActivityHeartbeatRecorded", "ActivityRetryScheduled", "ActivityCompleted", "ActivityFailed", "ActivityTimedOut":
			if event.Kind == "ActivityCompleted" && payload.ReusedFromRunID != "" {
				// A redrive copies each completed activity before the failed
				// step as one ActivityCompleted, without its schedule.
				step, err := reusedActivityStep(ctx, event, payload, steps, options.reader)
				if err != nil {
					return nil, nil, err
				}
				steps = append(steps, step)
				continue
			}
			if payload.Index < 1 || payload.Index > len(steps) {
				return nil, nil, errors.New("workflow event has no matching schedule")
			}
			step := &steps[payload.Index-1]
			if step.selectionHistory != nil {
				if err := recordSelectionOutcome(ctx, event, payload, steps, options.reader, "activity"); err != nil {
					return nil, nil, err
				}
				continue
			}
			if step.abandonedAfterDelivery() {
				// The workflow went on after the delivery while the
				// abandoned activity kept running.
				if err := step.recordAbandonedActivity(ctx, event, payload, options.reader); err != nil {
					return nil, nil, err
				}
				continue
			}
			member, err := payload.parallelGroup.barrier(payload.Index, "activity")
			if err != nil {
				return nil, nil, err
			}
			group := step.parallelBarrier
			// An update handler can request a scope's cancellation while
			// the activity runs. The request step follows the activity's.
			if group.base == 0 && (payload.Index != lastOperation(steps) || member.base != 0) ||
				group.base != 0 && (len(steps)-group.base+1 < group.size || member.base != 0 && member != group) {
				return nil, nil, errors.New("workflow event has no matching schedule")
			}
			if err := step.record(ctx, event, payload, options.reader); err != nil {
				return nil, nil, err
			}
			if !step.resolved.IsZero() {
				step.resolvedAt = event.Sequence
			}
		case "ChildRunStarted", "ChildRunCompleted", "ChildRunFailed", "ChildRunCancelled", "ChildRunTerminated":
			if payload.Index < 1 || payload.Index > len(steps) {
				return nil, nil, errors.New("child event has no matching schedule")
			}
			if steps[payload.Index-1].selectionHistory != nil {
				if err := recordSelectionOutcome(ctx, event, payload, steps, options.reader, "child"); err != nil {
					return nil, nil, err
				}
				continue
			}
			member, err := payload.parallelGroup.barrier(payload.Index, "child")
			if err != nil {
				return nil, nil, err
			}
			// Native records each grouped child's start right after its
			// schedule, before later members are scheduled. Outcomes follow
			// the whole group. An update handler can request a scope's
			// cancellation while the child runs. The request step follows
			// the child's.
			group := steps[payload.Index-1].parallelBarrier
			scheduled := event.Kind == "ChildRunStarted" || len(steps)-group.base+1 >= group.size
			if group.base == 0 && (payload.Index != lastOperation(steps) || member.base != 0) ||
				group.base != 0 && (!scheduled || member != group) {
				return nil, nil, errors.New("child event has no matching schedule")
			}
			if err := steps[payload.Index-1].recordChild(ctx, event, payload, options.reader); err != nil {
				return nil, nil, err
			}
		case "FailureHandled":
			if !options.embeddedHistory {
				return nil, nil, fmt.Errorf("workflow history event %q is unsupported by sequential replay", event.Kind)
			}
			if len(steps) == 0 || payload.Index != len(steps) {
				return nil, nil, errors.New("embedded handled failure has no matching child command")
			}
			if err := steps[len(steps)-1].recordEmbeddedChildFailureHandled(event, payload.FailureID); err != nil {
				return nil, nil, err
			}
		case "ConditionWaitTimedOut":
			if !options.embeddedHistory {
				return nil, nil, fmt.Errorf("workflow history event %q is unsupported by sequential replay", event.Kind)
			}
			if len(steps) == 0 || payload.Index != len(steps) {
				return nil, nil, errors.New("embedded condition timeout has no matching wait sequence")
			}
			if err := steps[len(steps)-1].recordEmbeddedConditionTimeout(event, payload); err != nil {
				return nil, nil, err
			}
		case "SignalReceived", "MessageCursorAdvanced", "SignalApplied", "ConditionWaitSatisfied":
			if cursor, err := streamCursorEvent(event, payload); cursor {
				// A completion moved a message stream cursor.
				if err != nil {
					return nil, nil, err
				}
				continue
			}
			if event.Kind == "MessageCursorAdvanced" && history[i-1].Kind == "UpdateCompleted" {
				continue
			}
			if conditionGroup != nil && conditionGroup.complete(steps) {
				// Every member has its outcome, so no wait of the group can
				// take this signal.
				conditionGroup = nil
			}
			if conditionGroup == nil && event.Kind == "MessageCursorAdvanced" && i+1 < len(history) &&
				deliveredWithoutWait(steps, history[i+1], conditionSignals) {
				if err := checkDeliveryCursor(payload, history[i+1], conditionSignals); err != nil {
					return nil, nil, err
				}
				deliveryCursor = event.Sequence
				continue
			}
			if conditionGroup == nil && event.Kind == "SignalApplied" && deliveredWithoutWait(steps, event, conditionSignals) {
				if deliveryCursor != event.Sequence-1 {
					return nil, nil, errors.New("signal applied without a wait has no input cursor")
				}
				delivery, err := recordSignalDelivery(ctx, event, payload, conditionSignals, options.reader)
				if err != nil {
					return nil, nil, err
				}
				deliveries = append(deliveries, delivery)
				buffered = slices.DeleteFunc(buffered, func(receipt bufferedSignal) bool {
					return receipt.payload.SignalID == payload.SignalID
				})
				continue
			}
			if event.Kind == "SignalReceived" && conditionGroup == nil && bufferedSignalReceipt(steps, payload.signalPayload) {
				receipt, err := bufferSignal(event, payload, conditionSignals)
				if err != nil {
					return nil, nil, err
				}
				buffered = append(buffered, receipt)
				continue
			}
			var next *historyEvent
			if i+1 < len(history) {
				next = &history[i+1]
			}
			if target := keptSignalStep(steps, event, payload, next); conditionGroup == nil && target >= 0 {
				if err := steps[target].recordKeptSignal(ctx, event, payload, options.reader); err != nil {
					return nil, nil, err
				}
				if event.Kind == "SignalApplied" {
					deliveries = append(deliveries, steps[target].signal.keptDelivery(event.Sequence))
				}
				continue
			}
			if target := selectionSignalStep(steps, event.Kind, payload); conditionGroup == nil && target >= 0 {
				if err := steps[target].recordSignal(ctx, event, payload, options.reader); err != nil {
					return nil, nil, err
				}
				if event.Kind == "SignalApplied" && steps[target].lostSelection() {
					// Native applied a signal to a wait that already lost
					// its selection. The next AwaitSignal of its name takes it.
					deliveries = append(deliveries, steps[target].signal.delivery(event.Sequence))
					continue
				}
				if !steps[target].resolved.IsZero() {
					steps[target].resolvedAt = event.Sequence
				}
				continue
			}
			if len(steps) == 0 {
				return nil, nil, errors.New("signal event does not have an open wait")
			}
			if conditionGroup != nil {
				if err := conditionGroup.recordSignal(ctx, steps, event, payload, conditionSignals, options.reader); err != nil {
					return nil, nil, err
				}
				continue
			}
			if event.Kind == "ConditionWaitSatisfied" && payload.Index >= 1 && payload.Index <= len(steps) &&
				steps[payload.Index-1].lostSelection() && steps[payload.Index-1].condition != nil {
				// Native satisfies its latest open condition wait with each
				// applied signal, including a condition that lost its
				// selection. The workflow no longer evaluates that condition:
				// the signal's own application delivers it.
				if err := steps[payload.Index-1].recordLostConditionWake(payload); err != nil {
					return nil, nil, err
				}
				continue
			}
			// An update handler can request a scope's cancellation while
			// the signal wait is open. The request step follows the wait's.
			at := lastOperation(steps)
			if at == 0 {
				return nil, nil, errors.New("signal event does not have an open wait")
			}
			if open := openConditionStep(steps); open >= 0 {
				at = open + 1
			}
			step := &steps[at-1]
			if step.condition != nil {
				if event.Kind == "ConditionWaitSatisfied" && payload.Index != at {
					return nil, nil, errors.New("condition satisfaction has no matching wait sequence")
				}
				if options.embeddedHistory && event.Kind == "ConditionWaitSatisfied" &&
					payload.InputReceiptSequence == 0 && payload.ConditionSignalID == "" && payload.SignalName == "" {
					receipt, err := embeddedConditionUpdateReceipt(history[:i], embeddedUpdateAdmissions)
					if err != nil {
						return nil, nil, err
					}
					payload.InputReceiptSequence = receipt
				}
				if err := step.recordConditionSignal(ctx, event, payload, conditionSignals, options.reader); err != nil {
					return nil, nil, err
				}
				continue
			}
			if event.Kind == "ConditionWaitSatisfied" {
				return nil, nil, errors.New("condition satisfaction has no matching wait")
			}
			if err := step.recordSignal(ctx, event, payload, options.reader); err != nil {
				return nil, nil, err
			}
			if !step.resolved.IsZero() {
				step.resolvedAt = event.Sequence
			}
		default:
			return nil, nil, fmt.Errorf("workflow history event %q is unsupported by sequential replay", event.Kind)
		}
	}
	steps = append(steps, heldRequests...)
	if err := checkSelectionHistory(steps); err != nil {
		return nil, nil, err
	}
	if conditionGroup != nil && (conditionGroup.initial != len(conditionGroup.latest) || conditionGroup.stream != "") {
		return nil, nil, errors.New("condition group history ends inside a schedule or signal application")
	}
	if len(steps) != 0 {
		group := steps[len(steps)-1].parallelBarrier
		if group.base != 0 && group.index != group.size-1 {
			return nil, nil, errors.New("workflow history is missing a scheduled parallel barrier member")
		}
	}
	for _, step := range steps {
		if step.condition != nil && step.condition.Timeout != nil && step.condition.timerID == "" {
			return nil, nil, errors.New("recorded timed condition is missing its timer schedule")
		}
	}
	if !claimed {
		deliveries, err = claimSignal(options, steps, deliveries, conditionGroup, conditionSignals)
	}
	return steps, deliveries, err
}

// claimSignal gives the claimed signal to the wait that takes it, or adds it
// to the deliveries.
func claimSignal(options replayOptions, steps []replayStep, deliveries []*signalDelivery, conditionGroup *conditionGroupHistory, conditionSignals map[string]*conditionSignal) ([]*signalDelivery, error) {
	receipt := options.signal
	if conditionGroup != nil && !conditionGroup.complete(steps) {
		return deliveries, conditionGroup.bindSignal(steps, receipt, conditionSignals)
	}
	if len(steps) == 0 && options.cancellation != nil {
		return deliveries, nil
	}
	for index := range steps {
		step := &steps[index]
		if step.selectionHistory != nil && step.signal != nil && step.resolved.IsZero() &&
			step.signal.event.SignalID == receipt.ID {
			if !step.lostSelection() {
				return deliveries, step.acceptClaimedSignal(receipt)
			}
			matches, err := sameSignalEnvelope(step.signal.event.Arguments, receipt.Arguments)
			if err != nil || !matches || step.signal.event.RunID != receipt.Run || step.signal.event.CommandID != receipt.Command {
				return nil, errors.New("signal claim does not match the received input for its wait")
			}
			return append(deliveries, step.signal.delivery(0)), nil
		}
	}
	if delivery, err := claimKeptSignal(steps, receipt); err != nil || delivery != nil {
		if err != nil {
			return nil, err
		}
		return append(deliveries, delivery), nil
	}
	if options.cancellation == nil && !claimHasWait(steps, receipt) {
		delivery, err := claimSignalDelivery(receipt, conditionSignals)
		if err != nil {
			return nil, err
		}
		return append(deliveries, delivery), nil
	}
	step := &steps[len(steps)-1]
	if open := openConditionStep(steps); open >= 0 {
		step = &steps[open]
	}
	if step.condition != nil {
		cancel := options.cancellation
		resolvesWait := cancel == nil || (cancel.delivery != 0 && step.cancellation == nil)
		return deliveries, step.acceptConditionSignal(receipt, conditionSignals, resolvesWait)
	}
	if options.cancellation != nil {
		return deliveries, nil
	}
	if err := step.acceptClaimedSignal(receipt); err != nil {
		return nil, err
	}
	return deliveries, nil
}

func workflowStartLength(history []historyEvent) (int, error) {
	if len(history) >= 2 && history[0].Kind == "StartAccepted" && history[1].Kind == "WorkflowStarted" {
		return 2, nil
	}
	if len(history) != 0 && history[0].Kind == "WorkflowStarted" {
		var start struct {
			RunID          string `json:"workflow_run_id"`
			Predecessor    string `json:"continued_from_run_id"`
			LinkID         string `json:"workflow_link_id"`
			CallID         string `json:"child_call_id"`
			ParentRunID    string `json:"parent_workflow_run_id"`
			ParentInstance string `json:"parent_workflow_instance_id"`
			ParentSequence int    `json:"parent_sequence"`
		}
		if err := json.Unmarshal(history[0].Payload, &start); err == nil && start.RunID != "" && start.LinkID != "" {
			if start.Predecessor != "" && start.RunID != start.Predecessor {
				return 1, nil
			}
			if start.ParentRunID != "" && start.ParentRunID != start.RunID && start.ParentInstance != "" &&
				start.CallID != "" && start.ParentSequence > 0 {
				return 1, nil
			}
		}
	}
	return 0, errors.New("workflow history requires a canonical start")
}

type redriveStart struct {
	RecoveryKind string    `json:"recovery_kind"`
	RunID        string    `json:"workflow_run_id"`
	Predecessor  string    `json:"continued_from_run_id"`
	Anchor       time.Time `json:"replayed_started_at"`
}

func readRedriveStart(event historyEvent) (*redriveStart, error) {
	if len(event.Payload) == 0 {
		return nil, nil
	}
	var start redriveStart
	if err := json.Unmarshal(event.Payload, &start); err != nil {
		return nil, errors.New("invalid workflow start payload")
	}
	if start.RecoveryKind != "redrive" {
		return nil, nil
	}
	if start.RunID == "" || start.Predecessor == "" || start.Predecessor == start.RunID || start.Anchor.IsZero() {
		return nil, errors.New("redriven workflow is missing its replay start")
	}
	return &start, nil
}

func recordedStep(ctx context.Context, event historyEvent, payload stepEvent, readConditionClock bool, reader replayPayloadReader) (replayStep, error) {
	kind := event.Kind
	if kind == "VersionMarkerRecorded" {
		return recordedPatchMarker(event, &payload.workflowPatchMarker)
	}
	if kind == "ConditionWaitOpened" {
		if payload.ConditionClockPolicy != "" &&
			(!readConditionClock || payload.ConditionClockPolicy != "task_start_v1" || payload.Occurrence == "") {
			return replayStep{}, &UnsupportedConditionClockError{Sequence: event.Sequence}
		}
		return newConditionStep(payload)
	}
	if kind == "SignalWaitOpened" {
		if payload.WaitID == "" || payload.SignalName == "" {
			return replayStep{}, errors.New("invalid recorded signal wait")
		}
		return replayStep{id: payload.WaitID, signal: &signalStep{index: payload.Index, name: payload.SignalName}}, nil
	}
	if kind == "SideEffectRecorded" {
		return recordedSideEffect(ctx, event, payload.Result, reader)
	}
	if kind == "MemoUpserted" || kind == "SearchAttributesUpserted" {
		return recordedMetadata(event, reader.codec.DecodeOptions)
	}
	if kind == "ChildWorkflowScheduled" {
		return recordedChildStep(payload)
	}
	if kind == "ExternalSignalRequested" {
		return recordedExternalSignal(event, reader.codec.DecodeOptions)
	}
	if strings.HasPrefix(kind, "ServiceCall") {
		return recordedServiceCall(ctx, event, reader)
	}
	if kind == "TimerScheduled" {
		if payload.TimerID == "" || payload.Delay <= 0 {
			return replayStep{}, errors.New("invalid timer schedule")
		}
		return replayStep{id: payload.TimerID, delay: payload.Delay, timerFireAt: payload.FireAt}, nil
	}
	if payload.ActivityID == "" || payload.Activity == "" {
		return replayStep{}, errors.New("invalid activity schedule")
	}
	args, err := parseReplayEnvelope(payload.Execution.Arguments)
	if err != nil {
		return replayStep{}, &workflowHistoryDecodeError{event: kind, sequence: event.Sequence, cause: err}
	}
	if args.reference.ID == "" && args.blob == "" {
		return replayStep{}, errors.New("invalid activity schedule")
	}
	protected := reader.codec.Protector != nil
	if protected {
		if err := checkProtectedActivityMode(event, payload); err != nil {
			return replayStep{}, err
		}
	}
	activity := &activityStep{name: payload.Activity, schedule: payload.Execution, inlineArguments: args.blob,
		local: payload.LocalActivity || payload.ExecutionMode == "local"}
	if protected || args.reference.ID != "" {
		if reader.arguments.off() {
			activity.argumentsUnread = true
			return replayStep{id: payload.ActivityID, activity: activity}, nil
		}
		arguments, blob, err := reader.openEnvelope(ctx, payloadcodec.ActivityInput, args)
		if err != nil && ctx.Err() == nil && reader.arguments != nil && reader.arguments.test {
			activity.argumentsUnread = true
			return replayStep{id: payload.ActivityID, activity: activity}, nil
		}
		if err != nil {
			return replayStep{}, &workflowHistoryDecodeError{event: kind, sequence: event.Sequence, cause: err}
		}
		if protected {
			activity.recordedArguments = &arguments
		} else {
			activity.inlineArguments = blob
		}
	}
	return replayStep{id: payload.ActivityID, activity: activity}, nil
}

func (step *replayStep) record(ctx context.Context, event historyEvent, payload stepEvent, reader replayPayloadReader) error {
	kind, recorded := event.Kind, event.Recorded
	if !step.resolved.IsZero() || recorded.IsZero() {
		return errors.New("invalid workflow event time or duplicate resolution")
	}
	if kind == "TimerFired" {
		if step.kind() != "timer" || payload.TimerID != step.id || payload.Delay != step.delay {
			return errors.New("timer firing differs from its schedule")
		}
		step.resolved = recorded
		return nil
	}
	activity := step.activity
	if activity == nil || activity.stop != nil || payload.ActivityID != step.id || payload.Activity != activity.name {
		return errors.New("activity lifecycle event differs from its schedule")
	}
	if reader.codec.Protector != nil {
		if err := checkProtectedActivityMode(event, payload); err != nil {
			return err
		}
	}
	if kind == "ActivityStarted" {
		if activity.attempt != "" || payload.AttemptID == "" || payload.AttemptID == activity.previousAttempt {
			return errors.New("activity started without a new attempt")
		}
		activity.attempt = payload.AttemptID
		activity.started++
		return nil
	}
	// A queue or whole-activity deadline can run out before the next claim.
	// Native can still refer to the attempt that preceded the pending retry.
	pendingTimeout := activity.attempt == "" &&
		(payload.AttemptID == "" || payload.AttemptID == activity.previousAttempt) &&
		(payload.TimeoutKind == "schedule_to_start" || payload.TimeoutKind == "schedule_to_close")
	waitedInQueue := pendingTimeout && (kind == "ActivityTimedOut" ||
		(kind == "ActivityRetryScheduled" && payload.TimeoutKind == "schedule_to_start"))
	currentAttempt := payload.AttemptID != "" && payload.AttemptID == activity.attempt
	if !currentAttempt && !waitedInQueue {
		return errors.New("activity event refers to a different attempt")
	}
	if kind == "ActivityTimedOut" && !validActivityTimeout(payload.TimeoutKind) {
		return errors.New("activity timeout is missing its recorded deadline kind")
	}
	switch kind {
	case "ActivityHeartbeatRecorded":
		// Progress belongs to the current attempt. It neither resolves the
		// activity nor advances the workflow's replay clock.
		return nil
	case "ActivityRetryScheduled":
		if _, err := recordedActivityCauses(event, payload.Exception.Causes); err != nil {
			return err
		}
		if activity.attempt != "" {
			activity.previousAttempt = activity.attempt
			activity.attempt = ""
		}
		return nil
	case "ActivityFailed", "ActivityTimedOut":
		failure, err := recordedActivityFailure(event, payload, reader)
		if err != nil {
			return err
		}
		activity.failure = failure
		step.resolved = recorded
		return nil
	}
	result, err := reader.readEnvelope(ctx, payloadcodec.ActivityResult, payload.Result)
	if err != nil {
		return &workflowHistoryDecodeError{event: kind, sequence: event.Sequence, reason: "payload_type_mismatch", cause: err}
	}
	activity.result = result
	activity.resultSequence = event.Sequence
	step.resolved = recorded
	return nil
}

func checkProtectedActivityMode(event historyEvent, payload stepEvent) error {
	if payload.LocalActivity || (payload.ExecutionMode != "" && payload.ExecutionMode != "remote") {
		return &workflowHistoryDecodeError{event: event.Kind, sequence: event.Sequence,
			cause: &avro.Error{Code: avro.CodePayloadEnvelopeUnsupported, Message: "protected replay requires an ordinary remote activity"}}
	}
	return nil
}

func recordedActivityFailure(event historyEvent, payload stepEvent, reader replayPayloadReader) (*dw.ActivityError, error) {
	failure := &dw.ActivityError{
		ActivityType: payload.Activity, ActivityExecutionID: payload.ActivityID,
		AttemptID: payload.AttemptID, FailureID: payload.FailureID,
	}
	if payload.FailureID == "" {
		return nil, errors.New("activity outcome is missing its recorded failure ID")
	}
	if event.Kind == "ActivityTimedOut" {
		failure.TimeoutKind = dw.TimeoutKind(payload.TimeoutKind)
		failure.TimeoutMessage = payload.Message
		return failure, nil
	}
	cause, err := recordedApplicationFailure(event, payload, "activity", reader)
	if err != nil {
		return nil, err
	}
	failure.Cause = cause
	failure.Causes, err = recordedActivityCauses(event, payload.Exception.Causes)
	if err != nil {
		return nil, err
	}
	return failure, nil
}

func recordedApplicationFailure(event historyEvent, payload stepEvent, operation string, reader replayPayloadReader) (*dw.ApplicationError, error) {
	kind := payload.ExceptionType
	if kind == "" {
		kind = payload.FailureReason
	}
	if kind == "" {
		kind = payload.ExceptionClass
	}
	if kind == "" || payload.Message == "" {
		return nil, errors.New(operation + " failure is missing its recorded classification or message")
	}
	var details any
	if raw := payload.Exception.Details; len(raw) != 0 && !bytes.Equal(raw, []byte("null")) {
		if reader.codec.Protector != nil {
			return nil, &workflowHistoryDecodeError{event: event.Kind, sequence: event.Sequence, cause: unsupportedFailureDetails()}
		}
		var envelope avroEnvelope
		if err := json.Unmarshal(raw, &envelope); err != nil || envelope.Codec != "avro" {
			return nil, &workflowHistoryDecodeError{event: event.Kind, sequence: event.Sequence,
				cause: errors.New(operation + " failure details require an Avro envelope")}
		}
		value, err := reader.codec.DecodeOptions.DecodeBlob(envelope.Blob)
		if err != nil {
			return nil, &workflowHistoryDecodeError{event: event.Kind, sequence: event.Sequence, cause: err}
		}
		details = value.Interface()
	}
	return &dw.ApplicationError{
		Type: kind, Message: payload.Message, NonRetryable: payload.NonRetryable, Details: details,
	}, nil
}

// reusedActivityStep reads an activity completion that a redrive copied from
// the failed run. The copy names the activity and its result but not its
// arguments or options, so replay matches it by activity type.
func reusedActivityStep(ctx context.Context, event historyEvent, payload stepEvent, steps []replayStep, reader replayPayloadReader) (replayStep, error) {
	if payload.Index != len(steps)+1 || !acceptsNextSchedule(steps, parallelBarrierMember{}) ||
		payload.ActivityID == "" || payload.Activity == "" || payload.parallelGroup.Path != nil ||
		payload.parallelGroup.parallelGroupFrame != (parallelGroupFrame{}) {
		return replayStep{}, errors.New("reused activity is outside sequential replay order")
	}
	if reader.codec.Protector != nil {
		if err := checkProtectedActivityMode(event, payload); err != nil {
			return replayStep{}, err
		}
	}
	result, err := reader.readEnvelope(ctx, payloadcodec.ActivityResult, payload.Result)
	if err != nil {
		return replayStep{}, &workflowHistoryDecodeError{event: event.Kind, sequence: event.Sequence, reason: "payload_type_mismatch", cause: err}
	}
	return replayStep{
		id: payload.ActivityID, historySeq: event.Sequence, openedAt: event.Sequence, resolvedAt: event.Sequence,
		resolved: event.Recorded,
		activity: &activityStep{name: payload.Activity, reused: true, result: result, resultSequence: event.Sequence},
	}, nil
}

// scheduleOrigin reads the fire that started the run from its first
// ScheduleTriggered event, as the Python and Rust SDKs do. A malformed
// event names no origin.
func scheduleOrigin(history []historyEvent) (workflowcontext.ScheduleOrigin, bool) {
	for _, event := range history {
		if event.Kind != "ScheduleTriggered" {
			continue
		}
		var fire struct {
			ScheduleID     string          `json:"schedule_id"`
			OccurrenceTime string          `json:"occurrence_time"`
			TriggerNumber  json.RawMessage `json:"trigger_number"`
		}
		if json.Unmarshal(event.Payload, &fire) != nil || fire.ScheduleID == "" {
			return workflowcontext.ScheduleOrigin{}, false
		}
		origin := workflowcontext.ScheduleOrigin{ScheduleID: fire.ScheduleID}
		if occurrence, err := time.Parse(time.RFC3339Nano, fire.OccurrenceTime); err == nil {
			origin.OccurrenceTime = occurrence
		}
		if number, err := strconv.ParseInt(string(fire.TriggerNumber), 10, 64); err == nil && number > 0 {
			origin.TriggerNumber = number
		}
		return origin, true
	}
	return workflowcontext.ScheduleOrigin{}, false
}
