package worker

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"path/filepath"
	"runtime/debug"
	"time"

	"go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/internal/workflowcontext"
	"go.durable-workflow.com/sdk/worker/internal/failure"
	"go.durable-workflow.com/sdk/worker/interop"
	"go.durable-workflow.com/sdk/workflow"
)

var errWorkflowSuspended = errors.New("workflow suspended at a durable operation")

// ShapeMismatch reports a workflow's divergence from recorded history.
type ShapeMismatch struct {
	Sequence int
	// HistorySequence identifies the record for a command-kind mismatch. Zero
	// means the mismatch has no recorded event position in this diagnostic.
	HistorySequence int
	// Expected describes the command or result authored by the workflow.
	Expected string
	Recorded string
	File     string
	Line     int
	// Reason is a stable code: recorded_command_mismatch,
	// recorded_command_detail_mismatch, recorded_commands_unconsumed,
	// timer_delay_mismatch, activity_identity_mismatch, or
	// side_effect_result_missing.
	Reason string
	detail string
}

// Error identifies the command and Go call site. Only an offline replay shows
// values: the arguments that differ from the recorded ones.
func (err *ShapeMismatch) Error() string {
	return fmt.Sprintf("shape_mismatch at command %d (%s:%d), expected %s, recorded %s. %s",
		err.Sequence, filepath.Base(err.File), err.Line, err.Expected, err.Recorded, err.detail)
}

// ShapeMismatchReport is a command-kind divergence in the cross-release replay
// conformance format. Recorded and Replayed use worker protocol command names.
//
// Experimental: the format follows the shared conformance corpus and may
// gain or change fields in a v1 minor release.
type ShapeMismatchReport struct {
	Type            string `json:"type"`
	HistorySequence int    `json:"history_sequence"`
	Recorded        string `json:"recorded"`
	Replayed        string `json:"replayed"`
}

// ConformanceReport returns a portable report for a command-kind mismatch
// with a known history position. Both live and offline replay can produce it.
// Other mismatches, such as a change to an existing command's arguments, return false.
//
// Experimental: see ShapeMismatchReport.
func (err *ShapeMismatch) ConformanceReport() (ShapeMismatchReport, bool) {
	if err == nil || err.HistorySequence < 1 || err.Reason != "recorded_command_mismatch" {
		return ShapeMismatchReport{}, false
	}
	recorded, replayed := replayCommandName(err.Recorded), replayCommandName(err.Expected)
	if recorded == "" || replayed == "" || recorded == replayed {
		return ShapeMismatchReport{}, false
	}
	return ShapeMismatchReport{
		Type: "workflow_history_shape_mismatch", HistorySequence: err.HistorySequence,
		Recorded: recorded, Replayed: replayed,
	}, true
}

func replayCommandName(kind string) string {
	switch kind {
	case "activity":
		return "schedule_activity"
	case "timer":
		return "start_timer"
	case "signal":
		return "open_signal_wait"
	case "condition wait":
		return "open_condition_wait"
	case "side effect":
		return "record_side_effect"
	case "continue_as_new":
		return "continue_as_new"
	default:
		return ""
	}
}

func shapeMismatch(sequence int, expected, recorded, reason, detail string, source workflowcontext.Source) *ShapeMismatch {
	return &ShapeMismatch{
		Sequence: sequence, Expected: expected, Recorded: recorded,
		File: source.File, Line: source.Line, Reason: reason, detail: detail,
	}
}

type workflowPanicError struct {
	value any
	stack string
}

func (err *workflowPanicError) Error() string {
	return fmt.Sprintf("workflow handler panicked: %v", err.value)
}

type historyEvent struct {
	ID        string          `json:"id"`
	TaskID    json.RawMessage `json:"workflow_task_id,omitempty"`
	CommandID string          `json:"workflow_command_id,omitempty"`
	Sequence  int             `json:"sequence"`
	Kind      string          `json:"event_type"`
	Recorded  time.Time       `json:"recorded_at"`
	Payload   json.RawMessage `json:"payload"`
}

type workflowCommand struct {
	workflowPatchMarker
	parallelGroup
	*selectionReceipt
	updateCommand
	conditionFields
	localActivityFields
	*serviceOperationFields
	metadataFields
	childTimeouts
	WorkflowStream *workflowStreamDirective `json:"workflow_stream,omitempty"`
	workflowcontext.ActivityTimeouts
	TaskQueue          string                               `json:"queue,omitempty"`
	RetryPolicy        *workflowcontext.ActivityRetryPolicy `json:"retry_policy,omitempty"`
	CancellationPolicy string                               `json:"cancellation_policy,omitempty"`
	WorkerSession      *workflowcontext.WorkerSession       `json:"worker_session,omitempty"`
	ParentClosePolicy  string                               `json:"parent_close_policy,omitempty"`
	Type               string                               `json:"type"`
	Sequence           int                                  `json:"sequence,omitempty"`
	DelaySeconds       int64                                `json:"delay_seconds,omitempty"`
	ActivityType       string                               `json:"activity_type,omitempty"`
	WorkflowType       string                               `json:"workflow_type,omitempty"`
	SignalName         string                               `json:"signal_name,omitempty"`
	ConditionID        string                               `json:"condition_wait_id,omitempty"`
	Satisfied          bool                                 `json:"satisfied,omitempty"`
	InputReceipt       int                                  `json:"input_receipt_sequence,omitempty"`
	Arguments          *avroEnvelope                        `json:"arguments,omitempty"`
	TargetWorkflowID   string                               `json:"workflow_id,omitempty"`
	TargetRunID        string                               `json:"run_id,omitempty"`
	Result             *avroEnvelope                        `json:"result,omitempty"`
	Exception          *failure.Application                 `json:"exception,omitempty"`
	// FailedStep and FailedActivity name the activity whose failure a
	// fail_workflow command reports, so the Server can redrive the run.
	FailedStep     int    `json:"failed_step_sequence,omitempty"`
	FailedActivity string `json:"failed_activity_execution_id,omitempty"`
	// TargetBuild selects a continue-as-new successor's build.
	TargetBuild string `json:"target_build,omitempty"`
	scopeCommand
	source workflowcontext.Source
}

type replayStep struct {
	id                      string
	selection               selectionMember
	selectionHistory        *selectionHistory
	parallelBarrier         parallelBarrierMember
	requiresGroupInput      bool
	groupCancelled          bool
	parallelCondition       parallelConditionMember
	parallelOpenTurn        int
	delay                   int64
	historySeq              int
	resolved                time.Time
	openedAt                int
	resolvedAt              int
	resumeTurn              int
	updates                 []*workflowUpdateOutcome
	activity                *activityStep
	child                   *childStep
	sideEffect              *sideEffectStep
	external                *externalSignalStep
	service                 *serviceCallStep
	patch                   *workflowPatchMarker
	numericVersion          bool
	metadata                *metadataStep
	signal                  *signalStep
	condition               *conditionStep
	cancellation            *cancellationReplay
	timerFireAt             time.Time
	cancelledBeforeSchedule bool
	// scope is the cancellation scope an activity, timer or child joined.
	// It is empty at the root.
	scope     string
	scopeStep *scopeStep
	// scopeDelivery is the scope whose cancellation was delivered at this
	// operation, and scopeKind the call kind of an unscheduled boundary.
	scopeDelivery *scopeRecord
	scopeKind     string
	scopeStopped  bool
	// waitStop is the scope whose delivery cancelled this signal or
	// condition wait.
	waitStop *scopeRecord
}

type activityStep struct {
	name              string
	inlineArguments   string
	recordedArguments *avro.Value
	argumentsUnread   bool
	schedule          activitySchedule
	attempt           string
	previousAttempt   string
	result            avro.Value
	resultSequence    int
	failure           *durableworkflow.ActivityError
	stop              *activityStopHistory
	// reused marks a completion a redrive copied without its arguments or
	// options.
	reused bool
	// local marks an activity the workflow worker ran and recorded with its
	// task (execution_mode local).
	local bool
	// started counts the attempts history records as started.
	started int
	// lateOutcome marks a scoped abandon activity whose outcome history
	// records after its scope's delivery.
	lateOutcome bool
}

type replayResult struct {
	command               *workflowCommand
	prefix                []workflowCommand
	err                   error
	workflowReturnedError bool
	// failedActivity is the step whose activity failure the workflow
	// returned, when it returned one.
	failedActivity     *activityFailureBoundary
	cancellationIntent *cancellationBoundary
	scopeIntent        *scopeIntent
	preparedIntent     *preparedIntent
	skipReport         bool
	observation        workflow.ReadOnlyContext
	// messages is what the completion reports about message streams.
	messages messageStreamCompletion
}

type workflowReplay struct {
	taskContext         context.Context
	steps               []replayStep
	historySize         int
	cursor              int
	now                 time.Time
	fault               error
	suspended           bool
	yielded             chan *workflowCommand
	unwind              chan struct{}
	watch               *workflowWatch
	offline             bool
	observing           bool
	awaitsDelivery      map[string]bool // signals received and not yet delivered
	observedRequest     int             // the pending request for the run's cancellation
	cancelledSteps      int             // steps ended by stepAfterDelivery at cancelledStepsAt
	cancelledStepsAt    int
	embeddedHistory     bool
	payloadLimits       workerPayloadLimits
	reader              replayPayloadReader
	sideEffectBytes     int
	patchDecisions      map[string]bool
	versionDecisions    map[string]int
	computingSideEffect bool
	evaluatingCondition bool
	runningParallel     bool
	nextCondition       uint64
	nextParallel        uint64
	conditionBindings   []interop.ConditionBinding
	anchorConditions    bool
	opensInputClock     bool // new condition waits are v2
	conditionUpdateWait string
	prefix              []workflowCommand
	updateHandlers      map[string]registeredHandler[workflow.Context]
	signalHandlers      map[string]registeredHandler[workflow.Context]
	deliveries          []*signalDelivery
	claimedUpdate       *acceptedWorkflowUpdate
	operationContext    workflow.ReadOnlyContext
	identity            workflowcontext.Identity
	turns               []workflowTaskTurn
	turnIndex           int
	behaviorFlags       *replayBehaviorFlags
	patchStates         map[string]stagedPatchState
	stagedPatchIDs      map[string]struct{}
	logHandler          slog.Handler
	logGate             *workflowLogGate
	cancellation        *cancellationReplay
	cancellationApplied bool
	cancellationIntent  *cancellationBoundary
	cancelSelections    []*selectionHistory

	cooperativeCancellation bool
	timerSelection          bool
	selectionPairs          selectionPairs
	externalSignals         bool
	serviceOperations       bool

	scopes             *scopeHistory
	cancellationScopes *cancellationScopeCapability
	scopeDelivery      bool
	scopeIntent        *scopeIntent
	operationScope     string
	handlerRequests    map[int]bool
	updateRequests     []workflowCommand
	scheduleOrigin     *workflowcontext.ScheduleOrigin
	// local runs local activities at the frontier. It is nil when the worker
	// did not opt in, and in offline and observing replays.
	local localRunner
	// prepared is the claim's prepared local support, or nil, and
	// preparedIntent the prepared local work the claim must do next.
	prepared       *preparedLocalSupport
	preparedIntent *preparedIntent
	// streamIdentity is the claim's durable command identity, from which
	// stream items derive idempotency keys. streamOrdinal counts the run's
	// stream directives in this replay.
	streamIdentity   string
	streamOrdinal    int
	streamDirectives bool
	// metadata records which memo and search attribute upserts the worker
	// negotiated with the Server.
	metadata metadataCapabilities
	// targetBuild is set when the registration may send a continue-as-new
	// target build.
	targetBuild bool
	// inbox holds the run's inbound message streams, and messageStreams
	// records whether the worker negotiated them.
	inbox          *streamInbox
	messageStreams bool
	// historyBudget is the live workflow task's history budget reading.
	historyBudget *historyBudgetRecord
	// children records the child workflow options the Server advertises.
	children childCapabilities
	// groupPolicies lists the parallel group failure policies the worker
	// registered.
	groupPolicies []string
}

type replayOptions struct {
	logger              *slog.Logger
	watch               *workflowWatch
	offline             bool
	closedFailure       bool
	embeddedHistory     bool
	signal              *claimedSignal
	payloadLimits       workerPayloadLimits
	behaviorFlags       *replayBehaviorFlags
	updateHandlers      map[string]registeredHandler[workflow.Context]
	signalHandlers      map[string]registeredHandler[workflow.Context]
	anchorConditions    bool
	opensInputClock     bool // new condition waits are v2
	conditionUpdateWait string
	conditionBindings   []interop.ConditionBinding
	readConditionClock  bool
	updateID            string
	runID               string
	reader              replayPayloadReader
	turnPlan            *replayTurnPlan
	stagedPatchIDs      map[string]struct{} // the worker's SupportedPatchIDs
	cancellation        *cancellationReplay
	continuation        *recordedContinuation
	observeContext      bool
	closingTask         string

	cooperativeCancellation bool
	timerSelection          bool
	selectionPairs          selectionPairs
	externalSignals         bool
	serviceOperations       bool

	// cancellationScopes is the Server's scope capability, and scopeDelivery
	// lets a live claim prepare and deliver scope cancellations.
	cancellationScopes *cancellationScopeCapability
	scopeDelivery      bool
	scopeHistory       *scopeHistory
	local              localRunner
	prepared           *preparedLocalSupport
	streamIdentity     string
	streamDirectives   bool
	metadata           metadataCapabilities
	targetBuild        bool
	historyBudget      *historyBudgetRecord
	children           childCapabilities
	groupPolicies      []string
	// identity is the run's workflow and run ID that workflow code reads.
	identity workflowcontext.Identity
	// messageStreams records whether the worker negotiated message streams.
	messageStreams bool
}

func replayWorkflow(ctx context.Context, history []historyEvent, start time.Time, input []byte, handler registeredHandler[workflow.Context], watch *workflowWatch) (replayResult, bool) {
	return runWorkflowReplay(ctx, history, start, input, handler, replayOptions{watch: watch})
}

func runWorkflowReplay(ctx context.Context, history []historyEvent, start time.Time, input []byte, handler registeredHandler[workflow.Context], options replayOptions) (replayResult, bool) {
	if options.closingTask == "" && len(history) != 0 {
		tail := history[len(history)-1]
		options.closingTask = workflowClosingTask(tail.Kind, tail.TaskID)
	}
	commands := history
	if options.turnPlan != nil && options.turnPlan.readOnly && len(history) != 0 {
		switch history[len(history)-1].Kind {
		case "WorkflowCompleted", "WorkflowFailed", "WorkflowContinuedAsNew", "WorkflowTerminated", "WorkflowTimedOut", "WorkflowCancelled":
			options.closedFailure = history[len(history)-1].Kind == "WorkflowFailed"
			commands = history[:len(history)-1]
		}
	} else if options.turnPlan != nil && options.turnPlan.current == nil {
		if len(history) == 0 {
			return replayResult{err: errors.New("tracked workflow replay requires a recorded outcome")}, false
		}
		switch history[len(history)-1].Kind {
		case "WorkflowCompleted", "WorkflowFailed":
			commands = history[:len(history)-1]
		case "WorkflowContinuedAsNew":
			if options.continuation == nil {
				return replayResult{err: errors.New("tracked workflow replay requires a recorded continuation")}, false
			}
			commands = history[:len(history)-1]
		case "WorkflowCancelled":
			if options.cancellation == nil {
				return replayResult{err: errors.New("tracked workflow replay requires a recorded cancellation")}, false
			}
			commands = history[:len(history)-1]
		case "WorkflowTimedOut":
			// Only a worker's timeout cleanup outcome has a workflow outcome
			// to compare.
			if options.cancellation == nil || options.cancellation.cause.Cause != workflow.CancellationTimeout {
				return replayResult{err: errors.New("tracked workflow replay requires a recorded timeout cleanup")}, false
			}
			commands = history[:len(history)-1]
		default:
			return replayResult{err: errors.New("tracked workflow replay requires a recorded outcome")}, false
		}
	}
	recorded, err := collectWorkflowHistory(ctx, commands, options)
	if err != nil {
		return replayResult{err: err}, false
	}
	steps := recorded.steps
	update, err := bindWorkflowUpdates(ctx, commands, steps, options.runID, options.updateID, options.reader)
	if err != nil {
		return replayResult{err: err}, false
	}
	if err := options.behaviorFlags.validate(); err != nil {
		return replayResult{err: err}, false
	}
	r := workflowReplay{
		taskContext: ctx, steps: steps, now: start, historySize: len(commands),
		yielded: make(chan *workflowCommand), unwind: make(chan struct{}),
		watch: options.watch, offline: options.offline, observing: options.observeContext,
		payloadLimits: options.payloadLimits, reader: options.reader,
		behaviorFlags:   options.behaviorFlags,
		embeddedHistory: options.embeddedHistory,
		updateHandlers:  options.updateHandlers, claimedUpdate: update,
		signalHandlers: options.signalHandlers, deliveries: recorded.deliveries, anchorConditions: options.anchorConditions, opensInputClock: options.opensInputClock,
		conditionUpdateWait: options.conditionUpdateWait, conditionBindings: options.conditionBindings,
		cancellation: options.cancellation, cooperativeCancellation: options.cooperativeCancellation,
		timerSelection: options.timerSelection, selectionPairs: options.selectionPairs, externalSignals: options.externalSignals,
		serviceOperations: options.serviceOperations,
		scopes:            recorded.scopes, cancellationScopes: options.cancellationScopes, scopeDelivery: options.scopeDelivery,
		local: options.local, prepared: options.prepared, streamIdentity: options.streamIdentity, streamDirectives: options.streamDirectives,
		awaitsDelivery: undeliveredSignals(commands, options.signal),
		identity:       options.identity, metadata: options.metadata, targetBuild: options.targetBuild,
		historyBudget: options.historyBudget,
		children:      options.children,
		groupPolicies: options.groupPolicies,
	}
	if r.observing && r.cancellation != nil && r.cancellation.delivery == 0 {
		// The workflow doesn't know of the request before its delivery, and
		// an observation can't ask for that. It reads the state at the wait.
		r.observedRequest, r.cancellation = r.cancellation.request, nil
	}
	if origin, ok := scheduleOrigin(commands); ok {
		r.scheduleOrigin = &origin
	}
	r.inbox, r.messageStreams = seedStreamInbox(ctx, options.reader, commands), options.messageStreams
	for _, step := range steps {
		if step.selection.index == 0 && step.selectionHistory != nil && step.selectionHistory.cancelledAt != 0 {
			r.cancelSelections = append(r.cancelSelections, step.selectionHistory)
		}
	}
	r.stagedPatchIDs = options.stagedPatchIDs
	if options.turnPlan != nil {
		if err := options.turnPlan.bind(history, steps, recorded.deliveries...); err != nil {
			return replayResult{err: err}, false
		}
		r.turns = options.turnPlan.projection.Turns
		r.patchStates = options.turnPlan.patches
	}
	if options.logger != nil && !options.offline && (options.turnPlan == nil || !options.turnPlan.readOnly) {
		r.logHandler = options.logger.Handler()
		r.logGate = &workflowLogGate{task: ctx}
		r.refreshWorkflowLogging()
	}
	defer r.watch.stop()
	done := make(chan replayResult, 1)
	go func() {
		result := replayResult{err: errors.New("workflow coroutine ended without returning")}
		defer func() {
			value := recover()
			switch {
			case r.fault != nil:
				result = replayResult{err: r.fault}
			case r.suspended:
				// A durable command has already been selected. The callback's
				// subsequent unwinding cannot replace it.
				result = replayResult{}
			case value != nil:
				result = replayResult{err: &workflowPanicError{value: value, stack: string(debug.Stack())}}
			}
			r.stopWorkflowLogging()
			done <- result
		}()
		result = r.invoke(input, handler)
	}()

	select {
	case result := <-done:
		close(r.unwind)
		result.prefix = r.prefix
		result.observation = r.observationView()
		result.messages = r.inbox.completion()
		return result, false
	case command := <-r.yielded:
		close(r.unwind)
		select {
		case result := <-done:
			if result.err != nil {
				return result, false
			}
			return replayResult{
				command: command, prefix: r.prefix, cancellationIntent: r.cancellationIntent, scopeIntent: r.scopeIntent,
				preparedIntent: r.preparedIntent,
				observation:    r.observationView(),
				messages:       r.inbox.completion(),
			}, false
		case <-ctx.Done():
			return replayResult{err: ctx.Err()}, true
		}
	case <-ctx.Done():
		close(r.unwind)
		return replayResult{err: ctx.Err()}, true
	}
}

// observationView is the state a query or update validator observes: the
// last operation's values, the replayed clock and the run's identity.
func (r *workflowReplay) observationView() workflow.ReadOnlyContext {
	view := workflowcontext.Snapshot(workflowcontext.ReadOnlyContext(r.operationContext), r.now)
	return workflow.ReadOnlyContext(workflowcontext.ViewWithIdentity(view, r.identity))
}

func (r *workflowReplay) invoke(input []byte, handler registeredHandler[workflow.Context]) replayResult {
	ctx := workflowcontext.WithRuntime(func() time.Time { return r.now }, r.sleep, r.callActivity, r.continueAsNew, r.sideEffect, r.awaitSignal, r.watch.pause)
	ctx = workflowcontext.WithIdentity(ctx, r.identity)
	ctx = workflowcontext.WithOfflineReplay(ctx, r.offline)
	if r.scheduleOrigin != nil {
		ctx = workflowcontext.WithScheduleOrigin(ctx, *r.scheduleOrigin)
	}
	ctx = workflowcontext.WithInterruption(ctx, func() bool { return r.suspended || r.fault != nil })
	if r.logHandler != nil {
		ctx = workflowcontext.WithLogger(ctx, r.logGate.logger(r.logHandler))
	}
	ctx = workflowcontext.WithScopeRuntime(ctx, r.scopeRuntime())
	ctx = workflowcontext.WithConditionRuntime(ctx, r.awaitCondition)
	ctx = workflowcontext.WithChildRuntime(ctx, r.callChildWorkflow)
	ctx = workflowcontext.WithLocalActivityRuntime(ctx, r.callLocalActivity)
	ctx = workflowcontext.WithStreamRuntime(ctx, r.emitStream)
	ctx = workflowcontext.WithExternalSignalRuntime(ctx, r.signalExternal)
	ctx = workflowcontext.WithServiceOperationRuntime(ctx, r.callServiceOperation)
	ctx = workflowcontext.WithMetadataRuntime(ctx, r.upsertMetadata)
	ctx = workflowcontext.WithMessageRuntime(ctx, r.receiveMessages)
	ctx = workflowcontext.WithHistoryBudgetRuntime(ctx, r.readHistoryBudget)
	ctx = workflowcontext.WithParallelRuntime(ctx, r.parallel)
	ctx = workflowcontext.WithSelectionRuntime(ctx, r.selectMembers)
	ctx = workflowcontext.WithPatchRuntime(ctx, func(id string, source workflowcontext.Source) (bool, error) {
		var turn workflowTaskTurn
		if len(r.turns) != 0 {
			turn = r.turns[r.turnIndex]
		}
		return r.stagedPatch(id, turn, r.patchState(id), source)
	})
	ctx = workflowcontext.WithGetVersionRuntime(ctx, r.getVersion)
	ctx = workflowcontext.WithContinuationRuntime(ctx, r.continueAsNewWith)
	if r.offline && len(r.turns) == 0 {
		ctx = workflowcontext.WithVersionReader(ctx, r.readRecordedVersion)
	}
	if r.observing || len(r.updateHandlers) != 0 || r.claimedUpdate != nil {
		ctx = workflowcontext.ObserveOperations(ctx, func(view workflowcontext.ReadOnlyContext) {
			// Deferred workflow code may still try to call SDK operations while unwinding.
			if !r.suspended {
				r.operationContext = workflow.ReadOnlyContext(view)
			}
		})
	}
	result, err := handler.execute(workflow.Context(ctx), input, r.watch.run)
	if r.fault != nil || r.suspended {
		return replayResult{}
	}
	if r.cancellation != nil && r.cancellation.delivery != 0 && !r.cancellationApplied {
		return replayResult{err: errors.New("workflow did not reach its recorded cancellation boundary")}
	}
	if r.nextSelectionCancellation() != nil {
		return replayResult{err: errors.New("workflow returned without replaying a recorded selection cancellation")}
	}
	if err != nil {
		// Entry-argument decoding and result encoding are payload faults,
		// not workflow outcomes. They stay task failures.
		var inputError *handlerInputError
		var outputError *handlerOutputError
		returned := !errors.As(err, &inputError) && !errors.As(err, &outputError)
		result := replayResult{err: err, workflowReturnedError: returned && r.cursor == len(r.steps) && r.claimedUpdate == nil}
		if result.workflowReturnedError {
			result.failedActivity = r.failedActivity(err)
		}
		return result
	}
	if r.cursor != len(r.steps) {
		site := workflowcontext.Source{File: handler.site.File, Line: handler.site.Line}
		return replayResult{err: shapeMismatch(r.cursor+1, "completion", r.steps[r.cursor].kind(),
			"recorded_commands_unconsumed", "workflow returned with unmatched command history", site)}
	}
	if r.claimedUpdate != nil {
		return replayResult{err: errors.New("workflow completed before reconstructing the update's wait")}
	}
	return replayResult{command: &workflowCommand{
		Type: "complete_workflow", Result: &avroEnvelope{Codec: "avro", Blob: base64.StdEncoding.EncodeToString(result)},
	}}
}

func (r *workflowReplay) sleep(duration time.Duration, source workflowcontext.Source) error {
	if err := r.canRun(); err != nil {
		return err
	}
	scope := r.takeScope()
	delay, err := r.timerDelay(duration)
	if err != nil {
		r.fault = err
		return err
	}
	if err := r.scopeMember(scope, "timer"); err != nil {
		return err
	}
	if err := r.beforeSchedule("timer", scope, source); err != nil {
		return err
	}
	if r.cursor == len(r.steps) {
		return r.yield(&workflowCommand{
			Type: "start_timer", Sequence: r.nextSequence(), DelaySeconds: delay, source: source, scopeCommand: memberScope(scope),
		})
	}

	step := r.steps[r.cursor]
	if step.selectionHistory != nil {
		return r.wrongCommand("timer", "activity/timer selection", source)
	}
	if step.parallelBarrier.base != 0 {
		return r.wrongCommand("timer", "parallel timers", source)
	}
	if step.kind() != "timer" {
		return r.wrongCommand("timer", step.kind(), source)
	}
	if err := r.sameScope(step, scope, "timer", source); err != nil {
		return err
	}
	if step.delay != delay {
		r.fault = shapeMismatch(r.cursor+1, fmt.Sprintf("timer with %ds delay", delay), fmt.Sprintf("timer with %ds delay", step.delay),
			"timer_delay_mismatch", "workflow changed delay", source)
		return r.fault
	}
	if err := r.atWait(step, "timer", source); err != nil {
		return err
	}
	if step.resolved.IsZero() {
		return r.yield(nil)
	}
	return r.advance(step.resolved)
}

func (r *workflowReplay) timerDelay(duration time.Duration) (int64, error) {
	remainder := duration % time.Second
	if duration <= 0 || (remainder != 0 && !r.hasBehaviorFlag(timerCeilBehaviorFlag)) {
		return 0, errors.New("workflow timer requires a positive whole-second duration")
	}
	seconds := int64(duration / time.Second)
	if remainder != 0 {
		seconds++
	}
	return seconds, nil
}

func (r *workflowReplay) callActivity(name, arguments string, options workflowcontext.ActivityOptions, destination any, source workflowcontext.Source) error {
	if err := r.canRun(); err != nil {
		return err
	}
	scope := r.takeScope()
	if err := r.scopeMember(scope, "activity"); err != nil {
		return err
	}
	if err := r.scopePolicy(scope, "activity", options.CancellationPolicy); err != nil {
		return err
	}
	if err := r.beforeSchedule("activity", scope, source); err != nil {
		return err
	}
	if r.cursor == len(r.steps) {
		if options.CancellationPolicy != "" && !r.cooperativeCancellation && !r.offline {
			r.fault = errors.New("activity cancellation policy requires a negotiated cooperative worker")
			return r.fault
		}
		command := activityCommand(name, arguments, options, source)
		command.Sequence = r.nextSequence()
		command.scopeCommand = memberScope(scope)
		return r.yield(&command)
	}
	step := r.steps[r.cursor]
	if step.selectionHistory != nil {
		return r.wrongCommand("activity", "activity/timer selection", source)
	}
	if step.parallelBarrier.base != 0 {
		return r.wrongCommand("activity", "parallel activities", source)
	}
	if step.activity == nil || step.activity.local {
		return r.wrongCommand("activity", step.kind(), source)
	}
	if err := r.sameScope(step, scope, "activity", source); err != nil {
		return err
	}
	activity := step.activity
	if !activity.matches(name, options) {
		r.fault = shapeMismatch(r.cursor+1, "activity", "activity", "activity_identity_mismatch",
			"workflow changed the activity type or options", source)
		return r.fault
	}
	if err := r.checkArguments(activity, "activity", r.cursor+1, arguments, source); err != nil {
		return err
	}
	// A scoped abandon activity that finished before its scope's delivery
	// returns its outcome (Server #1808).
	if !step.abandonedOutcomeFirst() {
		if err := r.atWait(step, "activity", source); err != nil {
			return err
		}
	}
	if step.resolved.IsZero() {
		return r.yield(nil)
	}
	if activity.failure != nil {
		if err := r.advance(step.resolved); err != nil {
			return err
		}
		return activity.failure
	}
	if err := r.decodeActivityResult(activity, destination); err != nil {
		return err
	}
	return r.advance(step.resolved)
}

func activityCommand(name, arguments string, options workflowcontext.ActivityOptions, source workflowcontext.Source) workflowCommand {
	return workflowCommand{
		Type: "schedule_activity", ActivityType: name,
		Arguments: &avroEnvelope{Codec: "avro", Blob: arguments}, TaskQueue: options.TaskQueue,
		ActivityTimeouts: options.ActivityTimeouts, RetryPolicy: options.RetryPolicy,
		CancellationPolicy: options.CancellationPolicy, WorkerSession: options.WorkerSession, source: source,
	}
}

func (activity *activityStep) matches(name string, options workflowcontext.ActivityOptions) bool {
	if activity.reused {
		return activity.name == name
	}
	return activity.name == name && activity.schedule.matches(options)
}

func (r *workflowReplay) decodeActivityResult(activity *activityStep, destination any) error {
	if err := activity.result.Decode(destination); err != nil {
		r.fault = &workflowHistoryDecodeError{
			event: "ActivityCompleted", sequence: activity.resultSequence, reason: "payload_type_mismatch", cause: err,
		}
		return r.fault
	}
	return nil
}

func (r *workflowReplay) canRun() error {
	if err := r.canExecute(); err != nil {
		return err
	}
	if next := r.nextSelectionCancellation(); next != nil && next.cancelCursor <= r.cursor &&
		(len(r.turns) == 0 || next.cancelTurn <= r.turnIndex) {
		r.fault = errors.New("workflow advanced past its recorded selection cancellation")
	}
	return r.fault
}

func (r *workflowReplay) canExecute() error {
	if r.suspended {
		return errWorkflowSuspended
	}
	if r.computingSideEffect && r.fault == nil {
		r.fault = errors.New("side effect callbacks cannot issue workflow commands")
	}
	if r.evaluatingCondition && r.fault == nil {
		r.fault = errors.New("condition predicates cannot issue workflow commands")
	}
	if r.runningParallel && r.fault == nil {
		r.fault = errors.New("parallel workflow branches must use their supplied context")
	}
	return r.fault
}

func (r *workflowReplay) nextSequence() int {
	authored := 0
	for _, command := range r.prefix {
		// These commands settle an existing wait without opening a sequence.
		if command.Type != "resolve_condition_wait" && command.Type != cancelSelectionCommand {
			authored++
		}
	}
	return r.cursor + authored + 1
}

func (r *workflowReplay) continueAsNew(arguments string, source workflowcontext.Source) error {
	return r.continueAsNewWith(arguments, workflowcontext.ContinuationOptions{}, source)
}

func (r *workflowReplay) continueAsNewWith(arguments string, options workflowcontext.ContinuationOptions, source workflowcontext.Source) error {
	if err := r.canRun(); err != nil {
		return err
	}
	if r.cursor != len(r.steps) {
		return r.wrongCommand("continue_as_new", r.steps[r.cursor].kind(), source)
	}
	if options.TargetBuild != "" && !r.offline && !r.observing && !r.targetBuild {
		r.fault = errors.New("a continue-as-new target build requires a registration that the Server acknowledged with continue_as_new_target_build")
		return r.fault
	}
	return r.yield(&workflowCommand{
		Type: "continue_as_new", Sequence: r.nextSequence(),
		Arguments: &avroEnvelope{Codec: "avro", Blob: arguments}, source: source,
		WorkflowType: options.WorkflowType, TaskQueue: options.Queue, TargetBuild: options.TargetBuild,
	})
}

func (r *workflowReplay) wrongCommand(authored, recorded string, source workflowcontext.Source) error {
	fault := shapeMismatch(r.cursor+1, authored, recorded, "recorded_command_mismatch",
		fmt.Sprintf("workflow authored %s but history has %s", authored, recorded), source)
	fault.HistorySequence = r.steps[r.cursor].openedAt
	r.fault = fault
	return fault
}

func (step replayStep) kind() string {
	if step.scopeDelivery != nil && step.cancelledBeforeSchedule {
		return scopeOperationKind(step.scopeKind)
	}
	if step.cancelledBeforeSchedule {
		return step.cancellation.Kind
	}
	if step.scopeStep != nil {
		if step.scopeStep.request {
			return "scope cancellation request"
		}
		return "cancellation scope"
	}
	if step.activity != nil && step.activity.local {
		return "local activity"
	}
	if step.activity != nil {
		return "activity"
	}
	if step.child != nil {
		return "child workflow"
	}
	if step.sideEffect != nil {
		return "side effect"
	}
	if step.external != nil {
		return "external signal"
	}
	if step.service != nil {
		return "service operation"
	}
	if step.patch != nil {
		return "version marker"
	}
	if step.metadata != nil {
		return step.metadata.kind()
	}
	if step.signal != nil {
		return "signal"
	}
	if step.condition != nil {
		return "condition wait"
	}
	return "timer"
}

func (r *workflowReplay) advance(resolved time.Time) error {
	if err := r.applyRecordedUpdates(); err != nil {
		return err
	}
	return r.advanceAfterUpdates(resolved)
}

func (r *workflowReplay) advanceAfterUpdates(resolved time.Time) error {
	if resolved.Before(r.now) {
		r.fault = errors.New("command history moved the replay clock backwards")
		return r.fault
	}
	if len(r.turns) != 0 {
		r.turnIndex = r.steps[r.cursor].resumeTurn
	}
	r.now = resolved
	r.advanceReplayCursor()
	return nil
}

func (r *workflowReplay) yield(command *workflowCommand) error {
	if err := r.applyRecordedUpdates(); err != nil {
		return err
	}
	return r.yieldAfterUpdates(command)
}

func (r *workflowReplay) yieldAfterUpdates(command *workflowCommand) error {
	if r.claimedUpdate != nil {
		if command != nil || r.cursor == len(r.steps) {
			r.fault = errors.New("workflow update requires a recorded open durable wait")
			return r.fault
		}
		// The input belongs to the caller. Refuse this update on the
		// original fence while allowing the workflow to continue.
		result, fault := r.applyWorkflowUpdate(*r.claimedUpdate, r.payloadLimits.payload(), true)
		var referenceFailure *payloadReferenceReadError
		if fault != nil && errors.As(fault, &referenceFailure) {
			r.fault = fault
			return r.fault
		}
		if r.fault != nil {
			return r.fault
		}
		command = result
		if result != nil && result.Type == "complete_update" {
			r.prefix = append(r.prefix, r.updateRequests...)
		}
	}
	r.stopWorkflowLogging()
	r.suspended = true
	select {
	case r.yielded <- command:
		<-r.unwind
	case <-r.unwind:
	}
	return errWorkflowSuspended
}

// activityFailureBoundary identifies the activity step whose recorded
// failure the workflow returned.
type activityFailureBoundary struct {
	sequence    int
	executionID string
}

// failedActivity finds the step whose recorded activity failure err holds.
// Native records the step on WorkflowFailed only when that failure is the
// run's last event, which makes the run redrivable from it.
func (r *workflowReplay) failedActivity(err error) *activityFailureBoundary {
	var failure *durableworkflow.ActivityError
	if !errors.As(err, &failure) || failure.ActivityExecutionID == "" {
		return nil
	}
	for index := r.cursor - 1; index >= 0; index-- {
		if activity := r.steps[index].activity; activity != nil && activity.failure == failure {
			return &activityFailureBoundary{sequence: index + 1, executionID: failure.ActivityExecutionID}
		}
	}
	return nil
}
