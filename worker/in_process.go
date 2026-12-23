package worker

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/internal/names"
	"go.durable-workflow.com/sdk/internal/workflowcontext"
	"go.durable-workflow.com/sdk/worker/internal/failure"
)

// InProcessRun contains a typed workflow result and a synthetic history. Complete
// histories support ReplayExport and ReplayDirectory. If execution stops before
// the workflow finishes, History contains the recorded prefix for inspection.
// Result is meaningful only when a workflow completes successfully.
type InProcessRun[Out any] struct {
	Result  Out
	History []byte
}

// RunWorkflowInProcess runs the worker's replay engine with a virtual clock
// and the caller's activity fakes. Give each parallel test its own Registry.
//
// It supports activities, local activities, sequential timers, SideEffect,
// UpsertMemo and UpsertSearchAttributes. Patched and GetVersion decide as they
// do for a new run. Any other step, such as a child workflow, a signal, Parallel
// or Select, returns an error that names it. Test those against a Server with
// the workflowtest module.
//
// If a fake returns an error, it runs again as the call's retry policy says,
// and the waiting time passes on the virtual clock. The last error reaches the
// workflow as a [durableworkflow.ActivityError], as it does on a Server. Fakes take no time,
// so an activity's deadlines never pass.
//
// An error returned by the workflow fails the run, and the run's History
// records that failure. Errors after the workflow starts also return the
// history recorded so far.
func RunWorkflowInProcess[In, Out any](
	ctx context.Context, registry *Registry, ref dw.WorkflowRef[In, Out], input In, startTime time.Time,
) (run InProcessRun[Out], runErr error) {
	startTime = startTime.UTC()
	if startTime.IsZero() || startTime.Year() < 1 || startTime.Year() > 9999 {
		return run, errors.New("in-process workflow requires a serializable start time")
	}
	registered, err := registry.declaration()
	if err != nil {
		return run, err
	}
	workflowType := names.TrimWire(ref.Name())
	handler, found := registered.WorkflowHandlers[workflowType]
	if !found {
		return run, fmt.Errorf("in-process workflow %q is not registered", workflowType)
	}
	value, err := avro.ValueOf(input)
	if err != nil {
		return run, fmt.Errorf("encode in-process workflow input: %w", err)
	}
	frame, err := avro.EncodeValue(value)
	if err != nil {
		return run, fmt.Errorf("encode in-process workflow input frame: %w", err)
	}
	argumentBlob, err := avro.EncodeBlob(avro.Array(value))
	if err != nil {
		return run, fmt.Errorf("encode in-process workflow argument envelope: %w", err)
	}
	if err := ctx.Err(); err != nil {
		return run, err
	}
	ctx, cancel := replayExecutionContext(ctx)
	defer cancel()
	now := startTime
	runID := inProcessRunID(workflowType, startTime, argumentBlob)
	identity := workflowcontext.Identity{WorkflowID: runID, RunID: runID}
	history := inProcessHistory{fakeErrors: map[string]error{}}
	started := map[string]string{"workflow_type": workflowType}
	if err := history.record("StartAccepted", now, started); err != nil {
		return run, err
	}
	if err := history.record("WorkflowStarted", now, started); err != nil {
		return run, err
	}
	defer func() {
		if runErr == nil || run.History != nil || history.events[len(history.events)-1].Kind == "WorkflowCompleted" {
			return
		}
		prefix, err := history.export(workflowType, startTime, argumentBlob, "", nil)
		if err != nil {
			runErr = errors.Join(runErr, err)
			return
		}
		run.History = prefix
	}()
	for {
		if err := ctx.Err(); err != nil {
			return run, err
		}
		local := &inProcessLocal{ctx: ctx, registered: registered, fakeErrors: history.fakeErrors, offset: history.nextSequence()}
		replayed, _ := runWorkflowReplay(ctx, history.events, startTime, frame, handler, replayOptions{
			local: local, identity: identity, metadata: metadataCapabilities{memo: true, attributes: true},
		})
		if replayed.err != nil {
			if !replayed.workflowReturnedError {
				return run, replayed.err
			}
			if err := history.recordPrefix(now, replayed.prefix); err != nil {
				return run, errors.Join(replayed.err, err)
			}
			report := workflowRunFailure(replayed.err)
			run.History, err = history.export(workflowType, startTime, argumentBlob, "", &report)
			if err != nil {
				return run, errors.Join(replayed.err, err)
			}
			return run, history.withFakeError(replayed.err)
		}
		if err := history.recordPrefix(now, replayed.prefix); err != nil {
			return run, err
		}
		if len(replayed.prefix) != 0 && replayed.command == nil {
			// The task ended at a wait after these commands. They are
			// recorded now, so replay again.
			continue
		}
		command := replayed.command
		if command == nil {
			return run, errors.New("in-process workflow reached an unsupported wait or command prefix")
		}
		switch command.Type {
		case "start_timer":
			now, err = history.fireTimer(now, command)
			if err != nil {
				return run, err
			}
		case "schedule_activity":
			now, err = history.runActivity(ctx, now, command, registered)
			if err != nil {
				return run, err
			}
		case "complete_workflow":
			result, err := base64.StdEncoding.DecodeString(command.Result.Blob)
			if err != nil {
				return run, err
			}
			if err := avro.Unmarshal(result, &run.Result); err != nil {
				return run, fmt.Errorf("decode in-process workflow result: %w", err)
			}
			if err := history.record("WorkflowCompleted", now, map[string]*avroEnvelope{"output": command.Result}); err != nil {
				return run, err
			}
			run.History, err = history.export(workflowType, startTime, argumentBlob, command.Result.Blob, nil)
			return run, err
		default:
			return run, fmt.Errorf("in-process workflow does not support command %q", command.Type)
		}
	}
}

type inProcessHistory struct {
	fakeErrors map[string]error // by attempt ID
	events     []historyEvent
	activities []map[string]any
	timers     []map[string]any
}

func (history *inProcessHistory) record(kind string, at time.Time, payload any) error {
	body, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("record in-process %s: %w", kind, err)
	}
	history.events = append(history.events, historyEvent{
		Sequence: len(history.events) + 1, Kind: kind, Recorded: at, Payload: body,
	})
	return nil
}

func (history *inProcessHistory) fireTimer(at time.Time, command *workflowCommand) (time.Time, error) {
	fired := at.Add(time.Duration(command.DelaySeconds) * time.Second)
	if fired.Year() > 9999 {
		return at, errors.New("in-process workflow timer exceeded the history timestamp range")
	}
	timerID := fmt.Sprintf("timer-%d", command.Sequence)
	fields := map[string]any{
		"sequence": command.Sequence, "timer_id": timerID, "delay_seconds": command.DelaySeconds, "fire_at": fired,
	}
	if err := history.record("TimerScheduled", at, fields); err != nil {
		return at, err
	}
	if err := history.record("TimerFired", fired, fields); err != nil {
		return at, err
	}
	history.timers = append(history.timers, map[string]any{
		"id": timerID, "sequence": command.Sequence, "status": "fired", "delay_seconds": command.DelaySeconds,
		"created_at": at, "fire_at": fired, "fired_at": fired,
	})
	return fired, nil
}

// runActivity runs the fake until it succeeds or its retry policy ends, and
// returns the time after the waits between the attempts.
func (history *inProcessHistory) runActivity(ctx context.Context, at time.Time, command *workflowCommand, registered registryDeclaration) (time.Time, error) {
	handler, found := registered.ActivityHandlers[command.ActivityType]
	if !found {
		return at, fmt.Errorf("no in-process activity fake is registered for %q", command.ActivityType)
	}
	arguments, err := json.Marshal(command.Arguments)
	if err != nil {
		return at, err
	}
	activityID := fmt.Sprintf("activity-%d", command.Sequence)
	fields := map[string]any{
		"sequence": command.Sequence, "activity_type": command.ActivityType,
		"activity_execution_id": activityID,
	}
	schedule := map[string]any{"arguments": command.Arguments}
	if command.TaskQueue != "" {
		schedule["queue"] = command.TaskQueue
	}
	if command.CancellationPolicy != "" {
		schedule["cancellation_policy"] = command.CancellationPolicy
	}
	if command.WorkerSession != nil {
		schedule["worker_session"] = command.WorkerSession
	}
	if command.RetryPolicy != nil || command.ActivityTimeouts != (workflowcontext.ActivityTimeouts{}) {
		var recorded activitySchedule
		if command.RetryPolicy != nil {
			recorded.Policy.ActivityRetryPolicy = *command.RetryPolicy
		}
		recorded.Policy.ActivityTimeouts = command.ActivityTimeouts
		schedule["retry_policy"] = recorded.Policy
	}
	fields["activity"] = schedule
	if err := history.record("ActivityScheduled", at, fields); err != nil {
		return at, err
	}
	delete(fields, "activity")
	activity := map[string]any{
		"id": activityID, "sequence": command.Sequence, "activity_type": command.ActivityType,
		"status": "running", "payload_codec": "avro", "arguments": command.Arguments, "result": nil,
		"created_at": at, "started_at": at, "closed_at": nil,
	}
	history.activities = append(history.activities, activity)
	var attempts []map[string]any
	for number := 1; ; number++ {
		attemptID := inProcessAttemptID("attempt", command.Sequence, number)
		fields["activity_attempt_id"] = attemptID
		if err := history.record("ActivityStarted", at, fields); err != nil {
			return at, err
		}
		attempt := map[string]any{"id": attemptID, "status": "running", "started_at": at, "closed_at": nil}
		attempts = append(attempts, attempt)
		activity["attempts"], activity["attempt_count"], activity["current_attempt_id"] = attempts, number, attemptID
		info := ActivityAttemptInfo{ActivityInfo: ActivityInfo{ExecutionID: activityID, AttemptID: attemptID, AttemptNumber: number}, ActivityType: command.ActivityType}
		result, failed := invokeActivity(context.WithValue(ctx, activityInfoKey{}, info.ActivityInfo), handler,
			&activityClaim{PayloadCodec: "avro", Arguments: arguments}, replayPayloadReader{}, nil, info)
		if err := ctx.Err(); err != nil {
			return at, err
		}
		attempt["closed_at"] = at
		if failed == nil {
			resultPayload := avroEnvelope{Codec: "avro", Blob: base64.StdEncoding.EncodeToString(result)}
			fields["result"] = resultPayload
			activity["status"], activity["result"], activity["closed_at"], attempt["status"] = "completed", resultPayload, at, "completed"
			return at, history.record("ActivityCompleted", at, fields)
		}
		attempt["status"] = "failed"
		history.fakeErrors[attemptID] = failed
		report, retried := inProcessFailure(failed, command.RetryPolicy, number)
		recorded := inProcessFailureFields(fields, attemptID, report)
		if !retried {
			activity["status"], activity["closed_at"] = "failed", at
			return at, history.record("ActivityFailed", at, recorded)
		}
		if err := history.record("ActivityRetryScheduled", at, recorded); err != nil {
			return at, err
		}
		at = at.Add(time.Duration(localBackoff(command.RetryPolicy, number)) * time.Second)
		if at.Year() > 9999 {
			return at, errors.New("in-process workflow retry exceeded the history timestamp range")
		}
	}
}

// withFakeError adds the fake's own error to an activity error that the
// workflow returned, because an ActivityError's text doesn't say what failed.
func (history *inProcessHistory) withFakeError(returned error) error {
	var activity *dw.ActivityError
	if !errors.As(returned, &activity) {
		return returned
	}
	fake := history.fakeErrors[activity.AttemptID]
	if fake == nil {
		return returned
	}
	return fmt.Errorf("%w: activity fake %q: %w", returned, activity.ActivityType, fake)
}

func inProcessAttemptID(prefix string, activity, number int) string {
	if number == 1 {
		return fmt.Sprintf("%s-%d", prefix, activity)
	}
	return fmt.Sprintf("%s-%d-%d", prefix, activity, number)
}

// inProcessFailure is what a worker would report for the fake's error, and
// whether the retry policy allows another attempt.
func inProcessFailure(failed error, policy *workflowcontext.ActivityRetryPolicy, number int) (failure.Application, bool) {
	report, _, applicationReport := classifyActivityFailure(failed)
	if applicationReport {
		report.Causes = failure.PortableChain(failed)
	}
	if policy == nil || number >= policy.MaxAttempts || report.NonRetryable {
		return report, false
	}
	return report, !slices.Contains(policy.NonRetryableErrorTypes, report.Type)
}

func inProcessFailureFields(activity map[string]any, attemptID string, report failure.Application) map[string]any {
	fields := maps.Clone(activity)
	fields["failure_id"] = attemptID + "-failure"
	fields["failure_category"], fields["exception_class"] = "activity", "ApplicationError"
	fields["exception_type"], fields["message"] = report.Type, report.Message
	fields["non_retryable"], fields["exception"] = report.NonRetryable, report
	return fields
}

// inProcessLocal runs a local activity's fake inline. A failed fake runs again
// as its retry policy says. The waits take no time, because a local activity
// doesn't advance the workflow's clock.
type inProcessLocal struct {
	ctx        context.Context
	registered registryDeclaration
	fakeErrors map[string]error
	offset     int // keeps attempt IDs apart across workflow tasks
}

func (local *inProcessLocal) run(name, arguments string, options workflowcontext.ActivityOptions, index int) (localOutcome, error) {
	handler, found := local.registered.ActivityHandlers[name]
	if !found {
		return localOutcome{}, fmt.Errorf("no in-process activity fake is registered for %q", name)
	}
	envelope, err := json.Marshal(avroEnvelope{Codec: "avro", Blob: arguments})
	if err != nil {
		return localOutcome{}, err
	}
	command := workflowCommand{
		Type: localActivityCommand, ActivityType: name, Arguments: &avroEnvelope{Codec: "avro", Blob: arguments},
		RetryPolicy: options.RetryPolicy, ActivityTimeouts: options.ActivityTimeouts,
	}
	for number := 1; ; number++ {
		attemptID := inProcessAttemptID("local-attempt", local.offset+index, number)
		info := ActivityAttemptInfo{ActivityInfo: ActivityInfo{AttemptID: attemptID, AttemptNumber: number}, ActivityType: name}
		result, failed := invokeActivity(context.WithValue(local.ctx, activityInfoKey{}, info.ActivityInfo), handler,
			&activityClaim{PayloadCodec: "avro", Arguments: envelope}, replayPayloadReader{}, nil, info)
		if err := local.ctx.Err(); err != nil {
			return localOutcome{}, err
		}
		attempt := localAttemptReport{AttemptID: attemptID, AttemptNumber: number, Outcome: "completed", Heartbeats: []localHeartbeat{}}
		if failed == nil {
			value, err := avro.DecodeValue(result)
			if err != nil {
				return localOutcome{}, fmt.Errorf("decode in-process local activity result: %w", err)
			}
			command.Outcome, command.Attempts = "completed", append(command.Attempts, attempt)
			command.Result = &avroEnvelope{Codec: "avro", Blob: base64.StdEncoding.EncodeToString(result)}
			return localOutcome{command: command, result: value}, nil
		}
		local.fakeErrors[attemptID] = failed
		report, retried := inProcessFailure(failed, options.RetryPolicy, number)
		attempt.Outcome, attempt.Message, attempt.ExceptionType, attempt.NonRetryable = "failed", report.Message, report.Type, &report.NonRetryable
		command.Attempts = append(command.Attempts, attempt)
		if retried {
			continue
		}
		command.Outcome, command.Message, command.ExceptionType, command.NonRetryable = "failed", report.Message, report.Type, &report.NonRetryable
		cause := &dw.ApplicationError{Type: report.Type, Message: report.Message, NonRetryable: report.NonRetryable}
		if report.Details != nil {
			value, err := avro.DecodeBlob(report.Details.Blob)
			if err != nil {
				return localOutcome{}, fmt.Errorf("decode in-process local activity failure details: %w", err)
			}
			command.FailureDetails, cause.Details = report.Details, value.Interface()
		}
		return localOutcome{command: command, failure: &dw.ActivityError{ActivityType: name, AttemptID: attemptID, Cause: cause}}, nil
	}
}

// recordPrefix records the commands that a workflow task collected before its
// last one.
func (history *inProcessHistory) recordPrefix(at time.Time, prefix []workflowCommand) error {
	for index := range prefix {
		command := &prefix[index]
		var err error
		switch command.Type {
		case localActivityCommand:
			err = history.recordLocalActivity(at, command)
		case versionMarkerCommand:
			err = history.record("VersionMarkerRecorded", at, map[string]any{
				"sequence": history.nextSequence(), "change_id": command.ChangeID, "version": command.Version,
				"min_supported": command.MinSupported, "max_supported": command.MaxSupported,
			})
		case "record_side_effect":
			err = history.record("SideEffectRecorded", at, map[string]any{"sequence": history.nextSequence(), "result": command.Result})
		case memoUpsertCommand:
			err = history.record("MemoUpserted", at, map[string]any{"sequence": history.nextSequence(), "entries": command.Entries})
		case searchAttributeUpsertCommand:
			err = history.record("SearchAttributesUpserted", at, map[string]any{
				"sequence": history.nextSequence(), "attributes": command.Attributes, "attribute_types": command.AttributeTypes,
			})
		default:
			err = fmt.Errorf("in-process workflow does not support command %q", command.Type)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

func (history *inProcessHistory) nextSequence() int {
	sequence := 1
	for _, event := range history.events {
		switch event.Kind {
		case "ActivityScheduled", "TimerScheduled", "VersionMarkerRecorded", "SideEffectRecorded", "MemoUpserted", "SearchAttributesUpserted":
			sequence++
		}
	}
	return sequence
}

// recordLocalActivity records a local activity as Native does: its schedule,
// each attempt and its outcome, marked local, at one instant.
func (history *inProcessHistory) recordLocalActivity(at time.Time, command *workflowCommand) error {
	sequence := history.nextSequence()
	activityID := fmt.Sprintf("activity-%d", sequence)
	fields := map[string]any{
		"sequence": sequence, "activity_type": command.ActivityType, "activity_execution_id": activityID,
		"execution_mode": "local", "local_activity": true,
		"activity": map[string]any{"execution_mode": "local", "arguments": command.Arguments},
	}
	if command.RetryPolicy != nil {
		fields["activity"].(map[string]any)["retry_policy"] = command.RetryPolicy
	}
	if err := history.record("ActivityScheduled", at, fields); err != nil {
		return err
	}
	delete(fields, "activity")
	attempts := make([]map[string]any, len(command.Attempts))
	for index, attempt := range command.Attempts {
		fields["activity_attempt_id"] = attempt.AttemptID
		if err := history.record("ActivityStarted", at, fields); err != nil {
			return err
		}
		attempts[index] = map[string]any{"id": attempt.AttemptID, "status": attempt.Outcome, "started_at": at, "closed_at": at}
		last := index == len(command.Attempts)-1
		if last && attempt.Outcome == "completed" {
			fields["result"] = command.Result
			if err := history.record("ActivityCompleted", at, fields); err != nil {
				return err
			}
			continue
		}
		report := failure.Application{Type: attempt.ExceptionType, Message: attempt.Message, NonRetryable: *attempt.NonRetryable}
		kind := "ActivityRetryScheduled"
		if last {
			kind, report.Details = "ActivityFailed", command.FailureDetails
		}
		if err := history.record(kind, at, inProcessFailureFields(fields, attempt.AttemptID, report)); err != nil {
			return err
		}
	}
	history.activities = append(history.activities, map[string]any{
		"id": activityID, "sequence": sequence, "activity_type": command.ActivityType, "execution_mode": "local",
		"status": command.Outcome, "payload_codec": "avro", "arguments": command.Arguments, "result": command.Result,
		"created_at": at, "started_at": at, "closed_at": at, "attempt_count": len(attempts),
		"current_attempt_id": attempts[len(attempts)-1]["id"], "attempts": attempts,
	})
	return nil
}
