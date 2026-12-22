package worker

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/internal/names"
	"go.durable-workflow.com/sdk/internal/workflowcontext"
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
// Successful activities with default options and sequential timers are
// supported, and so are successful local activities: the fake runs inline
// once, and History records the local activity as Native does. Patched and
// GetVersion decide as they do for a new run. An error returned by the workflow fails the run, and the run's
// History records that failure. Errors after the workflow starts also return the history recorded so far.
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
	var history inProcessHistory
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
		local := &inProcessLocal{ctx: ctx, registered: registered}
		replayed, _ := runWorkflowReplay(ctx, history.events, startTime, frame, handler, replayOptions{local: local, identity: identity})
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
			return run, replayed.err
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
			if err := history.runActivity(ctx, now, command, registered); err != nil {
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

func (history *inProcessHistory) runActivity(ctx context.Context, at time.Time, command *workflowCommand, registered registryDeclaration) error {
	if command.TaskQueue != "" || command.RetryPolicy != nil || command.CancellationPolicy != "" || command.WorkerSession != nil ||
		command.ActivityTimeouts != (workflowcontext.ActivityTimeouts{}) {
		return fmt.Errorf("in-process workflow does not support activity options for %q", command.ActivityType)
	}
	handler, found := registered.ActivityHandlers[command.ActivityType]
	if !found {
		return fmt.Errorf("no in-process activity fake is registered for %q", command.ActivityType)
	}
	arguments, err := json.Marshal(command.Arguments)
	if err != nil {
		return err
	}
	activityID, attemptID := fmt.Sprintf("activity-%d", command.Sequence), fmt.Sprintf("attempt-%d", command.Sequence)
	fields := map[string]any{
		"sequence": command.Sequence, "activity_type": command.ActivityType,
		"activity_execution_id": activityID,
	}
	fields["activity"] = map[string]*avroEnvelope{"arguments": command.Arguments}
	if err := history.record("ActivityScheduled", at, fields); err != nil {
		return err
	}
	delete(fields, "activity")
	fields["activity_attempt_id"] = attemptID
	if err := history.record("ActivityStarted", at, fields); err != nil {
		return err
	}
	attempt := map[string]any{"id": attemptID, "status": "running", "started_at": at, "closed_at": nil}
	activity := map[string]any{
		"id": activityID, "sequence": command.Sequence, "activity_type": command.ActivityType,
		"status": "running", "payload_codec": "avro", "arguments": command.Arguments, "result": nil,
		"created_at": at, "started_at": at, "closed_at": nil, "attempt_count": 1, "current_attempt_id": attemptID,
		"attempts": []map[string]any{attempt},
	}
	history.activities = append(history.activities, activity)
	result, err := invokeActivity(ctx, handler, &activityClaim{PayloadCodec: "avro", Arguments: arguments}, replayPayloadReader{}, nil, ActivityAttemptInfo{})
	if err != nil {
		return fmt.Errorf("in-process activity fake %q returned an error: %w", command.ActivityType, err)
	}
	resultPayload := avroEnvelope{Codec: "avro", Blob: base64.StdEncoding.EncodeToString(result)}
	fields["result"] = resultPayload
	if err := history.record("ActivityCompleted", at, fields); err != nil {
		return err
	}
	activity["status"], activity["result"], activity["closed_at"] = "completed", resultPayload, at
	attempt["status"], attempt["closed_at"] = "completed", at
	return nil
}

// inProcessLocal runs a local activity's fake inline, once, as
// RunWorkflowInProcess runs remote activities. The fake must succeed, so
// timeouts and retries never apply; the retry policy is recorded.
type inProcessLocal struct {
	ctx        context.Context
	registered registryDeclaration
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
	result, err := invokeActivity(local.ctx, handler, &activityClaim{PayloadCodec: "avro", Arguments: envelope}, replayPayloadReader{}, nil, ActivityAttemptInfo{})
	if err != nil {
		return localOutcome{}, fmt.Errorf("in-process local activity fake %q returned an error: %w", name, err)
	}
	value, err := avro.DecodeValue(result)
	if err != nil {
		return localOutcome{}, fmt.Errorf("decode in-process local activity result: %w", err)
	}
	command := workflowCommand{
		Type: localActivityCommand, ActivityType: name, Arguments: &avroEnvelope{Codec: "avro", Blob: arguments},
		RetryPolicy: options.RetryPolicy,
		Result:      &avroEnvelope{Codec: "avro", Blob: base64.StdEncoding.EncodeToString(result)},
	}
	command.Outcome = "completed"
	command.Attempts = []localAttemptReport{{
		AttemptID: fmt.Sprintf("local-attempt-%d", index), AttemptNumber: 1, Outcome: "completed", Heartbeats: []localHeartbeat{},
	}}
	return localOutcome{command: command, result: value}, nil
}

// recordLocalActivity records a completed local activity as Native does:
// schedule, start and completion, each marked local, at one instant.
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
		default:
			err = errors.New("in-process workflow reached an unsupported command prefix")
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
		case "ActivityScheduled", "TimerScheduled", "VersionMarkerRecorded":
			sequence++
		}
	}
	return sequence
}

func (history *inProcessHistory) recordLocalActivity(at time.Time, command *workflowCommand) error {
	sequence := history.nextSequence()
	activityID, attemptID := fmt.Sprintf("activity-%d", sequence), command.Attempts[0].AttemptID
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
	fields["activity_attempt_id"] = attemptID
	if err := history.record("ActivityStarted", at, fields); err != nil {
		return err
	}
	fields["result"] = command.Result
	if err := history.record("ActivityCompleted", at, fields); err != nil {
		return err
	}
	attempt := map[string]any{"id": attemptID, "status": "completed", "started_at": at, "closed_at": at}
	history.activities = append(history.activities, map[string]any{
		"id": activityID, "sequence": sequence, "activity_type": command.ActivityType, "execution_mode": "local",
		"status": "completed", "payload_codec": "avro", "arguments": command.Arguments, "result": command.Result,
		"created_at": at, "started_at": at, "closed_at": at, "attempt_count": 1, "current_attempt_id": attemptID,
		"attempts": []map[string]any{attempt},
	})
	return nil
}
