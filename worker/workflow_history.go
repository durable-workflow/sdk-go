package worker

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/durable-workflow/sdk-go/avro"
)

type stepEvent struct {
	ConditionClock json.RawMessage `json:"condition_wait_resolution_clock"`

	signalPayload
	conditionFields
	ConditionID          string       `json:"condition_wait_id"`
	ConditionClockPolicy string       `json:"condition_wait_resolution_clock_policy"`
	ConditionSignalID    string       `json:"workflow_signal_id"`
	TimerKind            string       `json:"timer_kind"`
	FireAt               time.Time    `json:"fire_at"`
	Index                int          `json:"sequence"`
	TimerID              string       `json:"timer_id"`
	Delay                int64        `json:"delay_seconds"`
	ActivityID           string       `json:"activity_execution_id"`
	Activity             string       `json:"activity_type"`
	AttemptID            string       `json:"activity_attempt_id"`
	Result               avroEnvelope `json:"result"`
	Execution            struct {
		Arguments avroEnvelope `json:"arguments"`
	} `json:"activity"`
}

type workflowHistoryDecodeError struct {
	event    string
	sequence int
	reason   string
	cause    error
}

func (err *workflowHistoryDecodeError) Error() string {
	return fmt.Sprintf("decode %s payload at history sequence %d: %v", err.event, err.sequence, err.cause)
}

func (err *workflowHistoryDecodeError) Unwrap() error {
	return err.cause
}

// collectWorkflowSteps projects sequential commands from canonical history.
func collectWorkflowSteps(history []historyEvent, receipt *claimedSignal) ([]replayStep, error) {
	start, err := workflowStartLength(history)
	if err != nil {
		return nil, err
	}
	var steps []replayStep
	conditionSignals := make(map[string]*conditionSignal)
	for i, event := range history {
		if event.Sequence != i+1 {
			return nil, errors.New("workflow history sequence is incomplete or reordered")
		}
		if i < start {
			continue
		}
		var payload stepEvent
		if err := json.Unmarshal(event.Payload, &payload); err != nil {
			return nil, errors.New("invalid workflow history payload")
		}
		if event.Kind == "ConditionWaitSatisfied" {
			if clock := bytes.TrimSpace(payload.ConditionClock); len(clock) != 0 && !bytes.Equal(clock, []byte("null")) {
				return nil, &UnsupportedConditionClockError{Sequence: event.Sequence}
			}
		}
		if payload.TimerKind == "condition_timeout" {
			if len(steps) == 0 || payload.Index != len(steps) {
				return nil, errors.New("condition timer event has no matching wait sequence")
			}
			if err := steps[len(steps)-1].recordConditionTimer(event, payload); err != nil {
				return nil, err
			}
			continue
		}
		switch event.Kind {
		case "UpdateAccepted", "UpdateApplied", "UpdateCompleted", "UpdateRejected":
			// The update projection handles outcomes independently of authored
			// workflow commands.
			continue
		case "TimerScheduled", "ActivityScheduled", "SideEffectRecorded", "SignalWaitOpened", "ConditionWaitOpened":
			if payload.Index != len(steps)+1 || (len(steps) > 0 && steps[len(steps)-1].resolved.IsZero()) {
				return nil, errors.New("commands are outside sequential replay order")
			}
			step, err := recordedStep(event, payload)
			if err != nil {
				return nil, err
			}
			step.openedAt = event.Sequence
			if !step.resolved.IsZero() {
				step.resolvedAt = event.Sequence
			}
			steps = append(steps, step)
		case "TimerFired", "ActivityStarted", "ActivityHeartbeatRecorded", "ActivityCompleted":
			if len(steps) == 0 || payload.Index != len(steps) {
				return nil, errors.New("workflow event has no matching schedule")
			}
			if err := steps[len(steps)-1].record(event, payload); err != nil {
				return nil, err
			}
			if !steps[len(steps)-1].resolved.IsZero() {
				steps[len(steps)-1].resolvedAt = event.Sequence
			}
		case "SignalReceived", "MessageCursorAdvanced", "SignalApplied", "ConditionWaitSatisfied":
			if event.Kind == "MessageCursorAdvanced" && history[i-1].Kind == "UpdateCompleted" {
				continue
			}
			if len(steps) == 0 {
				return nil, errors.New("signal event does not have an open wait")
			}
			step := &steps[len(steps)-1]
			if step.condition != nil {
				if event.Kind == "ConditionWaitSatisfied" && payload.Index != len(steps) {
					return nil, errors.New("condition satisfaction has no matching wait sequence")
				}
				if err := step.recordConditionSignal(event, payload, conditionSignals); err != nil {
					return nil, err
				}
				continue
			}
			if event.Kind == "ConditionWaitSatisfied" {
				return nil, errors.New("condition satisfaction has no matching wait")
			}
			if err := step.recordSignal(event, payload); err != nil {
				return nil, err
			}
			if !steps[len(steps)-1].resolved.IsZero() {
				steps[len(steps)-1].resolvedAt = event.Sequence
			}
		default:
			return nil, fmt.Errorf("workflow history event %q is unsupported by sequential replay", event.Kind)
		}
	}
	for _, step := range steps {
		if step.condition != nil && step.condition.Timeout != nil && step.condition.timerID == "" {
			return nil, errors.New("recorded timed condition is missing its timer schedule")
		}
	}
	if receipt != nil {
		if len(steps) == 0 {
			return nil, errors.New("signal claim does not have an open wait")
		}
		step := &steps[len(steps)-1]
		if step.condition != nil {
			return steps, step.acceptConditionSignal(receipt, conditionSignals)
		}
		if err := step.acceptClaimedSignal(receipt); err != nil {
			return nil, err
		}
		step.resolvedAt = step.signal.receiptSequence
	}
	return steps, nil
}

func workflowStartLength(history []historyEvent) (int, error) {
	if len(history) >= 2 && history[0].Kind == "StartAccepted" && history[1].Kind == "WorkflowStarted" {
		return 2, nil
	}
	if len(history) != 0 && history[0].Kind == "WorkflowStarted" {
		var successor struct {
			RunID       string `json:"workflow_run_id"`
			Predecessor string `json:"continued_from_run_id"`
			LinkID      string `json:"workflow_link_id"`
		}
		if err := json.Unmarshal(history[0].Payload, &successor); err == nil &&
			successor.RunID != "" && successor.Predecessor != "" && successor.LinkID != "" && successor.RunID != successor.Predecessor {
			return 1, nil
		}
	}
	return 0, errors.New("workflow history requires a canonical start")
}

func recordedStep(event historyEvent, payload stepEvent) (replayStep, error) {
	kind := event.Kind
	if kind == "ConditionWaitOpened" {
		if payload.ConditionClockPolicy != "" {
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
		return recordedSideEffect(event, payload.Result)
	}
	if kind == "TimerScheduled" {
		if payload.TimerID == "" || payload.Delay <= 0 {
			return replayStep{}, errors.New("invalid timer schedule")
		}
		return replayStep{id: payload.TimerID, delay: payload.Delay}, nil
	}
	args := payload.Execution.Arguments
	if payload.ActivityID == "" || payload.Activity == "" || args.Codec != "avro" || args.Blob == "" {
		return replayStep{}, errors.New("invalid activity schedule")
	}
	return replayStep{
		id: payload.ActivityID, activity: &activityStep{name: payload.Activity, args: args.Blob},
	}, nil
}

func (step *replayStep) record(event historyEvent, payload stepEvent) error {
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
	if activity == nil || payload.ActivityID != step.id || payload.Activity != activity.name || payload.AttemptID == "" {
		return errors.New("activity lifecycle event differs from its schedule")
	}
	if kind == "ActivityStarted" {
		if activity.attempt != "" {
			return errors.New("multiple attempts are unsupported by sequential replay")
		}
		activity.attempt = payload.AttemptID
		return nil
	}
	if payload.AttemptID != activity.attempt {
		return errors.New("activity event refers to a different attempt")
	}
	if kind == "ActivityHeartbeatRecorded" {
		// Progress belongs to the current attempt. It neither resolves the
		// activity nor advances the workflow's replay clock.
		return nil
	}
	if payload.Result.Codec != "avro" {
		return &workflowHistoryDecodeError{event: kind, sequence: event.Sequence, cause: errors.New("activity completion requires the Avro codec")}
	}
	result, err := avro.DecodeBlob(payload.Result.Blob)
	if err != nil {
		return &workflowHistoryDecodeError{event: kind, sequence: event.Sequence, cause: err}
	}
	activity.result = result
	activity.resultSequence = event.Sequence
	step.resolved = recorded
	return nil
}
