package worker

import (
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/durable-workflow/sdk-go"
	"github.com/durable-workflow/sdk-go/avro"
)

type stepEvent struct {
	signalPayload
	Index        int          `json:"sequence"`
	TimerID      string       `json:"timer_id"`
	Delay        int64        `json:"delay_seconds"`
	ActivityID   string       `json:"activity_execution_id"`
	Activity     string       `json:"activity_type"`
	AttemptID    string       `json:"activity_attempt_id"`
	Result       avroEnvelope `json:"result"`
	ErrorType    string       `json:"exception_type"`
	Message      string       `json:"message"`
	NonRetryable *bool        `json:"non_retryable"`
	Exception    struct {
		Details *avroEnvelope `json:"details"`
	} `json:"exception"`
	Execution struct {
		Arguments avroEnvelope `json:"arguments"`
	} `json:"activity"`
}

// collectWorkflowSteps projects sequential commands from canonical history.
func collectWorkflowSteps(history []historyEvent, receipt *claimedSignal) ([]replayStep, error) {
	if len(history) < 2 || history[0].Kind != "StartAccepted" || history[1].Kind != "WorkflowStarted" {
		return nil, errors.New("workflow history requires a canonical start")
	}
	var steps []replayStep
	for i, event := range history {
		if event.Sequence != i+1 {
			return nil, errors.New("workflow history sequence is incomplete or reordered")
		}
		if i < 2 {
			continue
		}
		var payload stepEvent
		if err := json.Unmarshal(event.Payload, &payload); err != nil {
			return nil, errors.New("invalid workflow history payload")
		}
		switch event.Kind {
		case "TimerScheduled", "ActivityScheduled", "SignalWaitOpened":
			if payload.Index != len(steps)+1 || (len(steps) > 0 && steps[len(steps)-1].resolved.IsZero()) {
				return nil, errors.New("commands are outside sequential replay order")
			}
			step, err := scheduledStep(event.Kind, payload)
			if err != nil {
				return nil, err
			}
			steps = append(steps, step)
		case "TimerFired", "ActivityStarted", "ActivityCompleted", "ActivityFailed":
			if len(steps) == 0 || payload.Index != len(steps) {
				return nil, errors.New("workflow event has no matching schedule")
			}
			if err := steps[len(steps)-1].record(event.Kind, event.Recorded, payload); err != nil {
				return nil, err
			}
		case "SignalReceived", "MessageCursorAdvanced", "SignalApplied":
			if len(steps) == 0 {
				return nil, errors.New("signal event does not have an open wait")
			}
			if err := steps[len(steps)-1].recordSignal(event.Kind, event.Recorded, payload); err != nil {
				return nil, err
			}
		default:
			return nil, fmt.Errorf("workflow history event %q is unsupported by sequential replay", event.Kind)
		}
	}
	if receipt != nil {
		if len(steps) == 0 {
			return nil, errors.New("signal claim does not have an open wait")
		}
		step := &steps[len(steps)-1]
		if err := step.acceptClaimedSignal(receipt); err != nil {
			return nil, err
		}
	}
	return steps, nil
}

func scheduledStep(kind string, payload stepEvent) (replayStep, error) {
	if kind == "SignalWaitOpened" {
		if payload.WaitID == "" || payload.SignalName == "" {
			return replayStep{}, errors.New("invalid recorded signal wait")
		}
		return replayStep{id: payload.WaitID, signal: &signalStep{index: payload.Index, name: payload.SignalName}}, nil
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

func (step *replayStep) record(kind string, recorded time.Time, payload stepEvent) error {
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
		return errors.New("activity outcome refers to a different attempt")
	}
	if kind == "ActivityFailed" {
		failed, err := payload.activityError()
		if err != nil {
			return err
		}
		activity.failure = failed
		step.resolved = recorded
		return nil
	}
	if payload.Result.Codec != "avro" || payload.Result.Blob == "" {
		return errors.New("invalid activity completion")
	}
	result, err := avro.DecodeBlob(payload.Result.Blob)
	if err != nil {
		return fmt.Errorf("decode activity result from history: %w", err)
	}
	activity.result = result
	step.resolved = recorded
	return nil
}

func (event stepEvent) activityError() (*durableworkflow.ActivityError, error) {
	if event.ErrorType == "" || event.Message == "" || event.NonRetryable == nil {
		return nil, errors.New("activity failure is missing its type, message or retry decision")
	}
	err := &durableworkflow.ApplicationError{Type: event.ErrorType, Message: event.Message, NonRetryable: *event.NonRetryable}
	if details := event.Exception.Details; details != nil {
		if details.Codec != "avro" {
			return nil, errors.New("activity failure details require the Avro codec")
		}
		value, decodeErr := avro.DecodeBlob(details.Blob)
		if decodeErr != nil {
			return nil, fmt.Errorf("decode activity failure details: %w", decodeErr)
		}
		if decodeErr := value.Decode(&err.Details); decodeErr != nil {
			return nil, fmt.Errorf("map activity failure details: %w", decodeErr)
		}
	}
	return &durableworkflow.ActivityError{ActivityType: event.Activity, AttemptID: event.AttemptID, Cause: err}, nil
}
