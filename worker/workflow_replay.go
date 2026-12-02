package worker

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"runtime/debug"
	"time"

	"github.com/durable-workflow/sdk-go/avro"
	"github.com/durable-workflow/sdk-go/internal/workflowcontext"
	"github.com/durable-workflow/sdk-go/workflow"
)

var errWorkflowSuspended = errors.New("workflow suspended at a durable timer")

type workflowReplayError struct {
	reason  string
	message string
}

func (err *workflowReplayError) Error() string {
	return err.message
}

type workflowPanicError struct {
	value any
	stack string
}

func (err *workflowPanicError) Error() string {
	return fmt.Sprintf("workflow handler panicked: %v", err.value)
}

type historyEvent struct {
	Sequence int             `json:"sequence"`
	Kind     string          `json:"event_type"`
	Recorded time.Time       `json:"recorded_at"`
	Payload  json.RawMessage `json:"payload"`
}

type workflowCommand struct {
	Type         string        `json:"type"`
	Sequence     int           `json:"sequence,omitempty"`
	DelaySeconds int64         `json:"delay_seconds,omitempty"`
	ActivityType string        `json:"activity_type,omitempty"`
	Arguments    *avroEnvelope `json:"arguments,omitempty"`
	Result       *avroEnvelope `json:"result,omitempty"`
}

type replayStep struct {
	id       string
	delay    int64
	resolved time.Time
	activity *activityStep
}

type activityStep struct {
	name           string
	args           string
	attempt        string
	result         avro.Value
	resultSequence int
}

type replayResult struct {
	command *workflowCommand
	err     error
}

type workflowReplay struct {
	steps     []replayStep
	cursor    int
	now       time.Time
	fault     error
	suspended bool
	yielded   chan *workflowCommand
	unwind    chan struct{}
}

func replayWorkflow(ctx context.Context, history []historyEvent, start time.Time, input []byte, handler registeredHandler[workflow.Context]) (replayResult, bool) {
	steps, err := collectWorkflowSteps(history)
	if err != nil {
		return replayResult{err: err}, false
	}
	r := workflowReplay{
		steps: steps, now: start,
		yielded: make(chan *workflowCommand), unwind: make(chan struct{}),
	}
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
			done <- result
		}()
		result = r.invoke(input, handler)
	}()

	select {
	case result := <-done:
		close(r.unwind)
		return result, false
	case command := <-r.yielded:
		close(r.unwind)
		select {
		case result := <-done:
			if result.err != nil {
				return result, false
			}
			return replayResult{command: command}, false
		case <-ctx.Done():
			return replayResult{err: ctx.Err()}, true
		}
	case <-ctx.Done():
		close(r.unwind)
		return replayResult{err: ctx.Err()}, true
	}
}

func (r *workflowReplay) invoke(input []byte, handler registeredHandler[workflow.Context]) replayResult {
	ctx := workflowcontext.WithRuntime(func() time.Time { return r.now }, r.sleep, r.callActivity)
	result, err := handler.call(ctx, input)
	if r.fault != nil || r.suspended {
		return replayResult{}
	}
	if err != nil {
		return replayResult{err: err}
	}
	if r.cursor != len(r.steps) {
		return replayResult{err: &workflowReplayError{
			reason: "recorded_commands_unconsumed", message: "workflow returned with unmatched command history",
		}}
	}
	return replayResult{command: &workflowCommand{
		Type: "complete_workflow", Result: &avroEnvelope{Codec: "avro", Blob: base64.StdEncoding.EncodeToString(result)},
	}}
}

func (r *workflowReplay) sleep(duration time.Duration) error {
	if err := r.canRun(); err != nil {
		return err
	}
	if duration <= 0 || duration%time.Second != 0 {
		r.fault = errors.New("workflow timer requires a positive whole-second duration")
		return r.fault
	}
	delay := int64(duration / time.Second)
	if r.cursor == len(r.steps) {
		return r.yield(&workflowCommand{Type: "start_timer", Sequence: r.cursor + 1, DelaySeconds: delay})
	}

	step := r.steps[r.cursor]
	if step.activity != nil {
		return r.wrongCommand("timer", "activity")
	}
	if step.delay != delay {
		r.fault = &workflowReplayError{
			reason: "timer_delay_mismatch", message: fmt.Sprintf("workflow timer %d changed delay from %d to %d seconds", r.cursor+1, step.delay, delay),
		}
		return r.fault
	}
	if step.resolved.IsZero() {
		return r.yield(nil)
	}
	return r.advance(step.resolved)
}

func (r *workflowReplay) callActivity(name, arguments string, destination any) error {
	if err := r.canRun(); err != nil {
		return err
	}
	if r.cursor == len(r.steps) {
		return r.yield(&workflowCommand{
			Type: "schedule_activity", Sequence: r.cursor + 1, ActivityType: name,
			Arguments: &avroEnvelope{Codec: "avro", Blob: arguments},
		})
	}
	step := r.steps[r.cursor]
	if step.activity == nil {
		return r.wrongCommand("activity", "timer")
	}
	activity := step.activity
	if activity.name != name || activity.args != arguments {
		r.fault = &workflowReplayError{
			reason: "activity_identity_mismatch", message: fmt.Sprintf("workflow activity %d changed its type or arguments", r.cursor+1),
		}
		return r.fault
	}
	if step.resolved.IsZero() {
		return r.yield(nil)
	}
	if err := activity.result.Decode(destination); err != nil {
		r.fault = &workflowHistoryDecodeError{
			event: "ActivityCompleted", sequence: activity.resultSequence, reason: "payload_type_mismatch", cause: err,
		}
		return r.fault
	}
	return r.advance(step.resolved)
}

func (r *workflowReplay) canRun() error {
	if r.suspended {
		return errWorkflowSuspended
	}
	return r.fault
}

func (r *workflowReplay) wrongCommand(authored, recorded string) error {
	r.fault = &workflowReplayError{
		reason: "recorded_command_mismatch", message: fmt.Sprintf("workflow command %d authored %s but history has %s", r.cursor+1, authored, recorded),
	}
	return r.fault
}

func (r *workflowReplay) advance(resolved time.Time) error {
	if resolved.Before(r.now) {
		r.fault = errors.New("command history moved the replay clock backwards")
		return r.fault
	}
	r.cursor++
	r.now = resolved
	return nil
}

func (r *workflowReplay) yield(command *workflowCommand) error {
	r.suspended = true
	select {
	case r.yielded <- command:
		<-r.unwind
	case <-r.unwind:
	}
	return errWorkflowSuspended
}
