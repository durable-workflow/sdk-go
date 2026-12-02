package worker

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"time"

	"github.com/durable-workflow/sdk-go"
	"github.com/durable-workflow/sdk-go/avro"
	"github.com/durable-workflow/sdk-go/internal/workflowcontext"
	"github.com/durable-workflow/sdk-go/worker/internal/failure"
	"github.com/durable-workflow/sdk-go/workflow"
)

var errWorkflowSuspended = errors.New("workflow suspended at a durable timer")

// ShapeMismatch reports a recorded command that the workflow did not replay.
type ShapeMismatch struct {
	Sequence int
	Expected string
	Recorded string
	File     string
	Line     int
	reason   string
	detail   string
}

// Error identifies the command and Go call site without exposing payloads.
func (err *ShapeMismatch) Error() string {
	return fmt.Sprintf("shape_mismatch at command %d (%s:%d), expected %s, recorded %s. %s",
		err.Sequence, filepath.Base(err.File), err.Line, err.Expected, err.Recorded, err.detail)
}

func shapeMismatch(sequence int, expected, recorded, reason, detail string, source workflowcontext.Source) *ShapeMismatch {
	return &ShapeMismatch{
		Sequence: sequence, Expected: expected, Recorded: recorded,
		File: source.File, Line: source.Line, reason: reason, detail: detail,
	}
}

type historyEvent struct {
	Sequence int             `json:"sequence"`
	Kind     string          `json:"event_type"`
	Recorded time.Time       `json:"recorded_at"`
	Payload  json.RawMessage `json:"payload"`
}

type workflowCommand struct {
	Type         string               `json:"type"`
	Sequence     int                  `json:"sequence,omitempty"`
	DelaySeconds int64                `json:"delay_seconds,omitempty"`
	ActivityType string               `json:"activity_type,omitempty"`
	SignalName   string               `json:"signal_name,omitempty"`
	Arguments    *avroEnvelope        `json:"arguments,omitempty"`
	Result       *avroEnvelope        `json:"result,omitempty"`
	Message      string               `json:"message,omitempty"`
	Exception    *failure.Application `json:"exception,omitempty"`
	NonRetryable *bool                `json:"non_retryable,omitempty"`
	source       workflowcontext.Source
}

type replayStep struct {
	id       string
	delay    int64
	resolved time.Time
	activity *activityStep
	signal   *signalStep
}

type activityStep struct {
	name    string
	args    string
	attempt string
	result  avro.Value
	failure error
}

type replayResult struct {
	command *workflowCommand
	err     error
	clock   time.Time
}

type workflowReplay struct {
	steps     []replayStep
	cursor    int
	now       time.Time
	fault     error
	suspended bool
	yielded   chan *workflowCommand
	unwind    chan struct{}
	watch     *workflowWatch
}

func replayWorkflow(ctx context.Context, history []historyEvent, start time.Time, input []byte, handler registeredHandler[workflow.Context], watch *workflowWatch, receipt *claimedSignal) (replayResult, bool) {
	steps, err := collectWorkflowSteps(history, receipt)
	if err != nil {
		return replayResult{err: err}, false
	}
	r := workflowReplay{
		steps: steps, now: start,
		yielded: make(chan *workflowCommand), unwind: make(chan struct{}),
		watch: watch,
	}
	defer watch.stop()
	done := make(chan replayResult, 1)
	go func() {
		result := replayResult{err: errors.New("workflow coroutine ended without returning")}
		defer func() {
			if recover() != nil {
				result = replayResult{err: errors.New("workflow handler panicked")}
			}
			done <- result
		}()
		result = r.invoke(input, handler)
	}()

	select {
	case result := <-done:
		close(r.unwind)
		result.clock = r.now
		return result, false
	case command := <-r.yielded:
		close(r.unwind)
		select {
		case result := <-done:
			if result.err != nil {
				return result, false
			}
			return replayResult{command: command, clock: r.now}, false
		case <-ctx.Done():
			return replayResult{err: ctx.Err()}, true
		}
	case <-ctx.Done():
		close(r.unwind)
		return replayResult{err: ctx.Err()}, true
	}
}

func (r *workflowReplay) invoke(input []byte, handler registeredHandler[workflow.Context]) replayResult {
	ctx := workflowcontext.WithRuntime(func() time.Time { return r.now }, r.sleep, r.callActivity, r.awaitSignal, r.watch.pause)
	result, err := handler.execute(ctx, input, r.watch.run)
	if r.fault != nil {
		return replayResult{err: r.fault}
	}
	if errors.Is(err, errWorkflowSuspended) {
		return replayResult{}
	}
	var application *durableworkflow.ApplicationError
	if err != nil && !errors.As(err, &application) {
		return replayResult{err: err}
	}
	if r.cursor != len(r.steps) {
		site := workflowcontext.Source{File: handler.site.File, Line: handler.site.Line}
		return replayResult{err: shapeMismatch(r.cursor+1, "completion", r.steps[r.cursor].kind(),
			"recorded_commands_unconsumed", "workflow returned with unmatched command history", site)}
	}
	if err != nil {
		report, classified, mappingErr := failure.ReportApplication(err)
		if mappingErr != nil {
			return replayResult{err: mappingErr}
		}
		if !classified {
			return replayResult{err: err}
		}
		report.Type = strings.Trim(report.Type, " \t\n\r\x00\v")
		report.Message = strings.Trim(report.Message, " \t\n\r\x00\v")
		if report.Type == "" || report.Message == "" {
			return replayResult{err: errors.New("workflow failure requires a type and message")}
		}
		return replayResult{command: &workflowCommand{
			Type: "fail_workflow", Message: report.Message, Exception: &report, NonRetryable: &report.NonRetryable,
		}}
	}
	return replayResult{command: &workflowCommand{
		Type: "complete_workflow", Result: &avroEnvelope{Codec: "avro", Blob: base64.StdEncoding.EncodeToString(result)},
	}}
}

func (r *workflowReplay) sleep(duration time.Duration, source workflowcontext.Source) error {
	if err := r.canRun(); err != nil {
		return err
	}
	if duration <= 0 || duration%time.Second != 0 {
		r.fault = errors.New("workflow timer requires a positive whole-second duration")
		return r.fault
	}
	delay := int64(duration / time.Second)
	if r.cursor == len(r.steps) {
		return r.yield(&workflowCommand{Type: "start_timer", Sequence: r.cursor + 1, DelaySeconds: delay, source: source})
	}

	step := r.steps[r.cursor]
	if step.kind() != "timer" {
		return r.wrongCommand("timer", step.kind(), source)
	}
	if step.delay != delay {
		r.fault = shapeMismatch(r.cursor+1, fmt.Sprintf("timer with %ds delay", delay), fmt.Sprintf("timer with %ds delay", step.delay),
			"timer_delay_mismatch", "workflow changed delay", source)
		return r.fault
	}
	if step.resolved.IsZero() {
		return r.yield(nil)
	}
	return r.advance(step.resolved)
}

func (r *workflowReplay) callActivity(name, arguments string, source workflowcontext.Source) (avro.Value, error) {
	if err := r.canRun(); err != nil {
		return avro.Value{}, err
	}
	if r.cursor == len(r.steps) {
		return avro.Value{}, r.yield(&workflowCommand{
			Type: "schedule_activity", Sequence: r.cursor + 1, ActivityType: name,
			Arguments: &avroEnvelope{Codec: "avro", Blob: arguments}, source: source,
		})
	}
	step := r.steps[r.cursor]
	if step.activity == nil {
		return avro.Value{}, r.wrongCommand("activity", step.kind(), source)
	}
	activity := step.activity
	if activity.name != name || activity.args != arguments {
		r.fault = shapeMismatch(r.cursor+1, "activity", "activity", "activity_identity_mismatch",
			"workflow changed the activity type or arguments", source)
		return avro.Value{}, r.fault
	}
	if step.resolved.IsZero() {
		return avro.Value{}, r.yield(nil)
	}
	if err := r.advance(step.resolved); err != nil {
		return avro.Value{}, err
	}
	return activity.result, activity.failure
}

func (r *workflowReplay) awaitSignal(name string, source workflowcontext.Source) (avro.Value, error) {
	if err := r.canRun(); err != nil {
		return avro.Value{}, err
	}
	if r.cursor == len(r.steps) {
		return avro.Value{}, r.yield(&workflowCommand{
			Type: "open_signal_wait", Sequence: r.cursor + 1, SignalName: name, source: source,
		})
	}
	step := r.steps[r.cursor]
	if step.signal == nil {
		return avro.Value{}, r.wrongCommand("signal", step.kind(), source)
	}
	if step.signal.name != name {
		r.fault = shapeMismatch(r.cursor+1, "signal "+name, "signal "+step.signal.name,
			"signal_wait_name_mismatch", "workflow changed the signal name", source)
		return avro.Value{}, r.fault
	}
	if step.resolved.IsZero() {
		return avro.Value{}, r.yield(nil)
	}
	return step.signal.input, r.advance(step.resolved)
}

func (r *workflowReplay) canRun() error {
	if r.suspended {
		return errWorkflowSuspended
	}
	return r.fault
}

func (r *workflowReplay) wrongCommand(authored, recorded string, source workflowcontext.Source) error {
	r.fault = shapeMismatch(r.cursor+1, authored, recorded, "recorded_command_mismatch",
		fmt.Sprintf("workflow authored %s but history has %s", authored, recorded), source)
	return r.fault
}

func (step replayStep) kind() string {
	if step.activity != nil {
		return "activity"
	}
	if step.signal != nil {
		return "signal"
	}
	return "timer"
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
