package worker

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"time"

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
	Result       *avroEnvelope `json:"result,omitempty"`
}

type timerStep struct {
	id    string
	delay int64
	fired time.Time
}

type replayResult struct {
	command *workflowCommand
	err     error
}

type timerReplay struct {
	steps     []timerStep
	cursor    int
	now       time.Time
	fault     error
	suspended bool
	yielded   chan *workflowCommand
	unwind    chan struct{}
}

func replayWorkflow(ctx context.Context, history []historyEvent, start time.Time, input []byte, handler registeredHandler[workflow.Context]) (replayResult, bool) {
	steps, err := collectTimers(history)
	if err != nil {
		return replayResult{err: err}, false
	}
	r := timerReplay{
		steps: steps, now: start,
		yielded: make(chan *workflowCommand), unwind: make(chan struct{}),
	}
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

func (r *timerReplay) invoke(input []byte, handler registeredHandler[workflow.Context]) replayResult {
	ctx := workflowcontext.WithRuntime(func() time.Time { return r.now }, r.sleep)
	result, err := handler.call(ctx, input)
	if r.fault != nil {
		return replayResult{err: r.fault}
	}
	if errors.Is(err, errWorkflowSuspended) {
		return replayResult{}
	}
	if err != nil {
		return replayResult{err: err}
	}
	if r.cursor != len(r.steps) {
		return replayResult{err: &workflowReplayError{
			reason: "recorded_commands_unconsumed", message: "workflow returned with unmatched timer history",
		}}
	}
	return replayResult{command: &workflowCommand{
		Type: "complete_workflow", Result: &avroEnvelope{Codec: "avro", Blob: base64.StdEncoding.EncodeToString(result)},
	}}
}

func (r *timerReplay) sleep(duration time.Duration) error {
	if r.suspended {
		return errWorkflowSuspended
	}
	if r.fault != nil {
		return r.fault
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
	if step.delay != delay {
		r.fault = &workflowReplayError{
			reason: "timer_delay_mismatch", message: fmt.Sprintf("workflow timer %d changed delay from %d to %d seconds", r.cursor+1, step.delay, delay),
		}
		return r.fault
	}
	if step.fired.IsZero() {
		return r.yield(nil)
	}
	if step.fired.Before(r.now) {
		r.fault = errors.New("timer history moved the replay clock backwards")
		return r.fault
	}
	r.cursor++
	r.now = step.fired
	return nil
}

func (r *timerReplay) yield(command *workflowCommand) error {
	r.suspended = true
	select {
	case r.yielded <- command:
		<-r.unwind
	case <-r.unwind:
	}
	return errWorkflowSuspended
}

// collectTimers projects the sequential timer path from canonical history.
// Each schedule and resolution must pair before another timer can be authored.
func collectTimers(history []historyEvent) ([]timerStep, error) {
	if len(history) < 2 || history[0].Kind != "StartAccepted" || history[1].Kind != "WorkflowStarted" {
		return nil, errors.New("workflow history requires a canonical start")
	}
	var steps []timerStep
	for i, event := range history {
		if event.Sequence != i+1 {
			return nil, errors.New("workflow history sequence is incomplete or reordered")
		}
		if i < 2 {
			continue
		}
		if event.Kind != "TimerScheduled" && event.Kind != "TimerFired" {
			return nil, fmt.Errorf("workflow history event %q is unsupported by sequential timer replay", event.Kind)
		}
		var payload struct {
			ID    string `json:"timer_id"`
			Index int    `json:"sequence"`
			Delay int64  `json:"delay_seconds"`
		}
		if err := json.Unmarshal(event.Payload, &payload); err != nil || payload.ID == "" || payload.Delay <= 0 {
			return nil, errors.New("invalid canonical timer event")
		}
		switch event.Kind {
		case "TimerScheduled":
			if payload.Index != len(steps)+1 || (len(steps) > 0 && steps[len(steps)-1].fired.IsZero()) {
				return nil, errors.New("timer schedules are outside sequential replay order")
			}
			steps = append(steps, timerStep{id: payload.ID, delay: payload.Delay})
		case "TimerFired":
			if len(steps) == 0 || payload.Index != len(steps) || event.Recorded.IsZero() {
				return nil, errors.New("timer fired without a matching schedule")
			}
			step := &steps[len(steps)-1]
			if payload.ID != step.id || payload.Delay != step.delay || !step.fired.IsZero() {
				return nil, errors.New("timer firing differs from its schedule")
			}
			step.fired = event.Recorded
		}
	}
	return steps, nil
}
