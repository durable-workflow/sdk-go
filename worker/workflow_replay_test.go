package worker

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/workflow"
)

func TestWorkflowReplaysTwoTimersAndJoinsAtEachYield(t *testing.T) {
	start := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	firstFire := start.Add(time.Second)
	secondFire := firstFire.Add(2 * time.Second)
	history := []historyEvent{
		{Sequence: 1, Kind: "StartAccepted"},
		{Sequence: 2, Kind: "WorkflowStarted"},
		timerEvent(3, "TimerScheduled", 1, "timer-1", 1, start),
		timerEvent(4, "TimerFired", 1, "timer-1", 1, firstFire),
		timerEvent(5, "TimerScheduled", 2, "timer-2", 2, firstFire),
		timerEvent(6, "TimerFired", 2, "timer-2", 2, secondFire),
	}
	var entries, cleanups int
	handler := bindHandler(RegistrationSite{}, func(ctx workflow.Context, _ durableworkflow.Unit) (int64, error) {
		entries++
		defer func() { cleanups++ }()
		initial := ctx.Now()
		if err := workflow.Sleep(ctx, time.Second); err != nil {
			return 0, err
		}
		if err := workflow.Sleep(ctx, 2*time.Second); err != nil {
			return 0, err
		}
		return int64(ctx.Now().Sub(initial) / time.Second), nil
	})
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	input, err := avro.Marshal(durableworkflow.Unit{})
	if err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		events   int
		wantType string
		index    int
		seconds  int64
	}{
		{events: 2, wantType: "start_timer", index: 1, seconds: 1},
		{events: 3},
		{events: 4, wantType: "start_timer", index: 2, seconds: 2},
		{events: 6, wantType: "complete_workflow"},
	}
	for i, tc := range cases {
		result, abandoned := replayWorkflow(ctx, history[:tc.events], start, input, handler, nil)
		if result.err != nil || abandoned || entries != i+1 || cleanups != entries {
			t.Fatalf("replay %d = %+v, abandoned=%t, entries=%d, cleanups=%d", i, result, abandoned, entries, cleanups)
		}
		if tc.wantType == "" {
			if result.command != nil {
				t.Fatalf("recorded pending timer emitted a new command: %+v", result.command)
			}
			continue
		}
		command := result.command
		if command == nil || command.Type != tc.wantType || command.Sequence != tc.index || (command.DelaySeconds == nil) != (tc.seconds == 0) ||
			command.DelaySeconds != nil && *command.DelaySeconds != tc.seconds {
			t.Fatalf("replay %d command = %+v, want %+v", i, command, tc)
		}
		if tc.wantType == "complete_workflow" {
			var seconds int64
			if command.Result == nil || command.Result.Codec != "avro" ||
				decodeTestResult(command.Result.Blob, &seconds) != nil || seconds != 3 {
				t.Fatalf("completion did not use the replay clock: %+v, elapsed=%d", command, seconds)
			}
		}
	}
}

func TestWorkflowReplayRefusesChangedTimerOrderAndRecoversPanic(t *testing.T) {
	start := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	history := []historyEvent{
		{Sequence: 1, Kind: "StartAccepted"},
		{Sequence: 2, Kind: "WorkflowStarted"},
		timerEvent(3, "TimerScheduled", 1, "timer-1", 1, start),
		timerEvent(4, "TimerFired", 1, "timer-1", 1, start.Add(time.Second)),
		timerEvent(5, "TimerScheduled", 2, "timer-2", 2, start.Add(time.Second)),
	}
	input, err := avro.Marshal(durableworkflow.Unit{})
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name    string
		history []historyEvent
		handle  func(workflow.Context) error
		want    string
	}{
		{"reordered", history, func(ctx workflow.Context) error {
			_, err := workflow.SideEffect(ctx, func() (string, error) { return "", nil })
			return err
		}, "workflow authored side effect but history has timer"},
		{"removed", history, func(workflow.Context) error { return nil }, "unmatched command history"},
		{"uncaught panic", history[:2], func(workflow.Context) error { panic("fixture") }, "handler panicked"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			handler := bindHandler(RegistrationSite{}, func(ctx workflow.Context, _ durableworkflow.Unit) (string, error) {
				return "must not complete", tc.handle(ctx)
			})
			result, abandoned := replayWorkflow(context.Background(), tc.history, start, input, handler, nil)
			if abandoned || result.command != nil || result.err == nil || !strings.Contains(result.err.Error(), tc.want) {
				t.Fatalf("replay result = %+v, abandoned=%t, want %q", result, abandoned, tc.want)
			}
		})
	}
}

func TestWorkflowYieldPreservesItsCommandDuringUnwinding(t *testing.T) {
	input, err := avro.Marshal(durableworkflow.Unit{})
	if err != nil {
		t.Fatal(err)
	}
	history := []historyEvent{{Sequence: 1, Kind: "StartAccepted"}, {Sequence: 2, Kind: "WorkflowStarted"}}
	for _, tc := range []struct {
		name   string
		unwind func(error) error
	}{
		{"replacement error", func(error) error { return errors.New("timer error") }},
		{"formatted error", func(err error) error { return fmt.Errorf("timer error: %v", err) }},
		{"panic", func(error) error { panic("during unwinding") }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cleaned := false
			handler := bindHandler(RegistrationSite{}, func(ctx workflow.Context, _ durableworkflow.Unit) (string, error) {
				defer func() { cleaned = true }()
				return "", tc.unwind(workflow.Sleep(ctx, time.Second))
			})
			result, abandoned := replayWorkflow(t.Context(), history, time.Now(), input, handler, nil)
			if abandoned || result.err != nil || result.command == nil || result.command.Type != "start_timer" || !cleaned {
				t.Fatalf("yield produced %+v and abandoned=%t with cleanup=%t", result, abandoned, cleaned)
			}
		})
	}

	handler := bindHandler(RegistrationSite{}, func(ctx workflow.Context, _ durableworkflow.Unit) (string, error) {
		_, _ = workflow.AwaitCondition(ctx, workflow.ConditionOptions{Revision: "v1"}, func() bool { return true })
		panic("after a replay fault")
	})
	result, abandoned := replayWorkflow(t.Context(), history, time.Now(), input, handler, nil)
	if abandoned || result.command != nil || result.err == nil || !strings.Contains(result.err.Error(), "condition key must be 1 to 191 characters") {
		t.Fatalf("recorded fault was replaced by the panic: %+v, abandoned=%t", result, abandoned)
	}
}

func TestWorkflowReplayRetiresAnUnresponsiveSlot(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	stopped := make(chan struct{})
	handler := registeredHandler[workflow.Context]{execute: func(workflow.Context, []byte, func(func())) ([]byte, error) {
		close(started)
		defer close(stopped)
		<-release
		return nil, nil
	}}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		<-started
		cancel()
	}()
	history := []historyEvent{{Sequence: 1, Kind: "StartAccepted"}, {Sequence: 2, Kind: "WorkflowStarted"}}
	result, abandoned := replayWorkflow(ctx, history, time.Now(), nil, handler, nil)
	close(release)
	<-stopped
	if !abandoned || !errors.Is(result.err, context.Canceled) || result.command != nil {
		t.Fatalf("replay result = %+v, abandoned=%t", result, abandoned)
	}
}

func timerEvent(sequence int, kind string, index int, id string, delay int64, recorded time.Time) historyEvent {
	payload, _ := json.Marshal(map[string]any{"timer_id": id, "sequence": index, "delay_seconds": delay})
	return historyEvent{Sequence: sequence, Kind: kind, Recorded: recorded, Payload: payload}
}

func decodeTestResult(blob string, destination any) error {
	frame, err := base64.StdEncoding.DecodeString(blob)
	if err != nil {
		return err
	}
	return avro.Unmarshal(frame, destination)
}
