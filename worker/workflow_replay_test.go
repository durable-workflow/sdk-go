package worker

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/durable-workflow/sdk-go"
	"github.com/durable-workflow/sdk-go/avro"
	"github.com/durable-workflow/sdk-go/workflow"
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
		result, abandoned := replayWorkflow(ctx, history[:tc.events], start, input, handler, nil, nil)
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
		if command == nil || command.Type != tc.wantType || command.Sequence != tc.index || command.DelaySeconds != tc.seconds {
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
		{"reordered", history, func(ctx workflow.Context) error { return workflow.Sleep(ctx, 2*time.Second) }, "changed delay"},
		{"removed", history, func(workflow.Context) error { return nil }, "unmatched command history"},
		{"uncaught panic", history[:2], func(workflow.Context) error { panic("fixture") }, "handler panicked"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			handler := bindHandler(RegistrationSite{}, func(ctx workflow.Context, _ durableworkflow.Unit) (string, error) {
				return "must not complete", tc.handle(ctx)
			})
			result, abandoned := replayWorkflow(context.Background(), tc.history, start, input, handler, nil, nil)
			if abandoned || result.command != nil || result.err == nil || !strings.Contains(result.err.Error(), tc.want) {
				t.Fatalf("replay result = %+v, abandoned=%t, want %q", result, abandoned, tc.want)
			}
		})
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
	result, abandoned := replayWorkflow(ctx, history, time.Now(), nil, handler, nil, nil)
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

func TestClassifiedWorkflowErrorProducesATerminalCommand(t *testing.T) {
	start := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	history := []historyEvent{{Sequence: 1, Kind: "StartAccepted"}, {Sequence: 2, Kind: "WorkflowStarted"}}
	input, err := avro.Marshal(durableworkflow.Unit{})
	if err != nil {
		t.Fatal(err)
	}
	handler := bindHandler(RegistrationSite{}, func(workflow.Context, durableworkflow.Unit) (string, error) {
		return "", &durableworkflow.ApplicationError{
			Type: "Outer", Message: "outer", NonRetryable: true,
			Cause: &durableworkflow.ApplicationError{
				Type: "FixtureDeclined", Message: "inner", Details: map[string]string{"0": "value"},
			},
		}
	})
	result, abandoned := replayWorkflow(context.Background(), history, start, input, handler, nil, nil)
	command := result.command
	if abandoned || result.err != nil || command == nil || command.Type != "fail_workflow" ||
		command.NonRetryable == nil || !*command.NonRetryable || command.Message != "inner" ||
		command.Exception == nil || command.Exception.Type != "FixtureDeclined" || command.Exception.Details == nil ||
		command.Exception.Details.Blob != encodeHistoryValue(t, map[string]string{"0": "value"}) {
		t.Fatalf("classified workflow result = %+v, command = %+v", result, command)
	}
	history = append(history, timerEvent(3, "TimerScheduled", 1, "pending", 1, start))
	result, abandoned = replayWorkflow(context.Background(), history, start, input, handler, nil, nil)
	var mismatch *ShapeMismatch
	if abandoned || result.command != nil || !errors.As(result.err, &mismatch) || mismatch.reason != "recorded_commands_unconsumed" {
		t.Fatalf("terminal error consumed pending history: %+v", result)
	}
}
