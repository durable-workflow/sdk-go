package worker

import (
	"bytes"
	"context"
	"errors"
	"runtime"
	"testing"
	"time"

	"go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/workflow"
)

func TestColdReplayReleasesItsCoroutinesAfterEveryOutcome(t *testing.T) {
	clock := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	history := []historyEvent{
		{Sequence: 1, Kind: "StartAccepted"},
		{Sequence: 2, Kind: "WorkflowStarted"},
		timerEvent(3, "TimerScheduled", 1, "timer-1", 1, clock),
		timerEvent(4, "TimerFired", 1, "timer-1", 1, clock.Add(time.Second)),
	}
	input, err := avro.Marshal(durableworkflow.Unit{})
	if err != nil {
		t.Fatal(err)
	}
	const repeats = 64
	started := make(chan string, 3*repeats)
	handler := func(shouldPanic bool) registeredHandler[workflow.Context] {
		return bindHandler(RegistrationSite{}, func(ctx workflow.Context, _ durableworkflow.Unit) (durableworkflow.Unit, error) {
			started <- string(currentGoroutineHeader())
			if shouldPanic {
				panic("cold replay fixture")
			}
			return durableworkflow.Unit{}, workflow.Sleep(ctx, time.Second)
		})
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	for range repeats {
		pending, abandoned := replayWorkflow(ctx, history[:2], clock, input, handler(false), nil)
		if abandoned || pending.err != nil || pending.command == nil || pending.command.Type != "start_timer" {
			t.Fatalf("unexpected opening outcome: %+v", pending)
		}
		finished, abandoned := replayWorkflow(ctx, history, clock, input, handler(false), nil)
		if abandoned || finished.err != nil || finished.command == nil || finished.command.Type != "complete_workflow" {
			t.Fatalf("unexpected completion outcome: %+v", finished)
		}
		faulted, abandoned := replayWorkflow(ctx, history[:2], clock, input, handler(true), nil)
		var panicFault *workflowPanicError
		if abandoned || faulted.command != nil || !errors.As(faulted.err, &panicFault) {
			t.Fatalf("unexpected panic outcome: %+v", faulted)
		}
	}
	assertReplayCoroutinesStopped(t, started, 3*repeats)
}

func assertReplayCoroutinesStopped(t *testing.T, started chan string, want int) {
	t.Helper()
	if count := len(started); count != want {
		t.Fatalf("recorded %d coroutine starts, want %d", count, want)
	}
	coroutines := make(map[string]struct{}, want)
	for range want {
		coroutines[<-started] = struct{}{}
	}
	if _, invalid := coroutines[""]; invalid || len(coroutines) != want {
		t.Fatalf("recorded %d distinct coroutine headers, want %d valid headers", len(coroutines), want)
	}
	// The result channel can wake the caller immediately before the coroutine
	// exits. Check the specific coroutines under test and allow for scheduling.
	deadline := time.Now().Add(2 * time.Second)
	for {
		count := countReplayCoroutines(t, coroutines)
		if count == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d workflow replay coroutines remained after their tasks ended", count)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func countReplayCoroutines(t *testing.T, watched map[string]struct{}) int {
	t.Helper()
	for size := 64 << 10; size <= 4<<20; size *= 2 {
		buffer := make([]byte, size)
		n := runtime.Stack(buffer, true)
		if n == len(buffer) {
			continue
		}
		count := 0
		for stack := range bytes.SplitSeq(buffer[:n], []byte("\n\n")) {
			line, _, _ := bytes.Cut(stack, []byte("\n"))
			prefix, _, ok := bytes.Cut(line, []byte("["))
			if _, tracked := watched[string(prefix)]; ok && tracked {
				count++
			}
		}
		return count
	}
	t.Fatal("goroutine snapshot exceeded the test budget")
	return 0
}
