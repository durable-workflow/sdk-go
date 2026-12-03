package worker

import (
	"context"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/durable-workflow/sdk-go"
	"github.com/durable-workflow/sdk-go/avro"
	"github.com/durable-workflow/sdk-go/internal/workflowcontext"
	"github.com/durable-workflow/sdk-go/workflow"
)

type watchMessages chan string

func (messages watchMessages) Write(data []byte) (int, error) {
	messages <- string(data)
	return len(data), nil
}

func TestWatchdogWarnsWithoutFailingHealthyTask(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	messages := make(watchMessages, 8)
	logger := slog.New(slog.NewTextHandler(messages, nil))
	watch := newWorkflowWatch(ctx, logger, 10*time.Millisecond, "fixture.slow", "run-slow")
	history := []historyEvent{{Sequence: 1, Kind: "StartAccepted"}, {Sequence: 2, Kind: "WorkflowStarted"}}
	input, err := avro.Marshal(durableworkflow.Unit{})
	if err != nil {
		t.Fatal(err)
	}
	release := make(chan struct{})
	unrelated := make(chan struct{})
	unrelatedStarted := make(chan struct{})
	go unrelatedWatchdogCallback(unrelatedStarted, unrelated)
	defer close(unrelated)
	<-unrelatedStarted
	finishedCodec := make(chan struct{})
	t.Cleanup(func() {
		for _, boundary := range []chan struct{}{finishedCodec, release} {
			select {
			case <-boundary:
			default:
				close(boundary)
			}
		}
	})
	codecStarted := make(chan struct{})
	handler := bindHandler(RegistrationSite{}, func(ctx workflow.Context, _ durableworkflow.Unit) (string, error) {
		resume := workflowcontext.Pause(ctx)
		close(codecStarted)
		<-finishedCodec
		resume()
		<-release
		return "finished", nil
	})
	done := make(chan replayResult, 1)
	go func() {
		result, _ := replayWorkflow(ctx, history, time.Now(), input, handler, watch)
		done <- result
	}()
	select {
	case <-codecStarted:
	case <-ctx.Done():
		t.Fatal("workflow failed to enter codec phase")
	}
	select {
	case warning := <-messages:
		t.Fatalf("watchdog counted SDK time: %s", warning)
	case <-time.After(50 * time.Millisecond):
	}
	close(finishedCodec)
	select {
	case warning := <-messages:
		for _, part := range []string{"Go workflow code has not yielded", "fixture.slow", "run-slow", "branch=root", "TestWatchdogWarnsWithoutFailingHealthyTask"} {
			if !strings.Contains(warning, part) {
				t.Fatalf("warning is missing %q: %s", part, warning)
			}
		}
		if strings.Contains(warning, "unrelatedWatchdogCallback") {
			t.Fatalf("warning included another goroutine: %s", warning)
		}
	case <-ctx.Done():
		t.Fatal("watchdog did not report the slow callback")
	}
	select {
	case result := <-done:
		t.Fatalf("warning completed a healthy task: %+v", result)
	default:
	}
	close(release)
	select {
	case result := <-done:
		if result.err != nil || result.command == nil || result.command.Type != "complete_workflow" {
			t.Fatalf("healthy task result after warning = %+v", result)
		}
	case <-ctx.Done():
		t.Fatal("healthy workflow did not finish")
	}
}

func unrelatedWatchdogCallback(started chan<- struct{}, release <-chan struct{}) {
	close(started)
	<-release
}

func TestDisabledWatchDoesNotSuppressLeaseDeadline(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	messages := make(watchMessages, 1)
	watch := newWorkflowWatch(ctx, slog.New(slog.NewTextHandler(messages, nil)), 0, "fixture.debug", "run-debug")
	entered := make(chan struct{})
	release := make(chan struct{})
	defer close(release)
	handler := registeredHandler[workflow.Context]{execute: func(_ workflow.Context, _ []byte, invoke func(func())) ([]byte, error) {
		invoke(func() {
			close(entered)
			<-release
		})
		return nil, nil
	}}
	go func() {
		<-entered
		cancel()
	}()
	history := []historyEvent{{Sequence: 1, Kind: "StartAccepted"}, {Sequence: 2, Kind: "WorkflowStarted"}}
	_, abandoned := replayWorkflow(ctx, history, time.Now(), nil, handler, watch)
	if !abandoned || len(messages) != 0 {
		t.Fatalf("debugger slot abandoned = %t, warnings = %d", abandoned, len(messages))
	}
}
