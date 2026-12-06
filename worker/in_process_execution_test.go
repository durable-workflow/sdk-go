package worker_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/worker"
	"go.durable-workflow.com/sdk/workflow"
)

func TestInProcessExecutionReplaysFakesAndSkipsTimer(t *testing.T) {
	const delay = 24 * time.Hour
	type input struct{ Value string }
	type output struct {
		Value   string
		Seconds int64
	}
	flow := dw.Workflow[input, output]("fixture.resume-after-timer")
	fake := dw.Activity[input, string]("echo")
	start := time.Date(2026, 12, 5, 10, 0, 0, 0, time.UTC)

	for _, value := range []string{"first", "second"} {
		t.Run(value, func(t *testing.T) {
			t.Parallel()

			var registry worker.Registry
			var calls int
			if err := worker.RegisterActivity(&registry, fake, func(_ context.Context, args input) (string, error) {
				calls++
				return args.Value + "-fake", nil
			}); err != nil {
				t.Fatal(err)
			}
			if err := worker.RegisterWorkflow(&registry, flow, func(ctx workflow.Context, args input) (output, error) {
				entered := ctx.Now()
				got, err := workflow.CallActivity(ctx, fake, args)
				if err != nil {
					return output{}, err
				}
				if err := workflow.Sleep(ctx, delay); err != nil {
					return output{}, err
				}
				return output{Value: got, Seconds: int64(ctx.Now().Sub(entered) / time.Second)}, nil
			}); err != nil {
				t.Fatal(err)
			}

			run, err := worker.RunWorkflowInProcess(t.Context(), &registry, flow, input{Value: value}, start)
			if err != nil {
				t.Fatal(err)
			}
			want := output{Value: value + "-fake", Seconds: int64(delay / time.Second)}
			if run.Result != want || calls != 1 {
				t.Fatalf("completed with %+v and %d fake calls, want %+v and one call", run.Result, calls, want)
			}
			directory := t.TempDir()
			if err := os.WriteFile(filepath.Join(directory, "history.json"), run.History, 0o600); err != nil {
				t.Fatal(err)
			}
			if err := worker.ReplayDirectory(t.Context(), &registry, os.DirFS(directory)); err != nil {
				t.Fatalf("replay of the in-process history directory failed: %v", err)
			}
			if calls != 1 {
				t.Fatalf("offline replay invoked the fake again, %d calls", calls)
			}
		})
	}
}

func TestInProcessExecutionRejectsAnUnsupportedCommand(t *testing.T) {
	var registry worker.Registry
	ref := dw.Workflow[dw.Unit, dw.Unit]("test.continuing")
	if err := worker.RegisterWorkflow(&registry, ref, func(ctx workflow.Context, _ dw.Unit) (dw.Unit, error) {
		return dw.Unit{}, workflow.ContinueAsNew(ctx, dw.Unit{})
	}); err != nil {
		t.Fatal(err)
	}
	run, err := worker.RunWorkflowInProcess(t.Context(), &registry, ref, dw.Unit{}, time.Unix(0, 0))
	if err == nil || !strings.Contains(err.Error(), "continue_as_new") || run.History != nil {
		t.Fatalf("unsupported command returned history=%v, err=%v", run.History != nil, err)
	}
}

func TestInProcessExecutionReportsAnActivityFakeError(t *testing.T) {
	var registry worker.Registry
	ref := dw.Workflow[dw.Unit, string]("test.fake-error")
	fake := dw.Activity[dw.Unit, string]("test.failing")
	failure := errors.New("fixture operation failed")
	if err := worker.RegisterActivity(&registry, fake, func(context.Context, dw.Unit) (string, error) {
		return "", failure
	}); err != nil {
		t.Fatal(err)
	}
	if err := worker.RegisterWorkflow(&registry, ref, func(ctx workflow.Context, input dw.Unit) (string, error) {
		return workflow.CallActivity(ctx, fake, input)
	}); err != nil {
		t.Fatal(err)
	}
	run, err := worker.RunWorkflowInProcess(t.Context(), &registry, ref, dw.Unit{}, time.Unix(0, 0))
	if !errors.Is(err, failure) || run.History != nil {
		t.Fatalf("failed fake returned history=%v, err=%v", run.History != nil, err)
	}
}

func TestInProcessExecutionExportsClassifiedWorkflowFailure(t *testing.T) {
	ref := dw.Workflow[dw.Unit, string]("test.classified-failure")
	classified := &dw.ApplicationError{
		Type: "fixture.declined", Message: "declined", Details: map[string]int64{"balance": 7},
	}
	outcome := &dw.ApplicationError{
		Type: "fixture.wrapper", Message: "wrapped", NonRetryable: true, Cause: classified,
	}
	register := func(result error, wait bool) *worker.Registry {
		t.Helper()
		var registry worker.Registry
		if err := worker.RegisterWorkflow(&registry, ref, func(ctx workflow.Context, _ dw.Unit) (string, error) {
			if wait {
				if err := workflow.Sleep(ctx, 2*time.Hour); err != nil {
					return "", err
				}
			}
			return "", result
		}); err != nil {
			t.Fatal(err)
		}
		return &registry
	}
	registry := register(outcome, true)
	run, err := worker.RunWorkflowInProcess(t.Context(), registry, ref, dw.Unit{}, time.Unix(0, 0))
	if !errors.Is(err, outcome) || run.Result != "" || len(run.History) == 0 {
		t.Fatalf("failed workflow returned result=%q history=%d bytes err=%v", run.Result, len(run.History), err)
	}
	directory := t.TempDir()
	if err := os.WriteFile(filepath.Join(directory, "failed.json"), run.History, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := worker.ReplayDirectory(t.Context(), registry, os.DirFS(directory)); err != nil {
		t.Fatal(err)
	}
	for _, control := range []struct {
		name string
		err  error
		wait bool
	}{
		{"changed retry decision", classified, true},
		{"changed details", &dw.ApplicationError{Type: classified.Type, Message: classified.Message, NonRetryable: true, Details: map[string]int64{"balance": 8}}, true},
		{"different terminal outcome", nil, true},
		{"unconsumed timer", outcome, false},
	} {
		t.Run(control.name, func(t *testing.T) {
			if err := worker.ReplayExport(t.Context(), register(control.err, control.wait), run.History); err == nil {
				t.Fatal("replay accepted a different failure path")
			}
		})
	}
}
