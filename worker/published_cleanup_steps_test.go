package worker_test

import (
	"context"
	"crypto/rand"
	"errors"
	"log/slog"
	"os"
	"strings"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/client"
	"go.durable-workflow.com/sdk/worker"
	"go.durable-workflow.com/sdk/workflow"
)

// TestPublishedServerCleanupUsesEveryStep cancels a run whose cleanup takes one
// step of every kind and reports the ones that the worker or the Server refused.
func TestPublishedServerCleanupUsesEveryStep(t *testing.T) {
	endpoint, token := os.Getenv("DW_TEST_SERVER_URL"), os.Getenv("DW_TEST_SERVER_TOKEN")
	if endpoint == "" {
		t.Skip("set DW_TEST_SERVER_URL and DW_TEST_SERVER_TOKEN to run against a published Server image")
	}
	type input struct {
		Role string `json:"role"`
	}
	sdk, err := client.New(client.Config{Endpoint: endpoint, Token: token})
	if err != nil {
		t.Fatal(err)
	}
	echo := dw.Activity[input, string]("echo")
	call := func(ctx workflow.Context) (string, error) {
		return workflow.CallActivity(ctx, echo, input{Role: "step"})
	}
	brief := func(ctx workflow.Context) (string, error) { return "", workflow.Sleep(ctx, time.Second) }
	stream := dw.MessageStream[input]("notes")
	proceed := dw.Signal[input]("go")
	never := func() bool { return false }
	for name, step := range map[string]func(workflow.Context, dw.WorkflowRef[input, string]) error{
		"activity": func(ctx workflow.Context, _ dw.WorkflowRef[input, string]) error { _, err := call(ctx); return err },
		"local activity": func(ctx workflow.Context, _ dw.WorkflowRef[input, string]) error {
			_, err := workflow.CallLocalActivity(ctx, echo, input{})
			return err
		},
		"local activities in a group": func(ctx workflow.Context, _ dw.WorkflowRef[input, string]) error {
			local := func(ctx workflow.Context) (string, error) { return workflow.CallLocalActivity(ctx, echo, input{}) }
			_, err := workflow.Parallel(ctx, local, local)
			return err
		},
		"timer": func(ctx workflow.Context, _ dw.WorkflowRef[input, string]) error {
			return workflow.Sleep(ctx, time.Second)
		},
		"side effect": func(ctx workflow.Context, _ dw.WorkflowRef[input, string]) error {
			_, err := workflow.SideEffect(ctx, func() (string, error) { return "x", nil })
			return err
		},
		"version": func(ctx workflow.Context, _ dw.WorkflowRef[input, string]) error {
			_, err := workflow.GetVersion(ctx, "cleanup", 1, 2)
			return err
		},
		"memo": func(ctx workflow.Context, _ dw.WorkflowRef[input, string]) error {
			return workflow.UpsertMemo(ctx, map[string]any{"cleaned": true})
		},
		"group": func(ctx workflow.Context, _ dw.WorkflowRef[input, string]) error {
			_, err := workflow.Parallel(ctx, call, brief)
			return err
		},
		"race": func(ctx workflow.Context, _ dw.WorkflowRef[input, string]) error {
			work, err := workflow.PrepareActivity(echo, input{})
			if err == nil {
				_, err = workflow.Select(ctx, work, workflow.PrepareTimer(time.Minute))
			}
			return err
		},
		"race that the timer wins": func(ctx workflow.Context, _ dw.WorkflowRef[input, string]) error {
			work, err := workflow.PrepareActivityWithOptions(echo, input{}, workflow.ActivityOptions{TaskQueue: "nobody"})
			if err == nil {
				_, err = workflow.Select(ctx, work, workflow.PrepareTimer(time.Second))
			}
			return err
		},
		"group that ends with a failure": func(ctx workflow.Context, _ dw.WorkflowRef[input, string]) error {
			never := func(ctx workflow.Context) (string, error) {
				return workflow.CallActivityWithOptions(ctx, echo, input{}, workflow.ActivityOptions{TaskQueue: "nobody"})
			}
			refused := func(ctx workflow.Context) (string, error) {
				return workflow.CallActivity(ctx, dw.Activity[input, string]("refuse"), input{})
			}
			if _, err := workflow.Parallel(ctx, never, refused); err == nil {
				return errors.New("the group succeeded")
			}
			return nil
		},
		"child": func(ctx workflow.Context, flow dw.WorkflowRef[input, string]) error {
			_, err := workflow.CallChildWorkflow(ctx, flow, input{Role: "child"})
			return err
		},
		"children in a group": func(ctx workflow.Context, flow dw.WorkflowRef[input, string]) error {
			child := func(ctx workflow.Context) (string, error) {
				return workflow.CallChildWorkflow(ctx, flow, input{Role: "child"})
			}
			_, err := workflow.Parallel(ctx, child, child)
			return err
		},
		"condition with a limit": func(ctx workflow.Context, _ dw.WorkflowRef[input, string]) error {
			_, err := workflow.AwaitCondition(ctx, workflow.ConditionOptions{Key: "never", Revision: "v1", Timeout: time.Second}, never)
			return err
		},
		"signal": func(ctx workflow.Context, _ dw.WorkflowRef[input, string]) error {
			_, err := workflow.AwaitSignal(ctx, proceed)
			return err
		},
		"stream": func(ctx workflow.Context, _ dw.WorkflowRef[input, string]) error {
			return workflow.CloseStream(ctx, "progress", time.Hour)
		},
		"message": func(ctx workflow.Context, _ dw.WorkflowRef[input, string]) error {
			_, err := workflow.ReceiveMessages(ctx, stream, 1)
			return err
		},
		"scope with an activity": func(ctx workflow.Context, _ dw.WorkflowRef[input, string]) error {
			return workflow.WithCancellationScope(ctx, workflow.CancellationScopeOptions{}, func(ctx workflow.Context, _ *workflow.CancellationScope) error { _, err := call(ctx); return err })
		},
		"scope with a child": func(ctx workflow.Context, flow dw.WorkflowRef[input, string]) error {
			return workflow.WithCancellationScope(ctx, workflow.CancellationScopeOptions{}, func(ctx workflow.Context, _ *workflow.CancellationScope) error {
				_, err := workflow.CallChildWorkflow(ctx, flow, input{Role: "child"})
				return err
			})
		},
	} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			queue := "steps-" + strings.ToLower(rand.Text())
			flow := dw.Workflow[input, string](queue)
			answers := make(chan string, 4)
			register := func() *worker.Registry {
				var registry worker.Registry
				if err := errors.Join(
					worker.RegisterWorkflow(&registry, flow, func(ctx workflow.Context, in input) (string, error) {
						if in.Role == "child" {
							return "done", workflow.Sleep(ctx, time.Second)
						}
						cancelled := workflow.Sleep(ctx, time.Hour)
						text := "ok"
						if err := step(ctx, flow); err != nil {
							text = err.Error()
						}
						if _, err := workflow.CallActivity(ctx, echo, input{Role: "cleanup: " + text}); err != nil {
							return "", err
						}
						return "", cancelled
					}),
					worker.RegisterSignal(&registry, flow, proceed, func(workflow.Context, input) error { return nil }),
					worker.RegisterActivity(&registry, dw.Activity[input, string]("refuse"), func(context.Context, input) (string, error) {
						return "", &dw.ApplicationError{Type: "Refused", Message: "refused", NonRetryable: true}
					}),
					worker.RegisterActivity(&registry, echo, func(_ context.Context, in input) (string, error) {
						if text, last := strings.CutPrefix(in.Role, "cleanup: "); last {
							answers <- text
						}
						return in.Role, nil
					}),
				); err != nil {
					t.Fatal(err)
				}
				return &registry
			}
			run, err := client.Start(ctx, sdk, flow, client.StartOptions{WorkflowID: queue, TaskQueue: queue}, input{Role: "cancelled"})
			if err != nil {
				t.Fatal(err)
			}
			var logged lockedBuffer
			running := worker.New(register(), worker.Config{Endpoint: endpoint, Token: token, TaskQueue: queue, WorkerID: queue,
				Logger: slog.New(slog.NewTextHandler(&logged, nil))})
			workerCtx, stop := context.WithCancel(context.Background())
			stopped := make(chan struct{})
			go func() { defer close(stopped); _ = running.Run(workerCtx) }()
			defer func() { stop(); <-stopped }()
			for waiting := false; !waiting; time.Sleep(50 * time.Millisecond) {
				for event, failed := range run.HistoryEvents(ctx, client.HistoryOptions{}) {
					if failed != nil {
						t.Fatal(failed)
					}
					waiting = waiting || event.EventType == "TimerScheduled"
				}
			}
			if _, err := run.Cancel(ctx, client.CancelOptions{}); err != nil {
				t.Fatal(err)
			}
			switch name {
			case "signal":
				time.Sleep(time.Second)
				err = client.Signal(ctx, run, proceed, input{Role: "go"})
			case "message":
				_, err = client.AppendMessage(ctx, run, stream, "m-1", input{Role: "note"})
			}
			if err != nil {
				t.Fatal(err)
			}
			_, err = run.Result(ctx)
			var closed *client.Error
			if !errors.As(err, &closed) || closed.Code != "cancelled" {
				t.Fatalf("the run ended with %v\n%s", err, logged.String())
			}
			history, err := run.ExportPortableHistory(ctx, client.PortableHistoryOptions{})
			if err != nil {
				t.Fatal(err)
			}
			if err := worker.ReplayExport(ctx, register(), history); err != nil {
				t.Fatalf("the replay failed: %v", err)
			}
			if text := <-answers; text != "ok" {
				t.Fatalf("the step answered %q", text)
			}
		})
	}
}
