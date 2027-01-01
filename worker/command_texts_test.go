package worker

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"go.durable-workflow.com/sdk/avro"

	durableworkflow "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/internal/transport"
	"go.durable-workflow.com/sdk/internal/workflowcontext"
	"go.durable-workflow.com/sdk/payload"
	"go.durable-workflow.com/sdk/workflow"
)

type textInput struct{ Value string }

// The Server refuses a command with a NUL in a text, each time the worker sends
// it, and encoding/json changes invalid UTF-8 without a word. Such a call is a
// mistake in the workflow's code, so the task fails with it.
func TestACallRefusesATextThatTheServerCannotTake(t *testing.T) {
	step := durableworkflow.Activity[textInput, string]("step")
	child := durableworkflow.Workflow[textInput, string]("child")
	service := durableworkflow.ServiceOperation[textInput, string]("e", "s", "o")
	in := textInput{}
	one := func(_ any, err error) error { return err }
	calls := map[string]func(ctx workflow.Context, text string) error{
		"activity": func(ctx workflow.Context, text string) error {
			return one(workflow.CallActivity(ctx, durableworkflow.Activity[textInput, string](text), in))
		},
		"local activity": func(ctx workflow.Context, text string) error {
			return one(workflow.CallLocalActivity(ctx, durableworkflow.Activity[textInput, string](text), in))
		},
		"activity queue": func(ctx workflow.Context, text string) error {
			return one(workflow.CallActivityWithOptions(ctx, step, in, workflow.ActivityOptions{TaskQueue: text}))
		},
		"error type": func(ctx workflow.Context, text string) error {
			retry := &workflow.ActivityRetryPolicy{MaxAttempts: 2, NonRetryableErrorTypes: []string{text}}
			return one(workflow.CallActivityWithOptions(ctx, step, in, workflow.ActivityOptions{RetryPolicy: retry}))
		},
		"child": func(ctx workflow.Context, text string) error {
			return one(workflow.CallChildWorkflow(ctx, durableworkflow.Workflow[textInput, string](text), in))
		},
		"child queue": func(ctx workflow.Context, text string) error {
			return one(workflow.CallChildWorkflowWithOptions(ctx, child, in, workflow.ChildWorkflowOptions{TaskQueue: text}))
		},
		"next type": func(ctx workflow.Context, text string) error {
			return workflow.ContinueAsNewWithOptions(ctx, workflow.ContinueAsNewOptions{WorkflowType: text}, in)
		},
		"next queue": func(ctx workflow.Context, text string) error {
			return workflow.ContinueAsNewWithOptions(ctx, workflow.ContinueAsNewOptions{TaskQueue: text}, in)
		},
		"attribute name": func(ctx workflow.Context, text string) error {
			return workflow.UpsertSearchAttributes(ctx, workflow.SearchAttributeInt(text, 1))
		},
		"string": func(ctx workflow.Context, text string) error {
			return workflow.UpsertSearchAttributes(ctx, workflow.SearchAttributeString("Note", text))
		},
		"keywords": func(ctx workflow.Context, text string) error {
			return workflow.UpsertSearchAttributes(ctx, workflow.SearchAttributeKeywordList("Tags", "good", text))
		},
		"item type": func(ctx workflow.Context, text string) error {
			return workflow.AppendStream(ctx, "out", workflow.StreamItem{ItemType: text, Payload: 1})
		},
		"version": func(ctx workflow.Context, text string) error {
			return one(workflow.GetVersion(ctx, text, 1, 1))
		},
		"condition": func(ctx workflow.Context, text string) error {
			return workflow.AwaitCondition(ctx, workflow.ConditionOptions{Key: text, Revision: "v1"}, func() bool { return true })
		},
	}
	for name, options := range map[string]func(text string) workflow.ServiceOperationOptions{
		"memo": func(text string) workflow.ServiceOperationOptions {
			return workflow.ServiceOperationOptions{Memo: map[string]any{"k": []any{map[string]any{"in": &textInput{text}}}}}
		},
		"memo key": func(text string) workflow.ServiceOperationOptions {
			return workflow.ServiceOperationOptions{Memo: map[string]any{text: 1}}
		},
		"label": func(text string) workflow.ServiceOperationOptions {
			return workflow.ServiceOperationOptions{Labels: map[string]string{"k": text}}
		},
		"metadata": func(text string) workflow.ServiceOperationOptions {
			return workflow.ServiceOperationOptions{Metadata: map[string]string{"k": text}}
		},
		"attribute": func(text string) workflow.ServiceOperationOptions {
			return workflow.ServiceOperationOptions{SearchAttributes: map[string]any{"Cust": text}}
		},
	} {
		calls["service operation, "+name] = func(ctx workflow.Context, text string) error {
			return one(workflow.CallServiceOperation(ctx, service, in, options(text)))
		}
	}
	for name, prepare := range map[string]func(text string) workflow.Awaitable{
		"an activity": func(text string) workflow.Awaitable {
			return workflow.PrepareActivityWithOptions(step, in, workflow.ActivityOptions{TaskQueue: text})
		},
		"a child": func(text string) workflow.Awaitable {
			return workflow.PrepareChildWorkflowWithOptions(child, in, workflow.ChildWorkflowOptions{TaskQueue: text})
		},
		"a signal": func(text string) workflow.Awaitable {
			return workflow.PrepareSignal(durableworkflow.Signal[textInput](text))
		},
	} {
		calls["select with "+name] = func(ctx workflow.Context, text string) error {
			future := prepare(text)
			return one(workflow.Select(ctx, future, workflow.PrepareTimer(time.Hour)))
		}
	}
	for name, call := range calls {
		for _, text := range []string{"a\x00b", "a\xffb"} {
			result := runTextWorkflow(t, func(ctx workflow.Context) error {
				// The error doesn't count, whatever the workflow does with it.
				_ = call(ctx, text)
				return workflow.Sleep(ctx, time.Hour)
			})
			if result.err == nil || result.workflowReturnedError || result.command != nil || len(result.prefix) != 0 {
				t.Errorf("%s with %q: result = %+v", name, text, result)
				continue
			}
			var wrong *workflowcontext.WrongCall
			if !errors.As(result.err, &wrong) {
				continue // GetVersion and AwaitCondition have errors of their own.
			}
			if text := wrong.Error(); !strings.Contains(text, "a") || !strings.Contains(text, "(command_texts_test.go:") {
				t.Errorf("%s: %s", name, text)
			}
			if text := wrong.WithoutValue(); strings.Contains(text, `\x`) || !strings.Contains(text, "UTF-8") {
				t.Errorf("%s, without the value: %s", name, text)
			}
		}
	}
}

func TestAStreamsErrorReasonIsRepaired(t *testing.T) {
	result := runTextWorkflow(t, func(ctx workflow.Context) error { return workflow.FailStream(ctx, "out", "a\x00b\xffc", 0) })
	if result.err != nil || len(result.prefix) != 1 || result.prefix[0].WorkflowStream.ErrorReason != "a�b�c" {
		t.Fatalf("result = %+v, err = %v", result, result.err)
	}
}

func runTextWorkflow(t *testing.T, body func(workflow.Context) error) replayResult {
	t.Helper()
	input, err := avro.Marshal("in")
	if err != nil {
		t.Fatal(err)
	}
	handler := bindHandler(RegistrationSite{}, func(ctx workflow.Context, _ string) (string, error) { return "done", body(ctx) })
	result, _ := runWorkflowReplay(t.Context(), scopeTestStart(), time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC), input, handler,
		replayOptions{runID: "run-1", streamIdentity: "task-1"})
	return result
}

// A future that was prepared with a mistake fails the task at its first use.
func TestAFutureOfAWrongCallFailsTheTask(t *testing.T) {
	child := func() *workflow.Future[string] {
		future := workflow.PrepareChildWorkflow(durableworkflow.Workflow[textInput, string]("child"), textInput{})
		return future
	}
	activity := workflow.PrepareActivity(durableworkflow.Activity[textInput, string]("step"), textInput{})
	claimed := child()
	workflow.PrepareChildGroup(claimed)
	twice := child()
	for name, futures := range map[string][]*workflow.Future[string]{
		"no children": nil, "an activity": {activity}, "one child twice": {twice, twice}, "another group's child": {child(), claimed},
	} {
		group := workflow.PrepareChildGroup(futures...)
		result := runTextWorkflow(t, func(ctx workflow.Context) error {
			_, _ = group.Get(ctx)
			return nil
		})
		if result.err == nil || result.workflowReturnedError || result.command != nil || len(result.prefix) != 0 {
			t.Errorf("%s: result = %+v", name, result)
		}
	}
	condition := workflow.PrepareCondition(workflow.ConditionOptions{Key: "k", Revision: "v1"}, nil)
	result := runTextWorkflow(t, func(ctx workflow.Context) error {
		_, _ = condition.Get(ctx)
		return nil
	})
	if result.err == nil || result.workflowReturnedError || result.command != nil {
		t.Errorf("no predicate: result = %+v", result)
	}
}

// With a payload protector, the Server gets the rule and the place, and the
// value stays in the worker's log.
func TestAReportOfAWrongCallLeavesAProtectedValueOut(t *testing.T) {
	wrong := workflowcontext.WrongAt(workflowcontext.Source{File: "/src/order.go", Line: 7}, "the queue must be UTF-8", "secret")
	for want, protector := range map[string]payload.Protector{
		`Go workflow task failed: the queue must be UTF-8, not "secret" (order.go:7)`: nil,
		"Go workflow task failed: the queue must be UTF-8 (order.go:7)":               &commandPayloadProtector{},
	} {
		var body struct{ Failure workflowTaskFailure }
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_ = json.NewDecoder(r.Body).Decode(&body)
			_, _ = io.WriteString(w, `{"recorded":true}`)
		}))
		client, err := transport.New(transport.Config{Endpoint: server.URL})
		if err != nil {
			t.Fatal(err)
		}
		registration := &Registration{http: client, payloadCodec: payload.Codec{Protector: protector}}
		err = registration.failWorkflowTask(t.Context(), workflowTaskPath+"/task-1", &workflowClaim{}, wrong)
		server.Close()
		if err != nil || body.Failure.Message != want || protector != nil && body.Failure.StackTrace != "" {
			t.Errorf("reported %+v, %v, want %q", body.Failure, err, want)
		}
	}
}

// A signal handler that hides the error of a mistake fails the task as well.
func TestAMistakeInASignalHandlerIsNotLost(t *testing.T) {
	r := &workflowReplay{}
	reached := false
	hides := bindHandler(RegistrationSite{}, func(ctx workflow.Context, _ textInput) (durableworkflow.Unit, error) {
		var scope *workflow.CancellationScope
		_ = scope.Cancel(ctx, workflow.ScopeCancelOptions{})
		_, _ = workflow.AwaitSignal(ctx, durableworkflow.Signal[textInput]("other"))
		reached = true
		return durableworkflow.Unit{}, nil
	})
	frame := mustAvro(t, textInput{})
	err := r.executeSignalHandler(hides, workflowcontext.ReadOnlyContext(r.operationContext), frame, false)
	if !reached || err == nil || !strings.Contains(err.Error(), "WithCancellationScope") {
		t.Fatalf("the signal handler ended with %v", err)
	}
	fine := bindHandler(RegistrationSite{}, func(workflow.Context, textInput) (durableworkflow.Unit, error) {
		return durableworkflow.Unit{}, nil
	})
	if err := r.executeSignalHandler(fine, workflowcontext.ReadOnlyContext(r.operationContext), frame, false); err != nil {
		t.Fatalf("the next handler ended with %v", err)
	}
}
