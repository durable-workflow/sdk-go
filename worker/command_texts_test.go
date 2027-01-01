package worker

import (
	"strings"
	"testing"
	"time"

	"go.durable-workflow.com/sdk/avro"

	durableworkflow "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/workflow"
)

type textInput struct{ Value string }

// The Server refuses a command with a NUL in a text, each time the worker sends
// it, and encoding/json changes invalid UTF-8 without a word. So the call is an
// error, and the workflow task goes on without the command.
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
	for name, call := range calls {
		for _, text := range []string{"a\x00b", "a\xffb"} {
			result := runTextWorkflow(t, func(ctx workflow.Context) error { return call(ctx, text) })
			if result.err == nil || !strings.Contains(result.err.Error(), "NUL") && !strings.Contains(result.err.Error(), "name") &&
				!strings.Contains(result.err.Error(), "1 to 191 bytes") || result.command != nil || len(result.prefix) != 0 {
				t.Errorf("%s with %q: result = %+v", name, text, result)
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
