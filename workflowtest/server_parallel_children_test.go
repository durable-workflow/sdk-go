package workflowtest

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/client"
	"go.durable-workflow.com/sdk/worker"
	"go.durable-workflow.com/sdk/workflow"
)

type groupNote struct{}

// The pinned dev server runs Parallel groups that hold child workflows: a
// child-only group, a group of a child, an activity and a timer, and a group
// whose failed child resumes the parent at once. The histories replay
// (sdk-go#292).
func TestPublishedDevServerRunsParallelChildGroups(t *testing.T) {
	server, sdk, ctx := requireDevServer(t)
	const queue = "fixture.dev-server-child-groups"
	childFlow := dw.Workflow[item, string](queue + ".child")
	children := dw.Workflow[dw.Unit, string](queue + ".children")
	mixed := dw.Workflow[dw.Unit, string](queue + ".mixed")
	failing := dw.Workflow[dw.Unit, string](queue + ".failing")
	noted := dw.Workflow[dw.Unit, string](queue + ".noted")
	note := dw.Update[item, string](queue + ".note")
	echo := dw.Activity[item, string](queue + ".echo")
	var registry worker.Registry
	if err := worker.RegisterActivity(&registry, echo, func(_ context.Context, in item) (string, error) {
		return "activity " + in.Name, nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := worker.RegisterWorkflow(&registry, childFlow, func(ctx workflow.Context, in item) (string, error) {
		if strings.HasPrefix(in.Name, "fail") {
			return "", &dw.ApplicationError{Type: "fixture.child", Message: "child " + in.Name + " failed", NonRetryable: true}
		}
		if strings.HasPrefix(in.Name, "slow") {
			if err := workflow.Sleep(ctx, 3*time.Second); err != nil {
				return "", err
			}
		}
		return "child " + in.Name, nil
	}); err != nil {
		t.Fatal(err)
	}
	call := func(name string) func(workflow.Context) (string, error) {
		return func(ctx workflow.Context) (string, error) {
			return workflow.CallChildWorkflow(ctx, childFlow, item{Name: name})
		}
	}
	if err := worker.RegisterWorkflow(&registry, children, func(ctx workflow.Context, _ dw.Unit) (string, error) {
		values, err := workflow.Parallel(ctx, call("a"), call("b"), call("c"))
		return strings.Join(values, ", "), err
	}); err != nil {
		t.Fatal(err)
	}
	if err := worker.RegisterWorkflow(&registry, mixed, func(ctx workflow.Context, _ dw.Unit) (string, error) {
		values, err := workflow.Parallel(ctx, call("a"),
			func(ctx workflow.Context) (string, error) { return workflow.CallActivity(ctx, echo, item{Name: "b"}) },
			func(ctx workflow.Context) (string, error) { return "slept", workflow.Sleep(ctx, time.Second) })
		return strings.Join(values, ", "), err
	}); err != nil {
		t.Fatal(err)
	}
	if err := worker.RegisterWorkflow(&registry, failing, func(ctx workflow.Context, _ dw.Unit) (string, error) {
		_, err := workflow.Parallel(ctx, call("slow"), call("fail-fast"))
		var childError *dw.ChildWorkflowError
		if !errors.As(err, &childError) {
			return "", errors.New("group did not return the child failure")
		}
		return "caught " + childError.Cause.Message, nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := worker.RegisterWorkflow(&registry, noted, func(ctx workflow.Context, _ dw.Unit) (string, error) {
		var text string
		ctx = workflow.WithValue(ctx, groupNote{}, &text)
		values, err := workflow.Parallel(ctx, call("slow-a"), call("slow-b"))
		return strings.Join(values, ", ") + "; note: " + text, err
	}); err != nil {
		t.Fatal(err)
	}
	if err := worker.RegisterUpdate(&registry, noted, note, func(ctx workflow.Context, in item) (string, error) {
		*ctx.Value(groupNote{}).(*string) = in.Name
		return "saved " + in.Name, nil
	}); err != nil {
		t.Fatal(err)
	}
	runWorker(t, server, &registry, queue)
	for _, test := range []struct {
		flow  dw.WorkflowRef[dw.Unit, string]
		want  string
		group string
	}{
		{children, "child a, child b, child c", `"parallel-children:1:3"`},
		{mixed, "child a, activity b, slept", `"parallel-calls:1:3"`},
		{failing, "caught child fail-fast failed", `"parallel-children:1:2"`},
		{noted, "child slow-a, child slow-b; note: gift", `"parallel-children:1:2"`},
	} {
		t.Run(test.flow.Name(), func(t *testing.T) {
			handle, err := client.Start(ctx, sdk, test.flow, client.StartOptions{WorkflowID: test.flow.Name(), TaskQueue: queue}, dw.Unit{})
			if err != nil {
				t.Fatal(err)
			}
			if test.flow.Name() == noted.Name() {
				waitForStatus(ctx, t, handle, dw.RunStatusWaiting)
				update, err := client.StartUpdate(ctx, handle, note, item{Name: "gift"}, client.UpdateOptions{})
				if err != nil {
					t.Fatal(err)
				}
				if got, err := update.Result(ctx); err != nil || got != "saved gift" {
					t.Fatalf("update = %q, %v", got, err)
				}
			}
			waitCtx, cancelWait := context.WithTimeout(ctx, 20*time.Second)
			got, err := handle.Result(waitCtx)
			cancelWait()
			if err != nil || got != test.want {
				export, _ := server.ExportHistory(ctx, handle.WorkflowID, handle.RunID)
				t.Fatalf("result = %q, %v\n%s", got, err, export)
			}
			export, err := server.ExportHistory(ctx, handle.WorkflowID, handle.RunID)
			if err != nil {
				t.Fatal(err)
			}
			if !strings.Contains(string(export), test.group) {
				t.Errorf("history does not carry %s", test.group)
			}
			if err := worker.ReplayExport(ctx, &registry, export); err != nil {
				t.Fatalf("replay: %v", err)
			}
		})
	}
}
