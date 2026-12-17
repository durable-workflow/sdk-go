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

// The pinned dev server runs nested Parallel groups: activities nested in
// an activity group, children nested in a mixed group, and a nested child
// failure that resumes the parent at once. Each leaf carries its full group
// path, and the histories replay (sdk-go#292).
func TestPublishedDevServerRunsNestedParallelGroups(t *testing.T) {
	server, sdk, ctx := requireDevServer(t)
	const queue = "fixture.dev-server-nested-groups"
	childFlow := dw.Workflow[item, string](queue + ".child")
	activities := dw.Workflow[dw.Unit, string](queue + ".activities")
	mixed := dw.Workflow[dw.Unit, string](queue + ".mixed")
	failing := dw.Workflow[dw.Unit, string](queue + ".failing")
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
	activity := func(name string) func(workflow.Context) (string, error) {
		return func(ctx workflow.Context) (string, error) { return workflow.CallActivity(ctx, echo, item{Name: name}) }
	}
	child := func(name string) func(workflow.Context) (string, error) {
		return func(ctx workflow.Context) (string, error) {
			return workflow.CallChildWorkflow(ctx, childFlow, item{Name: name})
		}
	}
	nest := func(branches ...func(workflow.Context) (string, error)) func(workflow.Context) (string, error) {
		return func(ctx workflow.Context) (string, error) {
			values, err := workflow.Parallel(ctx, branches...)
			return "[" + strings.Join(values, ", ") + "]", err
		}
	}
	if err := worker.RegisterWorkflow(&registry, activities, func(ctx workflow.Context, _ dw.Unit) (string, error) {
		values, err := workflow.Parallel(ctx, activity("a"), nest(activity("b"), activity("c")))
		return strings.Join(values, ", "), err
	}); err != nil {
		t.Fatal(err)
	}
	if err := worker.RegisterWorkflow(&registry, mixed, func(ctx workflow.Context, _ dw.Unit) (string, error) {
		sleep := func(ctx workflow.Context) (string, error) { return "slept", workflow.Sleep(ctx, time.Second) }
		values, err := workflow.Parallel(ctx, sleep, nest(child("b"), child("c")), activity("d"))
		return strings.Join(values, ", "), err
	}); err != nil {
		t.Fatal(err)
	}
	if err := worker.RegisterWorkflow(&registry, failing, func(ctx workflow.Context, _ dw.Unit) (string, error) {
		_, err := workflow.Parallel(ctx, activity("a"), nest(child("slow"), child("fail-fast")))
		var childError *dw.ChildWorkflowError
		if !errors.As(err, &childError) {
			return "", errors.New("nested group did not return the child failure")
		}
		return "caught " + childError.Cause.Message, nil
	}); err != nil {
		t.Fatal(err)
	}
	runWorker(t, server, &registry, queue)
	for _, test := range []struct {
		flow   dw.WorkflowRef[dw.Unit, string]
		want   string
		groups []string
	}{
		{activities, "activity a, [activity b, activity c]", []string{`"parallel-activities:1:3"`, `"parallel-activities:2:2"`}},
		{mixed, "slept, [child b, child c], activity d", []string{`"parallel-calls:1:4"`, `"parallel-children:2:2"`}},
		{failing, "caught child fail-fast failed", []string{`"parallel-calls:1:3"`, `"parallel-children:2:2"`}},
	} {
		t.Run(test.flow.Name(), func(t *testing.T) {
			handle, err := client.Start(ctx, sdk, test.flow, client.StartOptions{WorkflowID: test.flow.Name(), TaskQueue: queue}, dw.Unit{})
			if err != nil {
				t.Fatal(err)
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
			for _, group := range test.groups {
				if !strings.Contains(string(export), group) {
					t.Errorf("history does not carry %s", group)
				}
			}
			if err := worker.ReplayExport(ctx, &registry, export); err != nil {
				t.Fatalf("replay: %v", err)
			}
		})
	}
}
