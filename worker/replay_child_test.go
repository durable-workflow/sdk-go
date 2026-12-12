package worker

import (
	"testing"
	"time"

	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/internal/workflowcontext"
	"go.durable-workflow.com/sdk/worker/interop"
	"go.durable-workflow.com/sdk/workflow"
)

func TestReplayChildWorkflowPreservesOfflinePositionalArguments(t *testing.T) {
	var calls int
	var actual string
	ctx := workflowcontext.WithChildRuntime(workflowcontext.New(time.Time{}),
		func(_, arguments string, _ workflowcontext.ChildWorkflowOptions, result any, _ workflowcontext.Source) error {
			calls++
			actual = arguments
			*result.(*avro.Value) = avro.String("charge")
			return nil
		})
	args := []avro.Value{avro.String("order"), avro.String("reservation")}
	if _, err := interop.ReplayChildWorkflow(workflow.Context(ctx), "fixture.child", args...); err == nil || calls != 0 {
		t.Fatalf("live context returned %v and invoked the child %d times", err, calls)
	}
	result, err := interop.ReplayChildWorkflow(workflow.Context(workflowcontext.WithOfflineReplay(ctx, true)), "fixture.child", args...)
	if err != nil || !result.Equal(avro.String("charge")) || calls != 1 {
		t.Fatalf("offline context returned %v, %v and invoked the child %d times", result, err, calls)
	}
	decoded, err := avro.DecodeBlob(actual)
	if err != nil || !decoded.Equal(avro.Array(args...)) {
		t.Fatalf("child arguments decoded as %v, %v", decoded, err)
	}
}
