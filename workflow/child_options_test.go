package workflow

import (
	"strings"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
)

// Child options the Server would refuse are refused before the child is
// prepared.
func TestChildWorkflowOptionsAreChecked(t *testing.T) {
	type order struct{ ID string }
	ref := dw.Workflow[order, string]("orders.child")
	for want, options := range map[string]ChildWorkflowOptions{
		"workflow ID":       {WorkflowID: "has space"},
		"workflow ID ":      {WorkflowID: ".."},
		"workflow ID  ":     {WorkflowID: strings.Repeat("a", 129)},
		"task queue":        {TaskQueue: " queue"},
		"task queue ":       {TaskQueue: strings.Repeat("q", 192)},
		"retry backoff":     {RetryPolicy: &ChildWorkflowRetryPolicy{Backoff: []time.Duration{time.Millisecond}}},
		"max attempts":      {RetryPolicy: &ChildWorkflowRetryPolicy{MaxAttempts: -1}},
		"timeouts":          {RunTimeout: 1500 * time.Millisecond},
		"timeouts ":         {ExecutionTimeout: -time.Second},
		"run timeout":       {ExecutionTimeout: time.Second, RunTimeout: 2 * time.Second},
		"cleanup":           {RunTimeout: time.Minute, TimeoutCleanup: 500 * time.Millisecond},
		"cleanup ":          {RunTimeout: 48 * time.Hour, TimeoutCleanup: 25 * time.Hour},
		"execution or run":  {TimeoutCleanup: time.Second},
		"shorter than each": {ExecutionTimeout: time.Minute, RunTimeout: 10 * time.Second, TimeoutCleanup: 10 * time.Second},
	} {
		future := PrepareChildWorkflowWithOptions(ref, order{}, options)
		if refused := future.operation.refused; refused == nil || !strings.Contains(refused.Error(), strings.TrimSpace(want)) {
			t.Errorf("%+v = %v, want an error about %q", options, refused, strings.TrimSpace(want))
		}
	}
	future := PrepareChildWorkflowWithOptions(ref, order{}, ChildWorkflowOptions{
		WorkflowID: "order-1.child", TaskQueue: "children", RetryPolicy: &ChildWorkflowRetryPolicy{MaxAttempts: 2},
		ExecutionTimeout: time.Minute, RunTimeout: time.Minute, TimeoutCleanup: 59 * time.Second,
	})
	if err := future.operation.refused; err != nil {
		t.Fatal(err)
	}
	prepared := future.operation.child
	if prepared.WorkflowID != "order-1.child" || prepared.TaskQueue != "children" || prepared.RetryPolicy.MaxAttempts != 2 ||
		prepared.ExecutionTimeoutSeconds != 60 || prepared.RunTimeoutSeconds != 60 || prepared.TimeoutCleanupSeconds != 59 {
		t.Fatalf("prepared %+v", prepared)
	}
}
