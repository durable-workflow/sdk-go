package workflowtest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/client"
	"go.durable-workflow.com/sdk/worker"
	"go.durable-workflow.com/sdk/workflow"
)

// A retry attempt reads the last heartbeat details of the attempt before it
// on the pinned dev server (sdk-go#452).
func TestPublishedDevServerResumesFromAHeartbeat(t *testing.T) {
	server, sdk, ctx := requireDevServer(t)
	const queue = "fixture.dev-server-heartbeat"
	flow := dw.Workflow[item, string](queue)
	copyFiles := dw.Activity[item, string](queue + ".copy")
	var registry worker.Registry
	if err := worker.RegisterWorkflow(&registry, flow, func(ctx workflow.Context, in item) (string, error) {
		return workflow.CallActivityWithOptions(ctx, copyFiles, in, workflow.ActivityOptions{
			StartToCloseTimeout: 30 * time.Second,
			RetryPolicy:         &workflow.ActivityRetryPolicy{MaxAttempts: 2, Backoff: []time.Duration{time.Second}},
		})
	}); err != nil {
		t.Fatal(err)
	}
	if err := worker.RegisterActivity(&registry, copyFiles, func(ctx context.Context, in item) (string, error) {
		info, _ := worker.ActivityInfoFromContext(ctx)
		checkpoint, err := worker.LastActivityHeartbeat(ctx)
		if err != nil {
			return "", err
		}
		if info.AttemptNumber == 1 {
			if checkpoint != nil {
				return "", errors.New("a first attempt read a checkpoint")
			}
			if err := worker.RecordActivityHeartbeat(ctx, worker.ActivityProgress{Details: json.RawMessage(`{"copied":3}`)}); err != nil {
				return "", err
			}
			// A later heartbeat without details doesn't replace it.
			if err := worker.RecordActivityHeartbeat(ctx, worker.ActivityProgress{Message: "still copying"}); err != nil {
				return "", err
			}
			return "", errors.New("disk full")
		}
		if checkpoint == nil {
			return "", errors.New("the retry has no checkpoint")
		}
		var progress struct {
			Copied int `json:"copied"`
		}
		if err := json.Unmarshal(checkpoint.Details, &progress); err != nil || checkpoint.RecordedAt.IsZero() {
			return "", fmt.Errorf("checkpoint %+v: %v", checkpoint, err)
		}
		return fmt.Sprintf("%s resumed at %d", in.Name, progress.Copied), nil
	}); err != nil {
		t.Fatal(err)
	}
	runRegisteredWorker(t, server, &registry, queue)
	handle, err := client.Start(ctx, sdk, flow, client.StartOptions{WorkflowID: "heartbeat-1", TaskQueue: queue}, item{Name: "photos"})
	if err != nil {
		t.Fatal(err)
	}
	if result, err := handle.Result(ctx); err != nil || result != "photos resumed at 3" {
		t.Fatalf("result = %q, %v", result, err)
	}
}
