package worker

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	durableworkflow "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/workflow"
)

// The workflow that recorded the Native 3.62.0 prepared local activity
// exports in testdata (sdk-go#290), from workflowtest's live test of the
// pinned dev server. See testdata/README.md.
type preparedLiveCase struct {
	Case string `json:"case"`
}

type preparedLiveItem struct {
	Name string `json:"name"`
}

const preparedLiveQueue = "fixture.dev-server-prepared-local"

var (
	preparedLiveFlow   = durableworkflow.Workflow[preparedLiveCase, string](preparedLiveQueue)
	preparedLiveGreet  = durableworkflow.Activity[preparedLiveItem, string](preparedLiveQueue + ".greet")
	preparedLiveBlock  = durableworkflow.Activity[preparedLiveItem, string](preparedLiveQueue + ".block")
	preparedLiveRemote = durableworkflow.Activity[preparedLiveItem, string](preparedLiveQueue + ".remote")
)

func preparedLiveWorkflow(ctx workflow.Context, in preparedLiveCase) (string, error) {
	switch in.Case {
	case "scoped":
		var got string
		err := workflow.WithCancellationScope(ctx, workflow.CancellationScopeOptions{}, func(ctx workflow.Context, _ *workflow.CancellationScope) error {
			var err error
			got, err = workflow.CallLocalActivityWithOptions(ctx, preparedLiveGreet, preparedLiveItem{Name: "flaky-scoped"}, workflow.LocalActivityOptions{
				StartToCloseTimeout: 30 * time.Second,
				RetryPolicy:         &workflow.ActivityRetryPolicy{MaxAttempts: 3, Backoff: []time.Duration{time.Second}},
			})
			return err
		})
		if err != nil {
			return "", err
		}
		if err := workflow.Sleep(ctx, time.Second); err != nil {
			return "", err
		}
		return got, nil
	case "try_cancel", "wait":
		policy := workflow.ActivityCancellationTryCancel
		if in.Case == "wait" {
			policy = workflow.ActivityCancellationWaitForStop
		}
		var inside error
		err := workflow.WithCancellationScope(ctx, workflow.CancellationScopeOptions{}, func(ctx workflow.Context, _ *workflow.CancellationScope) error {
			_, inside = workflow.CallLocalActivityWithOptions(ctx, preparedLiveBlock, preparedLiveItem{Name: in.Case}, workflow.LocalActivityOptions{
				StartToCloseTimeout: time.Minute, CancellationPolicy: policy,
			})
			return nil // the run's own cancellation arrives at the timer
		})
		var cancelled *workflow.CancellationError
		if err != nil || !errors.As(inside, &cancelled) || cancelled.ScopeID == "" {
			return "", fmt.Errorf("%s: scope returned %v", in.Case, err)
		}
		return "", workflow.Sleep(ctx, time.Hour)
	case "parallel":
		results, err := workflow.Parallel(ctx,
			func(ctx workflow.Context) (string, error) {
				return workflow.CallLocalActivity(ctx, preparedLiveGreet, preparedLiveItem{Name: "one"})
			},
			func(ctx workflow.Context) (string, error) {
				return workflow.CallLocalActivityWithOptions(ctx, preparedLiveGreet, preparedLiveItem{Name: "flaky-two"}, workflow.LocalActivityOptions{
					RetryPolicy: &workflow.ActivityRetryPolicy{MaxAttempts: 2, Backoff: []time.Duration{time.Second}},
				})
			},
			func(ctx workflow.Context) (string, error) {
				return workflow.CallActivityWithOptions(ctx, preparedLiveRemote, preparedLiveItem{Name: "three"}, workflow.ActivityOptions{
					StartToCloseTimeout: 30 * time.Second, RetryPolicy: &workflow.ActivityRetryPolicy{MaxAttempts: 1},
				})
			},
		)
		if err != nil {
			return "", err
		}
		return strings.Join(results, ", "), nil
	case "recover":
		var got string
		err := workflow.WithCancellationScope(ctx, workflow.CancellationScopeOptions{}, func(ctx workflow.Context, _ *workflow.CancellationScope) error {
			var err error
			got, err = workflow.CallLocalActivityWithOptions(ctx, preparedLiveBlock, preparedLiveItem{Name: "recover"}, workflow.LocalActivityOptions{
				StartToCloseTimeout: 5 * time.Minute,
				RetryPolicy:         &workflow.ActivityRetryPolicy{MaxAttempts: 2},
			})
			return err
		})
		return got, err
	}
	return "", fmt.Errorf("unknown case %q", in.Case)
}

// preparedLiveExports are the recorded runs.
var preparedLiveExports = []string{"scoped", "try-cancel", "wait", "parallel", "recovered", "deregistered"}

func TestNativePreparedLocalActivityExportsReplay(t *testing.T) {
	var registry Registry
	if err := RegisterWorkflow(&registry, preparedLiveFlow, preparedLiveWorkflow); err != nil {
		t.Fatal(err)
	}
	ran := false
	for _, activity := range []durableworkflow.ActivityRef[preparedLiveItem, string]{preparedLiveGreet, preparedLiveBlock, preparedLiveRemote} {
		if err := RegisterActivity(&registry, activity, func(context.Context, preparedLiveItem) (string, error) {
			ran = true
			return "", errors.New("replay ran an activity")
		}); err != nil {
			t.Fatal(err)
		}
	}
	for _, name := range preparedLiveExports {
		t.Run(name, func(t *testing.T) {
			export, err := os.ReadFile("testdata/native-3.62.0-prepared-local-" + name + "-export.json")
			if err != nil {
				t.Fatal(err)
			}
			if err := ReplayExport(t.Context(), &registry, export); err != nil {
				t.Fatal(err)
			}
		})
	}
	if ran {
		t.Error("replay ran a recorded local activity")
	}
}

// A changed local activity fails replay of a prepared history.
func TestNativePreparedLocalActivityExportRefusesAChangedCall(t *testing.T) {
	var registry Registry
	if err := RegisterWorkflow(&registry, preparedLiveFlow, func(ctx workflow.Context, in preparedLiveCase) (string, error) {
		var got string
		err := workflow.WithCancellationScope(ctx, workflow.CancellationScopeOptions{}, func(ctx workflow.Context, _ *workflow.CancellationScope) error {
			var err error
			got, err = workflow.CallLocalActivity(ctx, preparedLiveGreet, preparedLiveItem{Name: "changed"})
			return err
		})
		return got, err
	}); err != nil {
		t.Fatal(err)
	}
	export, err := os.ReadFile("testdata/native-3.62.0-prepared-local-scoped-export.json")
	if err != nil {
		t.Fatal(err)
	}
	var mismatch *ShapeMismatch
	if err := ReplayExport(t.Context(), &registry, export); !errors.As(err, &mismatch) || mismatch.Reason != "activity_identity_mismatch" {
		t.Fatalf("changed call replay = %v", err)
	}
}
