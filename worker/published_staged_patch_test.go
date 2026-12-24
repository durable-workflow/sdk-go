package worker_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/client"
	"go.durable-workflow.com/sdk/worker"
	"go.durable-workflow.com/sdk/workflow"
)

// TestPublishedServerRunsGroupsWithAStagedPatch runs groups of activities in
// workflows of a worker that supports an active staged patch.
func TestPublishedServerRunsGroupsWithAStagedPatch(t *testing.T) {
	endpoint, token := os.Getenv("DW_TEST_SERVER_URL"), os.Getenv("DW_TEST_SERVER_TOKEN")
	if endpoint == "" {
		t.Skip("set DW_TEST_SERVER_URL and DW_TEST_SERVER_TOKEN to run against a published Server image")
	}
	type input struct {
		Seconds int `json:"seconds"`
	}
	const patch = "orders.fraud-check"
	work := dw.Activity[input, string]("work")
	call := func(seconds int) func(workflow.Context) (string, error) {
		return func(ctx workflow.Context) (string, error) {
			return workflow.CallActivity(ctx, work, input{Seconds: seconds})
		}
	}
	group := func(seconds ...int) func(workflow.Context) (string, error) {
		return func(ctx workflow.Context) (string, error) {
			var calls []func(workflow.Context) (string, error)
			for _, each := range seconds {
				calls = append(calls, call(each))
			}
			got, err := workflow.Parallel(ctx, calls...)
			return strings.Join(got, ""), err
		}
	}
	shapes := map[string]struct {
		run  func(workflow.Context) (string, error)
		want string
	}{
		"no group":  {call(0), "x"},
		"one group": {group(0, 2), "xx"},
		"two groups, one after the other": {func(ctx workflow.Context) (string, error) {
			first, err := group(0, 1)(ctx)
			if err != nil {
				return "", err
			}
			second, err := group(1, 0)(ctx)
			return first + second, err
		}, "xxxx"},
		"two groups at once": {func(ctx workflow.Context) (string, error) {
			got, err := workflow.Parallel(ctx, group(0, 1), group(3, 4))
			return strings.Join(got, ""), err
		}, "xxxx"},
	}
	for name, shape := range shapes {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			queue := "staged-" + strings.ToLower(rand.Text())
			flow := dw.Workflow[input, string](queue)
			var registry worker.Registry
			if err := errors.Join(
				worker.RegisterWorkflow(&registry, flow, func(ctx workflow.Context, _ input) (string, error) {
					got, err := shape.run(ctx)
					if err != nil || !workflow.Patched(ctx, patch) {
						return "the old branch", err
					}
					rest, err := call(0)(ctx)
					return got + rest, err
				}),
				worker.RegisterActivity(&registry, work, func(ctx context.Context, in input) (string, error) {
					time.Sleep(time.Duration(in.Seconds) * time.Second)
					return "x", nil
				}),
			); err != nil {
				t.Fatal(err)
			}
			operate := func(path, body string) int {
				request, _ := http.NewRequestWithContext(ctx, http.MethodPost, endpoint+"/api/task-queues/"+queue+"/staged-workflow-patches"+path, bytes.NewReader([]byte(body)))
				for key, value := range map[string]string{"Authorization": "Bearer " + token, "X-Namespace": "default", "X-Durable-Workflow-Control-Plane-Version": "2", "Content-Type": "application/json"} {
					request.Header.Set(key, value)
				}
				answer, err := http.DefaultClient.Do(request)
				if err != nil {
					t.Fatal(err)
				}
				defer answer.Body.Close()
				return answer.StatusCode
			}
			if status := operate("", `{"change_id":"`+patch+`"}`); status == http.StatusConflict {
				t.Skip("the Server doesn't have DW_WORKFLOW_TURN_ENROLLMENT=true")
			} else if status >= 300 {
				t.Fatalf("staging the patch returned %d", status)
			}
			var logged lockedBuffer
			running := worker.New(&registry, worker.Config{Endpoint: endpoint, Token: token, TaskQueue: queue, WorkerID: queue, SupportedPatchIDs: []string{patch},
				Logger: slog.New(slog.NewTextHandler(&logged, nil))})
			workerCtx, stop := context.WithCancel(context.Background())
			stopped := make(chan struct{})
			go func() { defer close(stopped); _ = running.Run(workerCtx) }()
			defer func() { stop(); <-stopped }()
			for operate("/activate", `{"change_id":"`+patch+`"}`) >= 300 {
				if ctx.Err() != nil {
					t.Fatalf("the patch never became active\n%s", logged.String())
				}
				time.Sleep(200 * time.Millisecond)
			}
			sdk, err := client.New(client.Config{Endpoint: endpoint, Token: token})
			if err != nil {
				t.Fatal(err)
			}
			run, err := client.Start(ctx, sdk, flow, client.StartOptions{WorkflowID: queue, TaskQueue: queue}, input{})
			if err != nil {
				t.Fatal(err)
			}
			if result, err := run.Result(ctx); err != nil || result != shape.want+"x" {
				var kinds []string
				for event := range run.HistoryEvents(t.Context(), client.HistoryOptions{}) {
					kinds = append(kinds, event.EventType)
				}
				t.Fatalf("the run ended with %q, %v\n%v\n%s", result, err, kinds, logged.String())
			}
			history, err := run.ExportPortableHistory(ctx, client.PortableHistoryOptions{})
			if err != nil {
				t.Fatal(err)
			}
			if err := worker.ReplayExport(ctx, &registry, history); err != nil {
				t.Fatalf("the replay failed: %v", err)
			}
		})
	}
}
