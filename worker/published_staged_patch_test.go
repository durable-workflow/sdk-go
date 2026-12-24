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

// TestPublishedServerRunsStepsWithAStagedPatch runs steps in
// workflows of a worker that supports an active staged patch. After each kind of
// step, a new run has to take the new branch.
func TestPublishedServerRunsStepsWithAStagedPatch(t *testing.T) {
	endpoint, token := os.Getenv("DW_TEST_SERVER_URL"), os.Getenv("DW_TEST_SERVER_TOKEN")
	if endpoint == "" {
		t.Skip("set DW_TEST_SERVER_URL and DW_TEST_SERVER_TOKEN to run against a published Server image")
	}
	type input struct {
		Seconds int  `json:"seconds"`
		Child   bool `json:"child"`
	}
	const patch = "orders.fraud-check"
	work, refuse := dw.Activity[input, string]("work"), dw.Activity[input, string]("refuse")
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
	self := dw.Workflow[input, string]("staged-steps")
	child := func(ctx workflow.Context) (string, error) {
		return workflow.CallChildWorkflow(ctx, self, input{Child: true})
	}
	brief := func(ctx workflow.Context) (string, error) { return "t", workflow.Sleep(ctx, time.Second) }
	together := func(calls ...func(workflow.Context) (string, error)) func(workflow.Context) (string, error) {
		return func(ctx workflow.Context) (string, error) {
			got, err := workflow.Parallel(ctx, calls...)
			return strings.Join(got, ""), err
		}
	}
	shapes := map[string]struct {
		run  func(workflow.Context) (string, error)
		want string
	}{
		"timer": {brief, "t"},
		"condition with a limit": {func(ctx workflow.Context) (string, error) {
			_, err := workflow.AwaitCondition(ctx, workflow.ConditionOptions{Key: "never", Revision: "v1", Timeout: time.Second}, func() bool { return false })
			return "", err
		}, ""},
		"side effect": {func(ctx workflow.Context) (string, error) {
			return workflow.SideEffect(ctx, func() (string, error) { return "s", nil })
		}, "s"},
		"child":              {child, "c"},
		"children":           {together(child, child), "cc"},
		"activity and timer": {together(call(0), brief), "xt"},
		"activity and child": {together(call(0), child), "xc"},
		"settled group": {func(ctx workflow.Context) (string, error) {
			got, err := workflow.ParallelSettled(ctx, call(0), child)
			return got[0].Value + got[1].Value, err
		}, "xc"},
		"signal to another workflow": {func(ctx workflow.Context) (string, error) {
			if err := workflow.SignalExternalWorkflow(ctx, "nobody", "", dw.Signal[input]("release"), input{}); err == nil {
				return "", errors.New("the signal reached nobody")
			}
			return "", nil
		}, ""},
		"Nexus operation": {func(ctx workflow.Context) (string, error) {
			if _, err := workflow.CallServiceOperation(ctx, dw.ServiceOperation[input, string]("missing", "invoices", "create"), input{}, workflow.ServiceOperationOptions{}); err == nil {
				return "", errors.New("the operation exists")
			}
			return "", nil
		}, ""},
		"race that an activity wins": {func(ctx workflow.Context) (string, error) {
			first, err := workflow.PrepareActivity(work, input{})
			if err == nil {
				_, err = workflow.Select(ctx, first, workflow.PrepareTimer(time.Minute))
			}
			return "", err
		}, ""},
		"race that a child wins": {func(ctx workflow.Context) (string, error) {
			first, err := workflow.PrepareChildWorkflow(self, input{Child: true})
			if err == nil {
				_, err = workflow.Select(ctx, first, workflow.PrepareTimer(time.Minute))
			}
			return "", err
		}, ""},
		"race whose loser is cancelled": {func(ctx workflow.Context) (string, error) {
			first, err := workflow.PrepareActivity(work, input{})
			if err != nil {
				return "", err
			}
			race, err := workflow.Select(ctx, first, workflow.PrepareTimer(time.Minute))
			if err == nil {
				err = race.CancelLosers()
			}
			return "", err
		}, ""},
		"activity that fails": {func(ctx workflow.Context) (string, error) {
			if _, err := workflow.CallActivity(ctx, refuse, input{}); err == nil {
				return "", errors.New("the activity succeeded")
			}
			return "", nil
		}, ""},
		"group in which an activity fails": {func(ctx workflow.Context) (string, error) {
			_, err := workflow.Parallel(ctx, call(1), func(ctx workflow.Context) (string, error) { return workflow.CallActivity(ctx, refuse, input{}) })
			if err == nil {
				return "", errors.New("the group succeeded")
			}
			return "", nil
		}, ""},
		"local activity": {func(ctx workflow.Context) (string, error) { return workflow.CallLocalActivity(ctx, work, input{}) }, "x"},
		"scope": {func(ctx workflow.Context) (string, error) {
			return "", workflow.WithCancellationScope(ctx, workflow.CancellationScopeOptions{}, func(ctx workflow.Context, _ *workflow.CancellationScope) error {
				_, err := call(0)(ctx)
				return err
			})
		}, ""},
		"group of conditions": {func(ctx workflow.Context) (string, error) {
			never := func(key string) func(workflow.Context) (bool, error) {
				return func(ctx workflow.Context) (bool, error) {
					return workflow.AwaitCondition(ctx, workflow.ConditionOptions{Key: key, Revision: "v1", Timeout: time.Second}, func() bool { return false })
				}
			}
			_, err := workflow.Parallel(ctx, never("left"), never("right"))
			return "", err
		}, ""},
		"race that a timer wins": {func(ctx workflow.Context) (string, error) {
			slow, err := workflow.PrepareActivity(work, input{Seconds: 3})
			if err == nil {
				_, err = workflow.Select(ctx, slow, workflow.PrepareTimer(time.Second))
			}
			return "", err
		}, ""},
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
			var registry worker.Registry
			if err := errors.Join(
				worker.RegisterWorkflow(&registry, self, func(ctx workflow.Context, in input) (string, error) {
					if in.Child {
						return "c", nil
					}
					got, err := shape.run(ctx)
					if err != nil || !workflow.Patched(ctx, patch) {
						return "the old branch", err
					}
					rest, err := call(0)(ctx)
					return got + rest, err
				}),
				worker.RegisterActivity(&registry, refuse, func(context.Context, input) (string, error) {
					return "", &dw.ApplicationError{Message: "refused", NonRetryable: true}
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
			running := worker.New(&registry, worker.Config{Endpoint: endpoint, Token: token, TaskQueue: queue, WorkerID: queue, SupportedPatchIDs: []string{patch}, LocalActivities: name == "local activity",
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
			run, err := client.Start(ctx, sdk, self, client.StartOptions{WorkflowID: queue, TaskQueue: queue}, input{})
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
