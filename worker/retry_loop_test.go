package worker_test

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/client"
	"go.durable-workflow.com/sdk/worker"
	"go.durable-workflow.com/sdk/workflow"
)

type retryInput struct{ Form, Run string }

// retryForms are workflows with a loop that goes on until a step succeeds or
// has what it waits for. Every one of them returns "done".
type retryForms struct {
	flow, part     dw.WorkflowRef[retryInput, string]
	charge, refund dw.ActivityRef[retryInput, string]
	arrives        dw.SignalRef[retryInput]
	mu             sync.Mutex
	ran            map[string]int
}

func newRetryForms(name string) *retryForms {
	return &retryForms{
		flow: dw.Workflow[retryInput, string](name), part: dw.Workflow[retryInput, string](name + ".part"),
		charge: dw.Activity[retryInput, string](name + ".charge"), refund: dw.Activity[retryInput, string](name + ".refund"),
		arrives: dw.Signal[retryInput]("arrives"), ran: map[string]int{},
	}
}

func (forms *retryForms) count(what, run string) int {
	forms.mu.Lock()
	defer forms.mu.Unlock()
	return forms.ran[what+" "+run]
}

// work fails twice for each run and then succeeds.
func (forms *retryForms) work(what string, in retryInput) (string, error) {
	forms.mu.Lock()
	defer forms.mu.Unlock()
	forms.ran[what+" "+in.Run]++
	if forms.ran[what+" "+in.Run] < 3 && what != "refund" {
		return "", &dw.ApplicationError{Type: "Declined", Message: "not yet", NonRetryable: true}
	}
	return "done", nil
}

func (forms *retryForms) registry() (*worker.Registry, error) {
	type arrivedKey struct{}
	var registry worker.Registry
	return &registry, errors.Join(
		worker.RegisterActivity(&registry, forms.charge, func(_ context.Context, in retryInput) (string, error) { return forms.work("charge", in) }),
		worker.RegisterActivity(&registry, forms.refund, func(_ context.Context, in retryInput) (string, error) { return forms.work("refund", in) }),
		worker.RegisterWorkflow(&registry, forms.part, func(ctx workflow.Context, in retryInput) (string, error) {
			return workflow.CallActivityWithOptions(ctx, forms.charge, in, workflow.ActivityOptions{})
		}),
		worker.RegisterWorkflow(&registry, forms.flow, func(ctx workflow.Context, in retryInput) (out string, err error) {
			arrived := new(bool)
			ctx = workflow.WithValue(ctx, arrivedKey{}, arrived)
			// The function also runs at every wait, where err can still be that of an earlier step. A step in it does nothing then.
			defer func() {
				if err != nil {
					_, _ = workflow.CallActivity(ctx, forms.refund, in)
				}
			}()
			for {
				switch in.Form {
				case "activity":
					out, err = workflow.CallActivity(ctx, forms.charge, in)
				case "local activity":
					out, err = workflow.CallLocalActivity(ctx, forms.charge, in)
				case "child":
					out, err = workflow.CallChildWorkflow(ctx, forms.part, in)
				case "group":
					var both []string
					branch := func(ctx workflow.Context) (string, error) { return workflow.CallActivity(ctx, forms.charge, in) }
					nap := func(ctx workflow.Context) (string, error) { return "", workflow.Sleep(ctx, time.Second) }
					if both, err = workflow.Parallel(ctx, branch, nap); err == nil {
						out = both[0]
					}
				case "scope":
					err = workflow.WithCancellationScope(ctx, workflow.CancellationScopeOptions{}, func(ctx workflow.Context, _ *workflow.CancellationScope) error {
						out, err = workflow.CallActivity(ctx, forms.charge, in)
						return err
					})
				case "signal":
					var met bool
					met, err = workflow.AwaitCondition(ctx, workflow.ConditionOptions{Key: "arrived", Revision: "v1", Timeout: time.Second}, func() bool { return *arrived })
					if out = "done"; err == nil && !met {
						err = errors.New("not yet")
					}
				case "condition":
					_, err = workflow.AwaitCondition(ctx, workflow.ConditionOptions{Key: "arrived", Revision: "v1"}, func() bool { return *arrived })
					out = "done"
				}
				if err == nil {
					return out, nil
				}
				_ = workflow.Sleep(ctx, time.Second)
			}
		}),
		worker.RegisterSignal(&registry, forms.flow, forms.arrives, func(ctx workflow.Context, _ retryInput) error {
			*ctx.Value(arrivedKey{}).(*bool) = true
			return nil
		}),
	)
}

// check says what is wrong with a finished run.
func (forms *retryForms) check(in retryInput, result string, err error) error {
	charges := 3
	if in.Form == "signal" || in.Form == "condition" {
		charges = 0
	}
	if err != nil || result != "done" || forms.count("charge", in.Run) != charges || forms.count("refund", in.Run) != 0 {
		return fmt.Errorf("the run returned %q and %v after %d charges and %d refunds, want %d and 0",
			result, err, forms.count("charge", in.Run), forms.count("refund", in.Run), charges)
	}
	return nil
}

func TestInProcessRunTriesAFailedStepAgain(t *testing.T) {
	for _, form := range []string{"activity", "local activity", "child", "group", "signal", "condition"} {
		t.Run(form, func(t *testing.T) {
			forms := newRetryForms("retry")
			registry, err := forms.registry()
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			in := retryInput{form, form}
			run, err := worker.RunWorkflowInProcess(ctx, registry, forms.flow, in, time.Unix(0, 0),
				worker.InProcessSignal(forms.arrives, in, 5*time.Second),
				worker.InProcessChild(forms.part, func(_ context.Context, in retryInput) (string, error) { return forms.work("charge", in) }))
			if err := forms.check(in, run.Result, err); err != nil {
				t.Fatal(err)
			}
			if err := worker.ReplayExport(ctx, registry, run.History); err != nil {
				t.Fatalf("the replay failed: %v", err)
			}
		})
	}
}

// The runs share one worker, which has fewer slots than there are runs.
func TestPublishedServerRunsALoopThatTriesAgain(t *testing.T) {
	endpoint, token := os.Getenv("DW_TEST_SERVER_URL"), os.Getenv("DW_TEST_SERVER_TOKEN")
	if endpoint == "" {
		t.Skip("set DW_TEST_SERVER_URL and DW_TEST_SERVER_TOKEN to run against a published Server image")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	queue := "again-" + strings.ToLower(rand.Text())
	forms := newRetryForms(queue)
	registry, err := forms.registry()
	if err != nil {
		t.Fatal(err)
	}
	sdk, err := client.New(client.Config{Endpoint: endpoint, Token: token, Namespace: "default"})
	if err != nil {
		t.Fatal(err)
	}
	var logged lockedBuffer
	running := worker.New(registry, worker.Config{Endpoint: endpoint, Token: token, Namespace: "default", TaskQueue: queue, WorkerID: queue,
		MaxConcurrentWorkflowTasks: 4, Logger: slog.New(slog.NewTextHandler(&logged, nil))})
	workerCtx, stop := context.WithCancel(context.Background())
	stopped := make(chan struct{})
	go func() { defer close(stopped); _ = running.Run(workerCtx) }()
	defer func() { stop(); <-stopped }()
	type started struct {
		in  retryInput
		run *client.Handle[string]
	}
	var runs []started
	for number := range 3 {
		for _, form := range []string{"activity", "local activity", "child", "group", "scope", "signal", "condition"} {
			in := retryInput{form, fmt.Sprintf("%s-%s-%d", queue, strings.ReplaceAll(form, " ", "-"), number)}
			run, err := client.Start(ctx, sdk, forms.flow, client.StartOptions{WorkflowID: in.Run, TaskQueue: queue}, in)
			if err != nil {
				t.Fatal(err)
			}
			runs = append(runs, started{in, run})
		}
	}
	time.Sleep(3 * time.Second)
	for _, one := range runs {
		if slices.Contains([]string{"signal", "condition"}, one.in.Form) {
			if err := client.Signal(ctx, one.run, forms.arrives, one.in); err != nil {
				t.Error(err)
			}
		}
	}
	for _, one := range runs {
		result, err := one.run.Result(ctx)
		if err := forms.check(one.in, result, err); err != nil {
			t.Errorf("%s: %v", one.in.Form, err)
			continue
		}
		if exported, err := one.run.ExportPortableHistory(ctx, client.PortableHistoryOptions{}); err != nil {
			t.Error(err)
		} else if err := worker.ReplayExport(ctx, registry, exported); err != nil {
			t.Errorf("%s: the replay failed: %v", one.in.Form, err)
		}
	}
	if text := logged.String(); t.Failed() || strings.Contains(text, "level=ERROR") || strings.Contains(text, "has not yielded") {
		t.Errorf("the worker logged %s", text)
	}
}
