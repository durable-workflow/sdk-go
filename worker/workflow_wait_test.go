package worker

import (
	"context"
	"errors"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	durableworkflow "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/workflow"
)

type waitInput struct{ Name string }

var waitStep = durableworkflow.Activity[waitInput, string]("step")

func runNewWorkflow(t *testing.T, body func(workflow.Context) (string, error)) (replayResult, bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	input, err := avro.Marshal(durableworkflow.Unit{})
	if err != nil {
		t.Fatal(err)
	}
	history := []historyEvent{{Sequence: 1, Kind: "StartAccepted"}, {Sequence: 2, Kind: "WorkflowStarted"}}
	handler := bindHandler(RegistrationSite{}, func(ctx workflow.Context, _ durableworkflow.Unit) (string, error) { return body(ctx) })
	declared := map[string]registeredHandler[workflow.Context]{"go": {}}
	return runWorkflowReplay(ctx, history, time.Now(), input, handler, replayOptions{signalHandlers: declared})
}

// again repeats a step until it succeeds.
func again(step func() error) {
	for err := step(); err != nil; {
		err = step()
	}
}

// A wait ends the code: an error would make a loop that tries again spin.
func TestCodeEndsWhereTheWorkflowWaits(t *testing.T) {
	type branch = func(workflow.Context) (string, error)
	act := func(ctx workflow.Context) (string, error) {
		return workflow.CallActivity(ctx, waitStep, waitInput{"a"})
	}
	nap := func(ctx workflow.Context) (string, error) { return "", workflow.Sleep(ctx, time.Second) }
	signal := durableworkflow.Signal[waitInput]("go")
	never := workflow.ConditionOptions{Key: "never", Revision: "v1"}
	soon := workflow.ConditionOptions{Key: "never", Revision: "v1", Timeout: time.Second}
	child := durableworkflow.Workflow[waitInput, string]("child")
	no := func() bool { return false }
	prepared := func() *workflow.Future[string] {
		future, err := workflow.PrepareActivity(waitStep, waitInput{})
		if err != nil {
			panic(err)
		}
		return future
	}
	for name, step := range map[string]func(workflow.Context) error{
		"activity": func(ctx workflow.Context) error { _, err := act(ctx); return err },
		"child": func(ctx workflow.Context) error {
			_, err := workflow.CallChildWorkflow(ctx, child, waitInput{})
			return err
		},
		"timer":     func(ctx workflow.Context) error { return workflow.Sleep(ctx, time.Second) },
		"signal":    func(ctx workflow.Context) error { _, err := workflow.AwaitSignal(ctx, signal); return err },
		"condition": func(ctx workflow.Context) error { _, err := workflow.AwaitCondition(ctx, never, no); return err },
		"condition with a timeout": func(ctx workflow.Context) error {
			_, err := workflow.AwaitCondition(ctx, soon, no)
			return err
		},
		"race": func(ctx workflow.Context) error {
			_, err := workflow.Select(ctx, prepared(), workflow.PrepareTimer(time.Second))
			return err
		},
		"group": func(ctx workflow.Context) error { _, err := workflow.Parallel(ctx, act, nap); return err },
		"group that settles": func(ctx workflow.Context) error {
			_, err := workflow.ParallelSettled(ctx, act, act)
			return err
		},
		"group in a group": func(ctx workflow.Context) error {
			_, err := workflow.Parallel(ctx, act, func(ctx workflow.Context) (string, error) {
				_, err := workflow.Parallel(ctx, act, nap)
				return "", err
			})
			return err
		},
		"group of conditions": func(ctx workflow.Context) error {
			wait := branch(func(ctx workflow.Context) (string, error) {
				_, err := workflow.AwaitCondition(ctx, never, no)
				return "", err
			})
			_, err := workflow.Parallel(ctx, wait, wait)
			return err
		},
		"futures": func(ctx workflow.Context) error {
			_, err := workflow.All(ctx, prepared(), prepared())
			return err
		},
		"future": func(ctx workflow.Context) error {
			_, err := prepared().Get(ctx)
			return err
		},
		"scope": func(ctx workflow.Context) error {
			return workflow.WithCancellationScope(ctx, workflow.CancellationScopeOptions{}, func(ctx workflow.Context, _ *workflow.CancellationScope) error {
				return workflow.Sleep(ctx, time.Second)
			})
		},
		"shield": func(ctx workflow.Context) error {
			return workflow.WithCancellationScope(ctx, workflow.CancellationScopeOptions{Shielded: true}, func(ctx workflow.Context, _ *workflow.CancellationScope) error {
				return workflow.Sleep(ctx, time.Second)
			})
		},
		"signal to another run": func(ctx workflow.Context) error {
			return workflow.SignalExternalWorkflow(ctx, "other", "", signal, waitInput{})
		},
		"service": func(ctx workflow.Context) error {
			_, err := workflow.CallServiceOperation(ctx, durableworkflow.ServiceOperation[waitInput, string]("a", "b", "c"), waitInput{}, workflow.ServiceOperationOptions{})
			return err
		},
		"messages": func(ctx workflow.Context) error {
			_, err := workflow.ReceiveMessage(ctx, durableworkflow.MessageStream[waitInput]("inbox"))
			return err
		},
		"continue as new": func(ctx workflow.Context) error { return workflow.ContinueAsNew(ctx, waitInput{}) },
		"in a branch": func(ctx workflow.Context) error {
			_, err := workflow.Parallel(ctx, act, func(ctx workflow.Context) (string, error) {
				again(func() error { _, err := act(ctx); return err })
				return "", nil
			})
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			before := runtime.NumGoroutine()
			went, deferred := false, error(nil)
			cleanups := 0
			result, abandoned := runNewWorkflow(t, func(ctx workflow.Context) (out string, err error) {
				defer func() { deferred = err; cleanups++ }()
				again(func() error { err := step(ctx); return err })
				went = true
				return "", nil
			})
			if abandoned || result.err != nil || result.command == nil && len(result.prefix) == 0 && result.scopeIntent == nil {
				t.Fatalf("got the command %+v, %d before it and the error %v, abandoned=%t", result.command, len(result.prefix), result.err, abandoned)
			}
			if result.command != nil && result.command.Type == "complete_workflow" || went || deferred != nil || cleanups != 1 {
				t.Fatalf("the code went on: %t, its deferred function ran %d times and saw %v", went, cleanups, deferred)
			}
			for range 50 {
				if runtime.NumGoroutine() <= before {
					return
				}
				time.Sleep(10 * time.Millisecond)
			}
			t.Fatalf("%d goroutines, %d before", runtime.NumGoroutine(), before)
		})
	}
}

// The task fails already, so nothing that the code does can help.
func TestCodeEndsWhereItsTaskFails(t *testing.T) {
	unencodable := durableworkflow.Activity[struct{ F any }, string]("step")
	for name, form := range map[string]struct {
		says string
		step func(workflow.Context) error
	}{
		"duration": {"whole seconds", func(ctx workflow.Context) error { return workflow.Sleep(ctx, -time.Second) }},
		"input": {"encode the input of activity", func(ctx workflow.Context) error {
			_, err := workflow.CallActivity(ctx, unencodable, struct{ F any }{func() {}})
			return err
		}},
		"patch": {"nonempty change ID", func(ctx workflow.Context) error { workflow.Patched(ctx, " "); return errors.New("again") }},
		"branch's duration": {"whole seconds", func(ctx workflow.Context) error {
			_, err := workflow.Parallel(ctx, func(ctx workflow.Context) (string, error) {
				again(func() error { return workflow.Sleep(ctx, -time.Second) })
				return "", nil
			})
			return err
		}},
	} {
		t.Run(name, func(t *testing.T) {
			result, abandoned := runNewWorkflow(t, func(ctx workflow.Context) (string, error) {
				again(func() error { return form.step(ctx) })
				return "", nil
			})
			if abandoned || result.command != nil || result.err == nil || !strings.Contains(result.err.Error(), form.says) {
				t.Fatalf("got %+v, abandoned=%t", result, abandoned)
			}
		})
	}
}

// Deferred functions run at each wait. What they do there changes nothing.
func TestDeferredFunctionsAtAWait(t *testing.T) {
	var nothing *waitInput
	var ran []string
	compensate := func(ctx workflow.Context) error {
		ran = append(ran, "compensated")
		_, err := workflow.CallActivity(ctx, waitStep, waitInput{"undo"})
		return err
	}
	for name, form := range map[string]struct {
		act  func(ctx workflow.Context, err *error)
		want []string
	}{
		"takes a step":       {func(ctx workflow.Context, _ *error) { _ = compensate(ctx); ran = append(ran, "went on") }, []string{"compensated", "last"}},
		"repeats a step":     {func(ctx workflow.Context, _ *error) { again(func() error { return compensate(ctx) }) }, []string{"compensated", "last"}},
		"panics":             {func(workflow.Context, *error) { nothing.Name = "x" }, []string{"last"}},
		"recovers":           {func(_ workflow.Context, err *error) { _ = recover(); *err = nil }, []string{"last"}},
		"refuses":            {func(ctx workflow.Context, _ *error) { _ = workflow.Sleep(ctx, -1) }, []string{"last"}},
		"ends the goroutine": {func(workflow.Context, *error) { runtime.Goexit() }, []string{"last"}},
		"compensates after an error": {func(ctx workflow.Context, err *error) {
			if *err != nil {
				_ = compensate(ctx)
			}
		}, []string{"last"}},
		"compensates always": {func(ctx workflow.Context, err *error) {
			saga := workflow.NewSaga(workflow.SagaOptions{})
			saga.AddCompensation("undo", compensate)
			*err = saga.Compensate(ctx, *err)
		}, []string{"last"}},
	} {
		for _, where := range []string{"workflow", "branch"} {
			t.Run(name+" in the "+where, func(t *testing.T) {
				ran = nil
				body := func(ctx workflow.Context) (out string, err error) {
					defer func() { ran = append(ran, "last") }()
					defer form.act(ctx, &err)
					err = workflow.Sleep(ctx, time.Second)
					return "done", err
				}
				if where == "branch" {
					branch := body
					body = func(ctx workflow.Context) (string, error) {
						_, err := workflow.Parallel(ctx, branch)
						return "", err
					}
				}
				result, abandoned := runNewWorkflow(t, body)
				command := result.command
				if where == "branch" && len(result.prefix) == 1 {
					command = &result.prefix[0]
				}
				if abandoned || result.err != nil || command == nil || command.Type != "start_timer" || !slices.Equal(ran, form.want) {
					t.Fatalf("got %+v and the error %v after %v, want the timer after %v", command, result.err, ran, form.want)
				}
			})
		}
	}
}

// A compensation waits, and a deferred Compensate runs then. It isn't called from a compensation.
func TestDeferredCompensateWhileACompensationWaits(t *testing.T) {
	var found any
	result, abandoned := runNewWorkflow(t, func(ctx workflow.Context) (string, error) {
		saga := workflow.NewSaga(workflow.SagaOptions{})
		saga.AddCompensation("undo", func(ctx workflow.Context) error {
			_, err := workflow.CallActivity(ctx, waitStep, waitInput{"undo"})
			return err
		})
		defer func() { found = recover() }()
		defer func() { _ = saga.Compensate(ctx, nil) }()
		return "", saga.Compensate(ctx, errors.New("declined"))
	})
	if abandoned || result.err != nil || result.command == nil || result.command.Type != "schedule_activity" || found != nil {
		t.Fatalf("got %+v and the panic %v, abandoned=%t", result, found, abandoned)
	}
}

// Only the SDK can say that a workflow waits. A test's FailNow ends the goroutine too.
func TestCodeThatEndsItsGoroutineFailsTheTask(t *testing.T) {
	for name, body := range map[string]func(workflow.Context) (string, error){
		"workflow": func(workflow.Context) (string, error) { runtime.Goexit(); return "", nil },
		"branch": func(ctx workflow.Context) (string, error) {
			_, err := workflow.Parallel(ctx, func(workflow.Context) (string, error) { runtime.Goexit(); return "", nil })
			return "", err
		},
		"side effect": func(ctx workflow.Context) (string, error) {
			_, err := workflow.SideEffect(ctx, func() (string, error) { runtime.Goexit(); return "", nil })
			return "", err
		},
		"predicate": func(ctx workflow.Context) (string, error) {
			_, err := workflow.AwaitCondition(ctx, workflow.ConditionOptions{Key: "a", Revision: "v1"}, func() bool { runtime.Goexit(); return true })
			return "", err
		},
	} {
		t.Run(name, func(t *testing.T) {
			result, abandoned := runNewWorkflow(t, body)
			if abandoned || result.command != nil || !errors.Is(result.err, errWorkflowExited) || result.workflowReturnedError {
				t.Fatalf("got %+v, abandoned=%t", result, abandoned)
			}
		})
	}
}
