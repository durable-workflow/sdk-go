package worker

import (
	"context"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/workflow"
)

// The workflow that recorded the Native 3.63.0 scoped wait exports in
// testdata (#393), and the Native 3.63.2 kept signal exports (#402). See
// testdata/README.md.
type scopeWaitInput struct {
	Case  string
	Value string
}

type scopeWaitState struct {
	ready bool
	outer *workflow.CancellationScope
}

type scopeWaitStateKey struct{}

var (
	scopeWaitWorkflow = durableworkflow.Workflow[scopeWaitInput, string]("scope393.waits")
	scopeWaitEcho     = durableworkflow.Activity[scopeWaitInput, string]("scope393.echo")
	scopeWaitApprove  = durableworkflow.Signal[scopeWaitInput]("approve")
	scopeWaitReady    = durableworkflow.Signal[scopeWaitInput]("ready")
	scopeWaitGo       = durableworkflow.Signal[scopeWaitInput]("go")
	scopeWaitCancel   = durableworkflow.Update[scopeWaitInput, string]("cancel-scope")
	scopeWaitOptions  = workflow.ConditionOptions{Key: "ready", Revision: "v1", Timeout: time.Hour}
)

// scopeWaitScoped runs one case of the scoped wait exports.
func scopeWaitScoped(ctx workflow.Context, in scopeWaitInput) (string, error) {
	state := &scopeWaitState{}
	ctx = workflow.WithValue(ctx, scopeWaitStateKey{}, state)
	scoped := func(body func(workflow.Context, *workflow.CancellationScope) error) error {
		return workflow.WithCancellationScope(ctx, workflow.CancellationScopeOptions{}, body)
	}
	switch in.Case {
	case "signal":
		// The cancel-scope update cancels the scope while its signal wait
		// is open. The workflow continues after the scope.
		err := scoped(func(ctx workflow.Context, _ *workflow.CancellationScope) error {
			_, err := workflow.AwaitSignal(ctx, scopeWaitApprove)
			return err
		})
		return scopeWaitAfter(ctx, "signal", err)
	case "condition":
		// The same with a condition wait that has a one-hour timeout.
		err := scoped(func(ctx workflow.Context, _ *workflow.CancellationScope) error {
			_, err := workflow.AwaitCondition(ctx, scopeWaitOptions, func() bool { return state.ready })
			return err
		})
		return scopeWaitAfter(ctx, "condition", err)
	case "future":
		// A prepared condition future, awaited with Get in the scope.
		err := scoped(func(ctx workflow.Context, _ *workflow.CancellationScope) error {
			future, err := workflow.PrepareCondition(workflow.ConditionOptions{Key: "ready", Revision: "v1"}, func() bool { return state.ready })
			if err != nil {
				return err
			}
			_, err = future.Get(ctx)
			return err
		})
		return scopeWaitAfter(ctx, "future", err)
	case "resolved":
		// The signal resolves the wait. The body then cancels its scope,
		// and the cancellation reaches the timer that follows.
		var got string
		err := scoped(func(ctx workflow.Context, scope *workflow.CancellationScope) error {
			signal, err := workflow.AwaitSignal(ctx, scopeWaitApprove)
			if err != nil {
				return err
			}
			got = signal.Value
			if err := scope.Cancel(ctx, workflow.ScopeCancelOptions{Reason: "resolved"}); err != nil {
				return err
			}
			return workflow.Sleep(ctx, time.Minute)
		})
		return scopeWaitAfter(ctx, "resolved got="+got, err)
	case "late":
		// The scope's signal wait is cancelled. A signal sent during the
		// sleep that follows stays buffered for the next wait of its name.
		err := scoped(func(ctx workflow.Context, _ *workflow.CancellationScope) error {
			_, err := workflow.AwaitSignal(ctx, scopeWaitApprove)
			return err
		})
		var cancelled *workflow.CancellationError
		if !errors.As(err, &cancelled) || cancelled.ScopeID == "" {
			return "", fmt.Errorf("late: scope returned %v", err)
		}
		if err := workflow.Sleep(ctx, 5*time.Second); err != nil {
			return "", err
		}
		signal, err := workflow.AwaitSignal(ctx, scopeWaitApprove)
		if err != nil {
			return "", err
		}
		return "late got=" + signal.Value, nil
	case "kept", "kept-next":
		// A go signal is received for the scope's wait just before the
		// update cancels the scope (#402). The wait returns the
		// cancellation and keeps the signal, so the next wait of its name
		// takes the next signal. kept-next waits once more.
		err := scoped(func(ctx workflow.Context, _ *workflow.CancellationScope) error {
			_, err := workflow.AwaitSignal(ctx, scopeWaitGo)
			return err
		})
		var cancelled *workflow.CancellationError
		if !errors.As(err, &cancelled) || cancelled.ScopeID == "" {
			return "", fmt.Errorf("kept: scope returned %v", err)
		}
		signal, err := workflow.AwaitSignal(ctx, scopeWaitGo)
		if err != nil {
			return "", err
		}
		if in.Case == "kept" {
			return "kept reason=" + cancelled.Reason + " got=" + signal.Value, nil
		}
		next, err := workflow.AwaitSignal(ctx, scopeWaitGo)
		if err != nil {
			return "", err
		}
		return "kept-next reason=" + cancelled.Reason + " got=" + signal.Value + " next=" + next.Value, nil
	case "self":
		// The body cancels its own scope before its signal wait opens.
		err := scoped(func(ctx workflow.Context, scope *workflow.CancellationScope) error {
			if err := scope.Cancel(ctx, workflow.ScopeCancelOptions{Reason: "self"}); err != nil {
				return err
			}
			_, err := workflow.AwaitSignal(ctx, scopeWaitApprove)
			return err
		})
		return scopeWaitAfter(ctx, "self", err)
	case "nested":
		// The update cancels the outer scope while the inner scope's
		// condition waits.
		err := scoped(func(ctx workflow.Context, outer *workflow.CancellationScope) error {
			state.outer = outer
			return workflow.WithCancellationScope(ctx, workflow.CancellationScopeOptions{}, func(ctx workflow.Context, _ *workflow.CancellationScope) error {
				_, err := workflow.AwaitCondition(ctx, scopeWaitOptions, func() bool { return state.ready })
				return err
			})
		})
		return scopeWaitAfter(ctx, "nested", err)
	case "timed-out":
		// The condition's timeout fires first and the wait keeps it. The
		// body then cancels its scope at the timer that follows.
		err := scoped(func(ctx workflow.Context, scope *workflow.CancellationScope) error {
			ready, err := workflow.AwaitCondition(ctx, workflow.ConditionOptions{Key: "ready", Revision: "v1", Timeout: time.Second},
				func() bool { return state.ready })
			if err != nil || ready {
				return fmt.Errorf("timed-out: condition returned %t, %v", ready, err)
			}
			if err := scope.Cancel(ctx, workflow.ScopeCancelOptions{Reason: "timed out"}); err != nil {
				return err
			}
			return workflow.Sleep(ctx, time.Minute)
		})
		return scopeWaitAfter(ctx, "timed-out", err)
	case "run":
		// Run cancellation reaches the scope's condition wait. The run's
		// own cancellation then reaches the activity outside the scope.
		err := scoped(func(ctx workflow.Context, _ *workflow.CancellationScope) error {
			_, err := workflow.AwaitCondition(ctx, scopeWaitOptions, func() bool { return state.ready })
			return err
		})
		var scopedCancel *workflow.CancellationError
		if !errors.As(err, &scopedCancel) || scopedCancel.ScopeID == "" {
			return "", fmt.Errorf("run: scope returned %v", err)
		}
		_, err = workflow.CallActivity(ctx, scopeWaitEcho, scopeWaitInput{Case: "root"})
		return "", err
	}
	return "", fmt.Errorf("unknown case %q", in.Case)
}

// scopeWaitAfter reports the scope's outcome after one more activity.
func scopeWaitAfter(ctx workflow.Context, tag string, err error) (string, error) {
	var cancelled *workflow.CancellationError
	if !errors.As(err, &cancelled) {
		return "", fmt.Errorf("%s: scope returned %v", tag, err)
	}
	after, err := workflow.CallActivity(ctx, scopeWaitEcho, scopeWaitInput{Case: "after"})
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%s cancelled scoped=%t reason=%s %s", tag, cancelled.ScopeID != "", cancelled.Reason, after), nil
}

func scopeWaitRegistry(t *testing.T, scoped func(workflow.Context, scopeWaitInput) (string, error)) *Registry {
	t.Helper()
	var registry Registry
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	must(RegisterWorkflow(&registry, scopeWaitWorkflow, scoped))
	must(RegisterSignal(&registry, scopeWaitWorkflow, scopeWaitApprove, func(workflow.Context, scopeWaitInput) error { return nil }))
	must(RegisterSignal(&registry, scopeWaitWorkflow, scopeWaitReady, func(ctx workflow.Context, _ scopeWaitInput) error {
		ctx.Value(scopeWaitStateKey{}).(*scopeWaitState).ready = true
		return nil
	}))
	must(RegisterSignal(&registry, scopeWaitWorkflow, scopeWaitGo, func(workflow.Context, scopeWaitInput) error { return nil }))
	must(RegisterUpdate(&registry, scopeWaitWorkflow, scopeWaitCancel, func(ctx workflow.Context, in scopeWaitInput) (string, error) {
		scope := workflow.CurrentCancellationScope(ctx)
		if state, _ := ctx.Value(scopeWaitStateKey{}).(*scopeWaitState); state != nil && state.outer != nil {
			scope = state.outer
		}
		if scope == nil {
			return "", errors.New("no scope is waiting")
		}
		return "requested", scope.Cancel(ctx, workflow.ScopeCancelOptions{Reason: in.Value})
	}))
	must(RegisterActivity(&registry, scopeWaitEcho, func(_ context.Context, in scopeWaitInput) (string, error) { return "echo:" + in.Case, nil }))
	return &registry
}

func scopeWaitExport(t *testing.T, name string) []byte {
	t.Helper()
	return scopeWaitExportAt(t, "3.63.0", name)
}

// scopeWaitExportAt reads the scoped wait export of a Native release.
func scopeWaitExportAt(t *testing.T, release, name string) []byte {
	t.Helper()
	export, err := os.ReadFile("testdata/native-" + release + "-scope-wait-" + name + "-export.json")
	if err != nil {
		t.Fatal(err)
	}
	return export
}
