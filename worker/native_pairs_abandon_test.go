package worker

import (
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/workflow"
)

// The workflows that recorded the Native 3.67.0 selection pair and scoped
// abandon exports in testdata (#424). See testdata/README.md.

type pairsInput struct {
	Case string
	Wait int
}

type pairsState struct {
	approved bool
}

type pairsStateKey struct{}

var (
	pairsWorkflow = dw.Workflow[pairsInput, string]("pairs424.select")
	pairsChild    = dw.Workflow[pairsInput, string]("pairs424.child")
	pairsApprove  = dw.Signal[pairsInput]("approve")
)

// pairsCases are the recorded runs of pairsSelect.
var pairsCases = []string{"child-beats-timer", "timer-beats-child", "group-beats-timer", "timer-beats-condition", "condition-beats-timer"}

// pairsSelect selects over one of the pairs Native 3.67.0 added. A timer
// that loses is cancelled with CancelLosers. A child, group or condition
// that loses is not, and CancelLosers returns an error. With swap set, the
// members are authored in the other order.
func pairsSelect(swap bool) func(workflow.Context, pairsInput) (string, error) {
	return func(ctx workflow.Context, in pairsInput) (string, error) {
		state := &pairsState{}
		ctx = workflow.WithValue(ctx, pairsStateKey{}, state)
		child := func(name string, wait int) *workflow.Future[string] {
			future, err := workflow.PrepareChildWorkflow(pairsChild, pairsInput{Case: name, Wait: wait})
			if err != nil {
				panic(err)
			}
			return future
		}
		approved := func() *workflow.Future[bool] {
			future, err := workflow.PrepareCondition(workflow.ConditionOptions{Key: "approved", Revision: "v1"},
				func() bool { return state.approved })
			if err != nil {
				panic(err)
			}
			return future
		}
		var futures []workflow.Awaitable
		var after time.Duration
		switch in.Case {
		case "child-beats-timer":
			futures = []workflow.Awaitable{child("fast", 0), workflow.PrepareTimer(time.Minute)}
		case "timer-beats-child":
			// The losing child keeps running and completes during the sleep.
			futures = []workflow.Awaitable{child("slow", 3), workflow.PrepareTimer(time.Second)}
			after = 6 * time.Second
		case "group-beats-timer":
			group, err := workflow.PrepareChildGroup(child("fast", 0), child("medium", 2))
			if err != nil {
				return "", err
			}
			futures = []workflow.Awaitable{group, workflow.PrepareTimer(time.Minute)}
		case "timer-beats-condition":
			futures = []workflow.Awaitable{workflow.PrepareTimer(time.Second), approved()}
		case "condition-beats-timer":
			futures = []workflow.Awaitable{workflow.PrepareTimer(time.Minute), approved()}
		default:
			return "", fmt.Errorf("unknown case %q", in.Case)
		}
		if swap {
			futures[0], futures[1] = futures[1], futures[0]
		}
		selection, err := workflow.Select(ctx, futures...)
		if err != nil {
			return "", err
		}
		winner, loser := futures[selection.Index()], futures[1-selection.Index()]
		_, timerLost := loser.(*workflow.Future[dw.Unit])
		if err := selection.CancelLosers(); (err == nil) != timerLost {
			return "", fmt.Errorf("CancelLosers with a %T loser returned %v", loser, err)
		}
		var won string
		switch future := winner.(type) {
		case *workflow.Future[string]:
			won, err = future.Get(ctx)
		case *workflow.Future[[]string]:
			var results []string
			results, err = future.Get(ctx)
			won = "group " + strings.Join(results, ",")
		case *workflow.Future[bool]:
			var satisfied bool
			satisfied, err = future.Get(ctx)
			won = fmt.Sprintf("condition %t", satisfied)
		case *workflow.Future[dw.Unit]:
			_, err = future.Get(ctx)
			won = "timer"
		}
		if err != nil {
			return "", err
		}
		if lost := pairsGet(ctx, loser); !errors.Is(lost, workflow.ErrSelectionLost) {
			return "", fmt.Errorf("loser returned %v", lost)
		}
		if after > 0 {
			if err := workflow.Sleep(ctx, after); err != nil {
				return "", err
			}
		}
		return fmt.Sprintf("%s %d:%s", in.Case, selection.Index(), won), nil
	}
}

func pairsGet(ctx workflow.Context, future workflow.Awaitable) error {
	var err error
	switch future := future.(type) {
	case *workflow.Future[string]:
		_, err = future.Get(ctx)
	case *workflow.Future[[]string]:
		_, err = future.Get(ctx)
	case *workflow.Future[bool]:
		_, err = future.Get(ctx)
	case *workflow.Future[dw.Unit]:
		_, err = future.Get(ctx)
	}
	return err
}

func pairsChildBody(ctx workflow.Context, in pairsInput) (string, error) {
	if in.Wait > 0 {
		if err := workflow.Sleep(ctx, time.Duration(in.Wait)*time.Second); err != nil {
			return "", err
		}
	}
	return "child " + in.Case, nil
}

func pairsRegistry(t *testing.T, swap bool) *Registry {
	t.Helper()
	var registry Registry
	if err := RegisterWorkflow(&registry, pairsWorkflow, pairsSelect(swap)); err != nil {
		t.Fatal(err)
	}
	if err := RegisterWorkflow(&registry, pairsChild, pairsChildBody); err != nil {
		t.Fatal(err)
	}
	if err := RegisterSignal(&registry, pairsWorkflow, pairsApprove, func(ctx workflow.Context, _ pairsInput) error {
		ctx.Value(pairsStateKey{}).(*pairsState).approved = true
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return &registry
}

type abandonInput struct {
	Case string
}

var (
	abandonWorkflow = dw.Workflow[abandonInput, string]("abandon424.scoped")
	abandonSlow     = dw.Activity[abandonInput, string]("abandon424.slow")
	abandonEcho     = dw.Activity[abandonInput, string]("abandon424.echo")
	abandonCancel   = dw.Update[abandonInput, string]("cancel-scope")
	abandonFinish   = dw.Signal[abandonInput]("finish")
)

// abandonCases are the recorded runs of abandonScoped.
var abandonCases = []string{"before", "after", "open"}

// abandonScoped awaits an abandon activity in a cancellation scope, which
// the cancel-scope update cancels. In before the activity finishes after
// the request and before the delivery, so the await returns its result. In
// after and open it finishes after the delivery, and the await returns the
// scope's cancellation. after then waits for a finish signal, during which
// the activity completes. open returns while the activity still runs.
func abandonScoped(ctx workflow.Context, in abandonInput) (string, error) {
	return abandonScopedWith(ctx, in, workflow.ActivityCancellationAbandon)
}

func abandonScopedWith(ctx workflow.Context, in abandonInput, policy workflow.ActivityCancellationPolicy) (string, error) {
	var got string
	err := workflow.WithCancellationScope(ctx, workflow.CancellationScopeOptions{}, func(ctx workflow.Context, _ *workflow.CancellationScope) error {
		var err error
		got, err = workflow.CallActivityWithOptions(ctx, abandonSlow, in, workflow.ActivityOptions{
			CancellationPolicy: policy, ScheduleToCloseTimeout: time.Minute,
			RetryPolicy: &workflow.ActivityRetryPolicy{MaxAttempts: 1},
		})
		return err
	})
	outcome := "got=" + got
	var cancelled *workflow.CancellationError
	if errors.As(err, &cancelled) {
		outcome = "cancelled reason=" + cancelled.Reason
	} else if err != nil {
		return "", err
	}
	switch in.Case {
	case "open":
		return in.Case + " " + outcome, nil
	case "after":
		finish, err := workflow.AwaitSignal(ctx, abandonFinish)
		if err != nil {
			return "", err
		}
		outcome += " finish=" + finish.Case
	}
	after, err := workflow.CallActivity(ctx, abandonEcho, abandonInput{Case: "after"})
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%s %s after=%s", in.Case, outcome, after), nil
}

func abandonRegistry(t *testing.T, body func(workflow.Context, abandonInput) (string, error)) *Registry {
	t.Helper()
	var registry Registry
	if err := RegisterWorkflow(&registry, abandonWorkflow, body); err != nil {
		t.Fatal(err)
	}
	if err := RegisterSignal(&registry, abandonWorkflow, abandonFinish, func(workflow.Context, abandonInput) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if err := RegisterUpdate(&registry, abandonWorkflow, abandonCancel, func(ctx workflow.Context, in abandonInput) (string, error) {
		scope := workflow.CurrentCancellationScope(ctx)
		if scope == nil {
			return "", errors.New("no scope is waiting")
		}
		return "requested", scope.Cancel(ctx, workflow.ScopeCancelOptions{Reason: in.Case})
	}); err != nil {
		t.Fatal(err)
	}
	return &registry
}

func native367Export(t *testing.T, name string) []byte {
	t.Helper()
	export, err := os.ReadFile("testdata/native-3.67.0-" + name + "-export.json")
	if err != nil {
		t.Fatal(err)
	}
	return export
}
