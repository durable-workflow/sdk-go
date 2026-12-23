package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"testing"
	"time"

	"go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/internal/workflowcontext"
	"go.durable-workflow.com/sdk/workflow"
)

// The workflows that recorded the decided-race exports in testdata
// (durable-workflow/.github#942). See testdata/README.md.
type raceInput struct {
	MS int `json:"ms"`
}

type raceSignal struct {
	V string `json:"v"`
}

type raceCountKey struct{}

var (
	raceSignals    = durableworkflow.Workflow[raceInput, string]("race942.signals")
	raceConditions = durableworkflow.Workflow[raceInput, string]("race942.conditions")
	raceThenStep   = durableworkflow.Workflow[raceInput, string]("race942.step")
	raceKid        = durableworkflow.Workflow[raceInput, string]("race942.kid")
	raceWork       = durableworkflow.Activity[raceInput, string]("race942.work")
	raceGo         = durableworkflow.Signal[raceSignal]("go")
)

func raceRegistry() (*Registry, error) {
	var r Registry
	steps := func(ctx workflow.Context, in raceInput, race func() (string, error)) (string, error) {
		if _, err := workflow.CallActivity(ctx, raceWork, in); err != nil {
			return "", err
		}
		first, err := race()
		if err != nil {
			return "", err
		}
		second, err := race()
		if err != nil {
			return "", err
		}
		if _, err := workflow.CallActivity(ctx, raceWork, in); err != nil {
			return "", err
		}
		return first + "," + second, workflow.Sleep(ctx, time.Second)
	}
	err := errors.Join(
		RegisterWorkflow(&r, raceSignals, func(ctx workflow.Context, in raceInput) (string, error) {
			return steps(ctx, in, func() (string, error) {
				kid, err := workflow.PrepareChildWorkflow(raceKid, raceInput{MS: 1000})
				if err != nil {
					return "", err
				}
				message, err := workflow.PrepareSignal(raceGo)
				if err != nil {
					return "", err
				}
				if won, err := workflow.Select(ctx, kid, message); err != nil || won.Index() == 0 {
					return "child", err
				}
				value, err := message.Get(ctx)
				return value.V, err
			})
		}),
		RegisterWorkflow(&r, raceConditions, func(ctx workflow.Context, in raceInput) (string, error) {
			count, races := 0, 0
			ctx = workflow.WithValue(ctx, raceCountKey{}, &count)
			return steps(ctx, in, func() (string, error) {
				races++
				needed := races
				timer := workflow.PrepareTimer(time.Second)
				ready, err := workflow.PrepareCondition(workflow.ConditionOptions{Key: "ready", Revision: "v1"}, func() bool { return count >= needed })
				if err != nil {
					return "", err
				}
				won, err := workflow.Select(ctx, timer, ready)
				if err != nil || won.Index() == 0 {
					return "timer", err
				}
				return fmt.Sprint(count), won.CancelLosers()
			})
		}),
		RegisterWorkflow(&r, raceThenStep, func(ctx workflow.Context, in raceInput) (string, error) {
			count := 0
			ctx = workflow.WithValue(ctx, raceCountKey{}, &count)
			if _, err := workflow.CallActivity(ctx, raceWork, in); err != nil {
				return "", err
			}
			ready, err := workflow.PrepareCondition(workflow.ConditionOptions{Key: "ready", Revision: "v1"}, func() bool { return count > 0 })
			if err != nil {
				return "", err
			}
			won, err := workflow.Select(ctx, workflow.PrepareTimer(time.Minute), ready)
			if err != nil {
				return "", err
			}
			if _, err := workflow.CallActivity(ctx, raceWork, in); err != nil {
				return "", err
			}
			return fmt.Sprint(won.Index()), workflow.Sleep(ctx, time.Second)
		}),
		RegisterWorkflow(&r, raceKid, func(ctx workflow.Context, in raceInput) (string, error) {
			return "kid", workflow.Sleep(ctx, time.Duration(in.MS)*time.Millisecond)
		}),
		RegisterActivity(&r, raceWork, func(_ context.Context, in raceInput) (string, error) {
			time.Sleep(time.Duration(in.MS) * time.Millisecond)
			return "ok", nil
		}),
		RegisterSignal(&r, raceSignals, raceGo, func(workflow.Context, raceSignal) error { return nil }),
		RegisterSignal(&r, raceThenStep, raceGo, countSignal),
		RegisterSignal(&r, raceConditions, raceGo, countSignal))

	return &r, err
}

func countSignal(ctx workflow.Context, _ raceSignal) error {
	if count, ok := ctx.Value(raceCountKey{}).(*int); ok {
		*count++
	}
	return nil
}

func TestDecidedRacesReplayAsRecorded(t *testing.T) {
	registry, err := raceRegistry()
	if err != nil {
		t.Fatal(err)
	}
	for name, path := range map[string]string{
		"a signal decides the first of two races":                      "testdata/native-3.75.0-go-decided-race-signals-export.json",
		"a condition decides the first of two races":                   "testdata/native-3.75.0-go-decided-race-conditions-export.json",
		"a step follows a race that a condition decided":               "testdata/native-3.75.0-go-decided-race-then-step-export.json",
		"v1.23.0 started the first race although the signal was there": "testdata/native-3.75.0-go-v1.23.0-race-signals-export.json",
	} {
		t.Run(name, func(t *testing.T) {
			export, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			if err := ReplayExport(t.Context(), registry, export); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestARaceWaitsForASignalThatIsNotDelivered(t *testing.T) {
	event := func(kind, id, name string) historyEvent {
		return historyEvent{Kind: kind, Payload: json.RawMessage(fmt.Sprintf(`{"signal_id":%q,"signal_name":%q}`, id, name))}
	}
	history := []historyEvent{
		event("SignalReceived", "1", "applied"), event("SignalReceived", "2", "claimed"),
		event("SignalApplied", "1", "applied"), event("SignalReceived", "3", "go"),
	}
	undelivered := undeliveredSignals(history, &claimedSignal{ID: "2"})
	if !maps.Equal(undelivered, map[string]bool{"go": true}) {
		t.Fatalf("undelivered %v", undelivered)
	}

	member := func(kind, name string) workflowcontext.SelectMember {
		return workflowcontext.SelectMember{Kind: kind, Name: name}
	}
	handled := map[string]registeredHandler[workflow.Context]{"go": {}}
	for name, test := range map[string]struct {
		replay  workflowReplay
		members []workflowcontext.SelectMember
		waits   bool
	}{
		"its signal":              {workflowReplay{}, []workflowcontext.SelectMember{member("child", "kid"), member("signal", "go")}, true},
		"another signal":          {workflowReplay{}, []workflowcontext.SelectMember{member("child", "kid"), member("signal", "claimed")}, false},
		"a condition's signal":    {workflowReplay{signalHandlers: handled}, []workflowcontext.SelectMember{member("timer", ""), member("condition", "")}, true},
		"a signal without effect": {workflowReplay{}, []workflowcontext.SelectMember{member("timer", ""), member("condition", "")}, false},
		"an offline replay":       {workflowReplay{offline: true}, []workflowcontext.SelectMember{member("child", "kid"), member("signal", "go")}, false},
	} {
		t.Run(name, func(t *testing.T) {
			test.replay.awaitsDelivery = undelivered
			if got := test.replay.awaitsDecision(test.members); got != test.waits {
				t.Fatalf("waits %t", got)
			}
		})
	}
}
