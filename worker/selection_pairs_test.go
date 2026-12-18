package worker

import (
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/workflow"
)

type selectPairItem struct {
	Name string `json:"name"`
}

// selectPairRegistry registers the workflows recorded in the
// native-3.61.0-select-*-export.json fixtures. swap reverses each
// selection's member order.
func selectPairRegistry(t *testing.T, swap bool) *Registry {
	t.Helper()
	const queue = "fixture.dev-server-select-pairs"
	childFlow := dw.Workflow[selectPairItem, string](queue + ".child")
	first := dw.Signal[selectPairItem](queue + ".first")
	second := dw.Signal[selectPairItem](queue + ".second")
	var registry Registry
	if err := RegisterWorkflow(&registry, childFlow, func(ctx workflow.Context, in selectPairItem) (string, error) {
		return "child " + in.Name, nil
	}); err != nil {
		t.Fatal(err)
	}
	child := func(name string) workflow.Awaitable {
		future, err := workflow.PrepareChildWorkflow(childFlow, selectPairItem{Name: name})
		if err != nil {
			panic(err)
		}
		return future
	}
	signal := func(ref dw.SignalRef[selectPairItem]) workflow.Awaitable {
		future, err := workflow.PrepareSignal(ref)
		if err != nil {
			panic(err)
		}
		return future
	}
	value := func(ctx workflow.Context, future workflow.Awaitable) (string, error) {
		switch future := future.(type) {
		case *workflow.Future[string]:
			return future.Get(ctx)
		case *workflow.Future[selectPairItem]:
			in, err := future.Get(ctx)
			return "signal " + in.Name, err
		}
		return "", errors.New("unknown future")
	}
	pick := func(ctx workflow.Context, futures ...workflow.Awaitable) (string, error) {
		if swap {
			futures[0], futures[1] = futures[1], futures[0]
		}
		selection, err := workflow.Select(ctx, futures...)
		if err != nil {
			return "", err
		}
		if err := selection.CancelLosers(); err == nil {
			return "", errors.New("CancelLosers accepted a child or signal selection")
		}
		won, err := value(ctx, futures[selection.Index()])
		if err != nil {
			return "", err
		}
		if _, lost := value(ctx, futures[1-selection.Index()]); !errors.Is(lost, workflow.ErrSelectionLost) {
			return "", fmt.Errorf("loser returned %v", lost)
		}
		return fmt.Sprintf("%d:%s", selection.Index(), won), nil
	}
	then := func(ctx workflow.Context, picked string) (string, error) {
		next, err := workflow.AwaitSignal(ctx, first)
		return picked + "; then " + next.Name, err
	}
	bodies := map[string]func(workflow.Context) (string, error){
		"signal-wins": func(ctx workflow.Context) (string, error) {
			picked, err := pick(ctx, child("slow"), signal(first))
			if err != nil {
				return "", err
			}
			return then(ctx, picked)
		},
		"child-wins": func(ctx workflow.Context) (string, error) {
			picked, err := pick(ctx, child("fast"), signal(first))
			if err != nil {
				return "", err
			}
			return then(ctx, picked)
		},
		"late-loser": func(ctx workflow.Context) (string, error) {
			picked, err := pick(ctx, child("fast"), signal(first))
			if err != nil {
				return "", err
			}
			if err := workflow.Sleep(ctx, 5*time.Second); err != nil {
				return "", err
			}
			return then(ctx, picked)
		},
		"signal-first": func(ctx workflow.Context) (string, error) { return pick(ctx, signal(first), child("slow")) },
		"two-signals":  func(ctx workflow.Context) (string, error) { return pick(ctx, signal(first), signal(second)) },
	}
	for name, body := range bodies {
		flow := dw.Workflow[dw.Unit, string](queue + "." + name)
		if err := RegisterWorkflow(&registry, flow, func(ctx workflow.Context, _ dw.Unit) (string, error) { return body(ctx) }); err != nil {
			t.Fatal(err)
		}
		for _, ref := range []dw.SignalRef[selectPairItem]{first, second} {
			if err := RegisterSignal(&registry, flow, ref, func(workflow.Context, selectPairItem) error { return nil }); err != nil {
				t.Fatal(err)
			}
		}
	}
	return &registry
}

// Native 3.61.0 records Select over a child workflow and a signal, in both
// orders and with each winner, and over two signals. In late-loser the
// child wins, and a signal applied to the losing wait reaches the next
// AwaitSignal of its name (sdk-go#292).
func TestSelectionPairsReplayNativeExports(t *testing.T) {
	for _, name := range []string{"signal-wins", "child-wins", "late-loser", "signal-first", "two-signals"} {
		t.Run(name, func(t *testing.T) {
			export, err := os.ReadFile("testdata/native-3.61.0-select-" + name + "-export.json")
			if err != nil {
				t.Fatal(err)
			}
			if err := ReplayExport(t.Context(), selectPairRegistry(t, false), export); err != nil {
				t.Fatalf("replay: %v", err)
			}
			err = ReplayExport(t.Context(), selectPairRegistry(t, true), export)
			var mismatch *ShapeMismatch
			if !errors.As(err, &mismatch) {
				t.Fatalf("replay with swapped members = %v", err)
			}
		})
	}
}

// Select refuses pairs Native doesn't admit before any command, and All
// refuses signal futures.
func TestSelectionRefusesUnsupportedPairs(t *testing.T) {
	start := time.Date(2026, 12, 17, 0, 0, 0, 0, time.UTC)
	input, err := avro.Marshal(dw.Unit{})
	if err != nil {
		t.Fatal(err)
	}
	childFlow := dw.Workflow[selectPairItem, string]("pair.child")
	activity := dw.Activity[selectPairItem, string]("pair.echo")
	first := dw.Signal[selectPairItem]("pair.first")
	for name, futures := range map[string]func() ([]workflow.Awaitable, error){
		"two timers": func() ([]workflow.Awaitable, error) {
			return []workflow.Awaitable{workflow.PrepareTimer(time.Second), workflow.PrepareTimer(2 * time.Second)}, nil
		},
		"child and activity": func() ([]workflow.Awaitable, error) {
			child, err := workflow.PrepareChildWorkflow(childFlow, selectPairItem{})
			if err != nil {
				return nil, err
			}
			call, err := workflow.PrepareActivity(activity, selectPairItem{})
			return []workflow.Awaitable{child, call}, err
		},
		"activity and signal": func() ([]workflow.Awaitable, error) {
			call, err := workflow.PrepareActivity(activity, selectPairItem{})
			if err != nil {
				return nil, err
			}
			signal, err := workflow.PrepareSignal(first)
			return []workflow.Awaitable{call, signal}, err
		},
		"one signal twice": func() ([]workflow.Awaitable, error) {
			left, err := workflow.PrepareSignal(first)
			if err != nil {
				return nil, err
			}
			right, err := workflow.PrepareSignal(first)
			return []workflow.Awaitable{left, right}, err
		},
	} {
		t.Run(name, func(t *testing.T) {
			handler := bindHandler(RegistrationSite{}, func(ctx workflow.Context, _ dw.Unit) (string, error) {
				members, err := futures()
				if err != nil {
					return "", err
				}
				_, err = workflow.Select(ctx, members...)
				return "", err
			})
			opened, _ := runWorkflowReplay(t.Context(), turnFixtureHistory("StartAccepted", "WorkflowStarted"), start, input, handler, replayOptions{})
			if len(opened.prefix) != 0 || opened.command != nil || !opened.workflowReturnedError ||
				opened.err == nil || !strings.Contains(opened.err.Error(), "workflow selection takes") {
				t.Fatalf("Select(%s) = %+v (%v)", name, opened, opened.err)
			}
		})
	}
	handler := bindHandler(RegistrationSite{}, func(ctx workflow.Context, _ dw.Unit) ([]selectPairItem, error) {
		signal, err := workflow.PrepareSignal(first)
		if err != nil {
			return nil, err
		}
		return workflow.All(ctx, signal)
	})
	opened, _ := runWorkflowReplay(t.Context(), turnFixtureHistory("StartAccepted", "WorkflowStarted"), start, input, handler, replayOptions{})
	if len(opened.prefix) != 0 || opened.command != nil || !opened.workflowReturnedError ||
		opened.err == nil || !strings.Contains(opened.err.Error(), "signal futures") {
		t.Fatalf("All over a signal future = %+v (%v)", opened, opened.err)
	}
}
