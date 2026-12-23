package worker

import (
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/workflow"
)

type selectGroupsState struct {
	approved bool
	noise    int
}

type selectGroupsStateKey struct{}

// selectGroupsRegistry registers the workflows recorded in the
// native-3.62.0-select-* exports. With swap set, each Select lists its
// members in the other order.
func selectGroupsRegistry(t *testing.T, swap bool) *Registry {
	t.Helper()
	const queue = "fixture.dev-server-select-groups"
	var registry Registry
	childFlow := dw.Workflow[selectPairItem, string](queue + ".child")
	first := dw.Signal[selectPairItem](queue + ".first")
	approve := dw.Signal[selectPairItem](queue + ".approve")
	noise := dw.Signal[selectPairItem](queue + ".noise")
	child := func(name string) *workflow.Future[string] {
		future, err := workflow.PrepareChildWorkflow(childFlow, selectPairItem{Name: name})
		if err != nil {
			panic(err)
		}
		return future
	}
	group := func(names ...string) workflow.Awaitable {
		futures := make([]*workflow.Future[string], len(names))
		for i, name := range names {
			futures[i] = child(name)
		}
		future, err := workflow.PrepareChildGroup(futures...)
		if err != nil {
			panic(err)
		}
		return future
	}
	approved := func(ctx workflow.Context, timeout time.Duration) workflow.Awaitable {
		state := ctx.Value(selectGroupsStateKey{}).(*selectGroupsState)
		future, err := workflow.PrepareCondition(workflow.ConditionOptions{Key: "approved", Revision: "v1", Timeout: timeout},
			func() bool { return state.approved })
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
		case *workflow.Future[[]string]:
			results, err := future.Get(ctx)
			return "group " + strings.Join(results, ","), err
		case *workflow.Future[bool]:
			satisfied, err := future.Get(ctx)
			return fmt.Sprintf("condition %t", satisfied), err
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
			return "", errors.New("CancelLosers accepted a selection with a child, group, signal or condition")
		}
		won, err := value(ctx, futures[selection.Index()])
		if err != nil {
			won = "failed: " + err.Error()
		}
		if _, lost := value(ctx, futures[1-selection.Index()]); !errors.Is(lost, workflow.ErrSelectionLost) {
			return "", fmt.Errorf("loser returned %v", lost)
		}
		return fmt.Sprintf("%d:%s", selection.Index(), won), nil
	}
	bodies := map[string]func(workflow.Context) (string, error){
		"child-condition-reopen": func(ctx workflow.Context) (string, error) {
			return pick(ctx, child("slow"), approved(ctx, 0))
		},
		"condition-group-reopen": func(ctx workflow.Context) (string, error) {
			return pick(ctx, approved(ctx, time.Minute), group("slow", "slow"))
		},
		"condition-loses-to-child": func(ctx workflow.Context) (string, error) {
			picked, err := pick(ctx, approved(ctx, 0), child("fast"))
			if err != nil {
				return "", err
			}
			if err := workflow.Sleep(ctx, 5*time.Second); err != nil {
				return "", err
			}
			state := ctx.Value(selectGroupsStateKey{}).(*selectGroupsState)
			ok, err := workflow.AwaitCondition(ctx, workflow.ConditionOptions{Key: "after", Revision: "v1"}, func() bool { return state.approved })
			return fmt.Sprintf("%s; then %t", picked, ok), err
		},
		"condition-timeout": func(ctx workflow.Context) (string, error) {
			return pick(ctx, group("slow", "slow"), approved(ctx, 3*time.Second))
		},
		"group-wins-condition": func(ctx workflow.Context) (string, error) {
			return pick(ctx, group("fast", "medium"), approved(ctx, time.Minute))
		},
		"signal-wins-group": func(ctx workflow.Context) (string, error) {
			return pick(ctx, signal(first), group("slow", "slow"))
		},
		"group-wins-signal": func(ctx workflow.Context) (string, error) {
			picked, err := pick(ctx, group("fast", "medium"), signal(first))
			if err != nil {
				return "", err
			}
			next, err := workflow.AwaitSignal(ctx, first)
			return picked + "; then " + next.Name, err
		},
		"group-fails": func(ctx workflow.Context) (string, error) {
			return pick(ctx, signal(first), group("fail", "slow"))
		},
	}
	for name, body := range bodies {
		flow := dw.Workflow[dw.Unit, string](queue + "." + name)
		if err := RegisterWorkflow(&registry, flow, func(ctx workflow.Context, _ dw.Unit) (string, error) {
			return body(workflow.WithValue(ctx, selectGroupsStateKey{}, &selectGroupsState{}))
		}); err != nil {
			t.Fatal(err)
		}
		if err := RegisterSignal(&registry, flow, first, func(workflow.Context, selectPairItem) error { return nil }); err != nil {
			t.Fatal(err)
		}
		if err := RegisterSignal(&registry, flow, approve, func(ctx workflow.Context, _ selectPairItem) error {
			ctx.Value(selectGroupsStateKey{}).(*selectGroupsState).approved = true
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if err := RegisterSignal(&registry, flow, noise, func(ctx workflow.Context, _ selectPairItem) error {
			ctx.Value(selectGroupsStateKey{}).(*selectGroupsState).noise++
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	return &registry
}

// Native 3.62.0 records Select over a condition and a child workflow or a
// child group, and over a child group and a signal, with each winner. In the
// reopen cases a noise signal wakes the condition while its predicate is
// still false, so the member's wait reopens before approve wins it. A group
// wins when its last child completes, or at its first child failure. The
// -turns exports come from a server with DW_WORKFLOW_TURN_ENROLLMENT=true
// (sdk-go#292).
func TestSelectionGroupsReplayNativeExports(t *testing.T) {
	for _, name := range []string{
		"child-condition-reopen", "condition-group-reopen", "condition-loses-to-child", "condition-timeout",
		"group-wins-condition", "signal-wins-group", "group-wins-signal", "group-fails",
	} {
		for _, suffix := range []string{"", "-turns"} {
			t.Run(name+suffix, func(t *testing.T) {
				export, err := os.ReadFile("testdata/native-3.62.0-select-" + name + suffix + "-export.json")
				if err != nil {
					t.Fatal(err)
				}
				if err := ReplayExport(t.Context(), selectGroupsRegistry(t, false), export); err != nil {
					t.Fatalf("replay: %v", err)
				}
				err = ReplayExport(t.Context(), selectGroupsRegistry(t, true), export)
				var mismatch *ShapeMismatch
				if !errors.As(err, &mismatch) {
					t.Fatalf("replay with swapped members = %v", err)
				}
			})
		}
	}
}

// Select refuses a group or condition pair Native doesn't admit before any
// command, and the Prepare functions refuse members they can't run.
func TestSelectionGroupsRefuseUnsupportedMembers(t *testing.T) {
	start := time.Date(2026, 12, 17, 0, 0, 0, 0, time.UTC)
	input, err := avro.Marshal(dw.Unit{})
	if err != nil {
		t.Fatal(err)
	}
	childFlow := dw.Workflow[selectPairItem, string]("pair.child")
	activity := dw.Activity[selectPairItem, string]("pair.echo")
	first := dw.Signal[selectPairItem]("pair.first")
	named := dw.Signal[selectPairItem]("group")
	children := func() (*workflow.Future[[]string], error) {
		left, err := workflow.PrepareChildWorkflow(childFlow, selectPairItem{Name: "left"})
		if err != nil {
			return nil, err
		}
		right, err := workflow.PrepareChildWorkflow(childFlow, selectPairItem{Name: "right"})
		if err != nil {
			return nil, err
		}
		return workflow.PrepareChildGroup(left, right)
	}
	condition := func() (*workflow.Future[bool], error) {
		return workflow.PrepareCondition(workflow.ConditionOptions{Key: "ready", Revision: "v1"}, func() bool { return false })
	}
	for name, futures := range map[string]func() ([]workflow.Awaitable, error){
		"group and activity": func() ([]workflow.Awaitable, error) {
			group, err := children()
			if err != nil {
				return nil, err
			}
			call, err := workflow.PrepareActivity(activity, selectPairItem{})
			return []workflow.Awaitable{call, group}, err
		},
		"two groups": func() ([]workflow.Awaitable, error) {
			left, err := children()
			if err != nil {
				return nil, err
			}
			right, err := children()
			return []workflow.Awaitable{left, right}, err
		},
		"condition and signal": func() ([]workflow.Awaitable, error) {
			wait, err := condition()
			if err != nil {
				return nil, err
			}
			signal, err := workflow.PrepareSignal(first)
			return []workflow.Awaitable{signal, wait}, err
		},
		"two conditions": func() ([]workflow.Awaitable, error) {
			left, err := condition()
			if err != nil {
				return nil, err
			}
			right, err := condition()
			return []workflow.Awaitable{left, right}, err
		},
		"group and a signal named group": func() ([]workflow.Awaitable, error) {
			group, err := children()
			if err != nil {
				return nil, err
			}
			signal, err := workflow.PrepareSignal(named)
			return []workflow.Awaitable{group, signal}, err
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
			opened, _ := runWorkflowReplay(t.Context(), bareHistory("StartAccepted", "WorkflowStarted"), start, input, handler, replayOptions{})
			if len(opened.prefix) != 0 || opened.command != nil || !opened.workflowReturnedError ||
				opened.err == nil || !strings.Contains(opened.err.Error(), "workflow selection takes") {
				t.Fatalf("Select(%s) = %+v (%v)", name, opened, opened.err)
			}
		})
	}
	for name, member := range map[string]func() (*workflow.Future[[]string], error){
		"condition": func() (*workflow.Future[[]string], error) { return nil, nil },
		"group":     children,
	} {
		handler := bindHandler(RegistrationSite{}, func(ctx workflow.Context, _ dw.Unit) ([][]string, error) {
			if name == "condition" {
				wait, err := condition()
				if err != nil {
					return nil, err
				}
				_, err = workflow.All(ctx, wait)
				return nil, err
			}
			group, err := member()
			if err != nil {
				return nil, err
			}
			return workflow.All(ctx, group)
		})
		opened, _ := runWorkflowReplay(t.Context(), bareHistory("StartAccepted", "WorkflowStarted"), start, input, handler, replayOptions{})
		if len(opened.prefix) != 0 || opened.command != nil || !opened.workflowReturnedError ||
			opened.err == nil || !strings.Contains(opened.err.Error(), "condition or child group futures") {
			t.Fatalf("All over a %s future = %+v (%v)", name, opened, opened.err)
		}
	}
	// Outside Select, Get on a condition opens a plain condition wait, and
	// Get on a group starts its children as All does.
	handler := bindHandler(RegistrationSite{}, func(ctx workflow.Context, _ dw.Unit) (string, error) {
		wait, err := condition()
		if err != nil {
			return "", err
		}
		_, err = wait.Get(ctx)
		return "", err
	})
	opened, _ := runWorkflowReplay(t.Context(), bareHistory("StartAccepted", "WorkflowStarted"), start, input, handler, replayOptions{})
	if opened.err != nil || opened.command == nil || opened.command.Type != "open_condition_wait" ||
		opened.command.Key != "ready" || opened.command.parallelGroup.ID != "" {
		t.Fatalf("Get on a condition future = %+v (%v)", opened.command, opened.err)
	}
	handler = bindHandler(RegistrationSite{}, func(ctx workflow.Context, _ dw.Unit) ([]string, error) {
		group, err := children()
		if err != nil {
			return nil, err
		}
		return group.Get(ctx)
	})
	opened, _ = runWorkflowReplay(t.Context(), bareHistory("StartAccepted", "WorkflowStarted"), start, input, handler, replayOptions{})
	scheduled := slices.Clone(opened.prefix)
	if opened.command != nil {
		scheduled = append(scheduled, *opened.command)
	}
	if opened.err != nil || len(scheduled) != 2 {
		t.Fatalf("Get on a child group future = %+v %+v (%v)", opened.prefix, opened.command, opened.err)
	}
	for _, command := range scheduled {
		if command.Type != "start_child_workflow" || command.parallelGroup.ID != "parallel-children:1:2" {
			t.Fatalf("Get on a child group future scheduled %+v", command)
		}
	}
	if _, err := workflow.PrepareCondition(workflow.ConditionOptions{}, nil); err == nil {
		t.Fatal("PrepareCondition accepted a nil predicate")
	}
	if _, err := workflow.PrepareChildGroup[string](); err == nil {
		t.Fatal("PrepareChildGroup accepted no children")
	}
	call, err := workflow.PrepareActivity(activity, selectPairItem{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := workflow.PrepareChildGroup(call); err == nil {
		t.Fatal("PrepareChildGroup accepted an activity future")
	}
	left, err := workflow.PrepareChildWorkflow(childFlow, selectPairItem{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := workflow.PrepareChildGroup(left, left); err == nil {
		t.Fatal("PrepareChildGroup accepted one child twice")
	}
	if _, err := workflow.PrepareChildGroup(left); err != nil {
		t.Fatal(err)
	}
	if _, err := workflow.PrepareChildGroup(left); err == nil {
		t.Fatal("PrepareChildGroup accepted a child another group claimed")
	}
}
