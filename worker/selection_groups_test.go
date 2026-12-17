package worker

import (
	"encoding/json"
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

// Each signal applied to a selection member came from a workflow task that
// claimed it before Native recorded the wake or the winner. Replaying that
// task produces the command its completion recorded: the reopened condition
// wait after a false wake, or the step after the winner.
func TestSelectionGroupsClaimMatchesRecordedApplication(t *testing.T) {
	for _, name := range []string{"child-condition-reopen", "condition-group-reopen", "signal-wins-group"} {
		t.Run(name, func(t *testing.T) {
			fixture := loadClaimFixture(t, "testdata/native-3.62.0-select-"+name+"-export.json", selectGroupsRegistry(t, false))
			applications := fixture.appliedSignals(t)
			if len(applications) == 0 {
				t.Fatal("fixture records no signal application")
			}
			for applied, receipt := range applications {
				if fixture.history[applied-2].Kind != "MessageCursorAdvanced" {
					t.Fatalf("application %d has no cursor advance before it", applied)
				}
				claim := fixture.receipts[receipt]
				live := fixture.replay(t, applied-2, &claim)
				if live.err != nil || (live.command == nil && len(live.prefix) == 0) {
					t.Fatalf("claim of receipt %d failed the task: %+v (%v)", receipt, live, live.err)
				}
				// The completion records the wake, the winner and the
				// cancelled condition timer before the next command.
				recorded := applied
				for recorded < len(fixture.history) {
					kind := fixture.history[recorded].Kind
					if kind != "ConditionWaitSatisfied" && kind != "SelectionResolved" && kind != "TimerCancelled" {
						break
					}
					recorded++
				}
				if reopened := fixture.history[recorded]; reopened.Kind == "ConditionWaitOpened" {
					// A false wake: the task reopens the member's wait with
					// the rest of its timeout.
					var wait struct {
						Sequence int    `json:"sequence"`
						Timeout  *int64 `json:"timeout_seconds"`
					}
					if err := json.Unmarshal(reopened.Payload, &wait); err != nil {
						t.Fatal(err)
					}
					if live.command != nil || len(live.prefix) != 1 {
						t.Fatalf("false wake of receipt %d produced %+v %+v", receipt, live.prefix, live.command)
					}
					command := live.prefix[0]
					if command.Type != "open_condition_wait" || command.Sequence != wait.Sequence ||
						(wait.Timeout == nil) != (command.Timeout == nil) || (wait.Timeout != nil && *wait.Timeout != *command.Timeout) {
						t.Fatalf("false wake of receipt %d reopened %+v, recorded %+v", receipt, command, wait)
					}
					continue
				}
				offline := fixture.replay(t, recorded, nil)
				if offline.err != nil {
					t.Fatalf("history through %d: %v", recorded, offline.err)
				}
				if !sameCommandType(live.command, offline.command) || !samePrefixTypes(live.prefix, offline.prefix) {
					t.Fatalf("claim of receipt %d produced %+v %+v, recorded history produced %+v %+v",
						receipt, live.prefix, live.command, offline.prefix, offline.command)
				}
			}
		})
	}
}

func samePrefixTypes(left, right []workflowCommand) bool {
	if len(left) != len(right) {
		return false
	}
	for i := range left {
		if !sameCommandType(&left[i], &right[i]) {
			return false
		}
	}
	return true
}

// On a server with DW_WORKFLOW_TURN_ENROLLMENT=true, Native opened turn 2 for
// the noise signal at event 6. The child finished at event 8 before a task
// applied that signal, and Native resolved the selection for the child at
// event 9. The task that claims the signal sees the recorded winner on its
// own turn, delivers the signal to the losing condition and completes.
func TestSelectionGroupsClaimAfterARacedChildWin(t *testing.T) {
	fixture := loadClaimFixture(t, "testdata/native-3.62.0-select-raced-claim-turns-export.json", selectGroupsRegistry(t, false))
	if len(fixture.history) != 9 || fixture.history[7].Kind != "ChildRunCompleted" || fixture.history[8].Kind != "SelectionResolved" {
		t.Fatalf("fixture history changed: %d events", len(fixture.history))
	}
	claim := fixture.receipts[6]
	closed := 5
	turn := workflowTaskTurn{Sequence: 2, HistoryStart: 6}
	fixture.options.turnPlan = &replayTurnPlan{
		projection: workflowTurnProjection{Turns: []workflowTaskTurn{{Sequence: 1, HistoryStart: 2, HistoryEnd: &closed}, turn}},
		current:    &turn, pending: &workflowTaskTurnInput{HistorySequence: 6, TurnSequence: 2},
	}
	live := fixture.replay(t, len(fixture.history), &claim)
	if live.err != nil || live.command == nil || live.command.Type != "complete_workflow" || live.command.Result == nil {
		t.Fatalf("raced claim = %+v (%v)", live.command, live.err)
	}
	var result string
	if err := decodeTestResult(live.command.Result.Blob, &result); err != nil || result != "0:child slow" {
		t.Fatalf("raced claim returned %q (%v)", result, err)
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
		"group and timer": func() ([]workflow.Awaitable, error) {
			group, err := children()
			return []workflow.Awaitable{group, workflow.PrepareTimer(time.Second)}, err
		},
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
		"condition and timer": func() ([]workflow.Awaitable, error) {
			wait, err := condition()
			return []workflow.Awaitable{wait, workflow.PrepareTimer(time.Second)}, err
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
			opened, _ := runWorkflowReplay(t.Context(), turnFixtureHistory("StartAccepted", "WorkflowStarted"), start, input, handler, replayOptions{})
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
		opened, _ := runWorkflowReplay(t.Context(), turnFixtureHistory("StartAccepted", "WorkflowStarted"), start, input, handler, replayOptions{})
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
	opened, _ := runWorkflowReplay(t.Context(), turnFixtureHistory("StartAccepted", "WorkflowStarted"), start, input, handler, replayOptions{})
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
	opened, _ = runWorkflowReplay(t.Context(), turnFixtureHistory("StartAccepted", "WorkflowStarted"), start, input, handler, replayOptions{})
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
