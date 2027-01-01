package worker

import (
	"os"
	"strings"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/workflow"
)

type besideGroupKey struct{}

type besideGroupInput struct{ Shape string }

// awaitBesideGroup awaits conditions before, in and after a Parallel group.
// The count starts at 1 and each "go" signal adds one.
func awaitBesideGroup(ctx workflow.Context, input besideGroupInput) ([]bool, error) {
	count := 1
	ctx = workflow.WithValue(ctx, besideGroupKey{}, &count)
	atLeast := func(want int) func(workflow.Context) (bool, error) {
		return func(ctx workflow.Context) (bool, error) {
			return workflow.AwaitCondition(ctx, workflow.ConditionOptions{Key: "same", Revision: "r", Timeout: 3 * time.Second},
				func() bool { return count >= want })
		}
	}
	if input.Shape == "cancelled" {
		// Only the timer opens, so the recorded group has one member.
		return workflow.Parallel(ctx, atLeast(1), func(ctx workflow.Context) (bool, error) {
			return true, workflow.Sleep(ctx, time.Hour)
		})
	}
	first, group, after := 1, 2, 0
	switch input.Shape {
	case "woken":
		first, group = 2, 9
	case "late":
		first, after = 0, 2
	}
	var results []bool
	add := func(result bool, err error) error {
		results = append(results, result)
		return err
	}
	if first != 0 {
		if err := add(atLeast(first)(ctx)); err != nil {
			return nil, err
		}
	}
	members, err := workflow.Parallel(ctx, atLeast(group), atLeast(group))
	if err != nil {
		return nil, err
	}
	results = append(results, members...)
	if after != 0 {
		for want := after; want < after+2; want++ {
			if want > after && count >= want { // The recorded runs don't have a wait that already held.
				results = append(results, true)
				continue
			}
			if err := add(atLeast(want)(ctx)); err != nil {
				return nil, err
			}
		}
	}
	return results, nil
}

var besideGroupWorkflow = dw.Workflow[besideGroupInput, []bool]("fixture.condition-beside-group")

func besideGroupRegistry(t *testing.T) *Registry {
	t.Helper()
	var registry Registry
	ref := besideGroupWorkflow
	if err := RegisterWorkflow(&registry, ref, awaitBesideGroup); err != nil {
		t.Fatal(err)
	}
	if err := RegisterSignal(&registry, ref, dw.Signal[dw.Unit]("go"), func(ctx workflow.Context, _ dw.Unit) error {
		*ctx.Value(besideGroupKey{}).(*int)++
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return &registry
}

func besideGroupExport(name string) string {
	return "testdata/native-3.73.0-condition-group-" + name + "-export.json"
}

// A signal ends a wait's own record. The next recorded step can be a group's
// (sdk-go#495).
func TestConditionBeforeConditionGroupReplays(t *testing.T) {
	export, err := os.ReadFile(besideGroupExport("after-woken-wait"))
	if err != nil {
		t.Fatal(err)
	}
	if err := ReplayExport(t.Context(), besideGroupRegistry(t), export); err != nil {
		t.Fatal(err)
	}
}

// A wait records its own step, also if its condition already holds. So it
// can't stand in for a recorded group.
func TestConditionBeforeRecordedConditionGroupIsRefused(t *testing.T) {
	for _, holds := range []bool{false, true} {
		fixture := loadRecordedRun(t, besideGroupExport("after-held-wait"), besideGroupRegistry(t))
		fixture.options.offline = true
		fixture.handler = bindHandler(RegistrationSite{}, func(ctx workflow.Context, _ besideGroupInput) ([]bool, error) {
			ready, err := workflow.AwaitCondition(ctx, workflow.ConditionOptions{Key: "same", Revision: "r"}, func() bool { return holds })
			return []bool{ready}, err
		})
		result := fixture.replay(t, len(fixture.history)-1)
		if result.err == nil || !strings.Contains(result.err.Error(), "workflow authored condition wait but history has parallel condition") {
			t.Fatalf("a condition that is %t: replay = %+v", holds, result)
		}
	}
}

// A signal can arrive while the timers that end a group are waiting for a
// workflow task. No wait of the group can take it (sdk-go#497).
func TestSignalAfterConditionGroupTimedOut(t *testing.T) {
	for _, name := range []string{"signal-after-timeout", "signals-around-timeout"} {
		t.Run(name, func(t *testing.T) {
			export, err := os.ReadFile(besideGroupExport(name))
			if err != nil {
				t.Fatal(err)
			}
			registry := besideGroupRegistry(t)
			if err := ReplayExport(t.Context(), registry, export); err != nil {
				t.Fatalf("completed history: %v", err)
			}
		})
	}
}

// History names a delivery's span only beyond one operation, and a held
// condition leaves a group with one.
func TestCancellationOfGroupWithOneOpenMember(t *testing.T) {
	export, err := os.ReadFile(besideGroupExport("cancelled"))
	if err != nil {
		t.Fatal(err)
	}
	if err := ReplayExport(t.Context(), besideGroupRegistry(t), export); err != nil {
		t.Fatal(err)
	}
}
