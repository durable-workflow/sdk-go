package workflow

import (
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
)

func TestSelectRefusesUnsupportedMembersBeforeStarting(t *testing.T) {
	ref := dw.Activity[struct{ Value string }, string]("fixture.activity")
	activity, err := PrepareActivity(ref, struct{ Value string }{Value: "x"})
	if err != nil {
		t.Fatal(err)
	}
	timer := PrepareTimer(time.Second)
	other := PrepareTimer(2 * time.Second)
	var uninitialized *Future[string]
	for name, members := range map[string][]Awaitable{
		"empty":         nil,
		"one":           {activity},
		"timer first":   {timer, activity},
		"two timers":    {timer, other},
		"three members": {activity, timer, other},
		"nil member":    {uninitialized, timer},
	} {
		if _, err := Select(Context{}, members...); err == nil {
			t.Errorf("%s: selection accepted unsupported members", name)
		}
	}
	if activity.resolving || timer.resolving || other.resolving {
		t.Fatal("a refused selection claimed a future")
	}
	if _, err := Select(Context{}, activity, timer); err == nil || activity.resolving || timer.resolving {
		t.Fatalf("selection without a workflow runtime = %v and kept its claims", err)
	}
}
