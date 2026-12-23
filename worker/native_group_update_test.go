package worker

import (
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/workflow"
)

// The workflows that recorded the Native 3.57.0 group update exports in
// testdata (#325). Each starts a group, and a client sends the "bump"
// update while the group waits. The handler changes state the workflow
// reads after the group returns. See testdata/README.md.
type groupUpdateInput struct {
	ID   string
	Wait int
}

type groupUpdateState struct{ N int }
type groupUpdateStateKey struct{}

var (
	groupUpdateSlow    = durableworkflow.Activity[groupUpdateInput, string]("live325.slow")
	groupUpdateCleanup = durableworkflow.Activity[groupUpdateInput, string]("live325.cleanup")
	groupUpdateBump    = durableworkflow.Update[groupUpdateInput, int]("bump")
)

func groupUpdateActivity(wait int) func(workflow.Context) (string, error) {
	return func(ctx workflow.Context) (string, error) {
		return workflow.CallActivity(ctx, groupUpdateSlow, groupUpdateInput{ID: fmt.Sprint(wait), Wait: wait})
	}
}

func groupUpdateFailingActivity(wait int) func(workflow.Context) (string, error) {
	return func(ctx workflow.Context) (string, error) {
		return workflow.CallActivityWithOptions(ctx, groupUpdateSlow, groupUpdateInput{ID: "fail", Wait: wait},
			workflow.ActivityOptions{RetryPolicy: &workflow.ActivityRetryPolicy{MaxAttempts: 1}})
	}
}

func groupUpdateSleep(d time.Duration) func(workflow.Context) (string, error) {
	return func(ctx workflow.Context) (string, error) { return "t", workflow.Sleep(ctx, d) }
}

func groupUpdateFinish(ctx workflow.Context, s *groupUpdateState, got []string, err error) (string, error) {
	var cancelled *workflow.CancellationError
	if errors.As(err, &cancelled) {
		if _, cleanupErr := workflow.CallActivity(ctx, groupUpdateCleanup, groupUpdateInput{ID: "c"}); cleanupErr != nil {
			return "", cleanupErr
		}
		return fmt.Sprintf("cancelled n=%d", s.N), err
	}
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("n=%d %s", s.N, strings.Join(got, ",")), nil
}

func groupUpdateSelect(activityWait int, timer time.Duration, cancelLosers bool) func(workflow.Context, *groupUpdateState) (string, error) {
	return func(ctx workflow.Context, s *groupUpdateState) (string, error) {
		activity, err := workflow.PrepareActivity(groupUpdateSlow, groupUpdateInput{ID: "s", Wait: activityWait})
		if err != nil {
			return "", err
		}
		selection, err := workflow.Select(ctx, activity, workflow.PrepareTimer(timer))
		if err != nil {
			return groupUpdateFinish(ctx, s, nil, err)
		}
		if cancelLosers {
			if err := selection.CancelLosers(); err != nil {
				return "", err
			}
		}
		return fmt.Sprintf("n=%d idx=%d", s.N, selection.Index()), nil
	}
}

var groupUpdateWorkflows = map[string]func(workflow.Context, *groupUpdateState) (string, error){
	"par-activities": func(ctx workflow.Context, s *groupUpdateState) (string, error) {
		got, err := workflow.Parallel(ctx, groupUpdateActivity(4), groupUpdateActivity(4))
		return groupUpdateFinish(ctx, s, got, err)
	},
	// The first member completes before either update.
	"par-partial-two-updates": func(ctx workflow.Context, s *groupUpdateState) (string, error) {
		got, err := workflow.Parallel(ctx, groupUpdateActivity(0), groupUpdateActivity(6))
		return groupUpdateFinish(ctx, s, got, err)
	},
	"par-timers": func(ctx workflow.Context, s *groupUpdateState) (string, error) {
		got, err := workflow.Parallel(ctx, groupUpdateSleep(3*time.Second), groupUpdateSleep(5*time.Second))
		return groupUpdateFinish(ctx, s, got, err)
	},
	"par-failure": func(ctx workflow.Context, s *groupUpdateState) (string, error) {
		if _, err := workflow.Parallel(ctx, groupUpdateFailingActivity(3), groupUpdateActivity(8)); err == nil {
			return "", errors.New("the group did not fail")
		}
		return fmt.Sprintf("n=%d failed", s.N), nil
	},
	"select-activity-wins": groupUpdateSelect(4, time.Minute, true),
	"select-timer-wins":    groupUpdateSelect(30, 4*time.Second, true),
	"select-two-updates":   groupUpdateSelect(6, time.Minute, true),
	"par-update-then-cancel": func(ctx workflow.Context, s *groupUpdateState) (string, error) {
		got, err := workflow.Parallel(ctx, groupUpdateActivity(30), groupUpdateActivity(30))
		return groupUpdateFinish(ctx, s, got, err)
	},
	"select-update-then-cancel": groupUpdateSelect(30, time.Minute, false),
}

var groupUpdateTurnExports = []string{"par-partial-two-updates", "select-two-updates", "par-update-then-cancel", "par-timers"}

func groupUpdateRegistry(t *testing.T, workflows map[string]func(workflow.Context, *groupUpdateState) (string, error)) *Registry {
	t.Helper()
	var registry Registry
	for name, body := range workflows {
		ref := durableworkflow.Workflow[groupUpdateInput, string]("live325." + name)
		if err := RegisterWorkflow(&registry, ref, func(ctx workflow.Context, _ groupUpdateInput) (string, error) {
			s := &groupUpdateState{}
			return body(workflow.WithValue(ctx, groupUpdateStateKey{}, s), s)
		}); err != nil {
			t.Fatal(err)
		}
		if err := RegisterUpdate(&registry, ref, groupUpdateBump, func(ctx workflow.Context, input groupUpdateInput) (int, error) {
			s, ok := ctx.Value(groupUpdateStateKey{}).(*groupUpdateState)
			if !ok {
				return 0, errors.New("the update lost the workflow state")
			}
			s.N += input.Wait
			return s.N, nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	return &registry
}

func groupUpdateExport(t *testing.T, name string) []byte {
	t.Helper()
	export, err := os.ReadFile("testdata/native-3.57.0-group-update-" + name + "-export.json")
	if err != nil {
		t.Fatal(err)
	}
	return export
}

func TestNativeGroupUpdateExportsReplay(t *testing.T) {
	registry := groupUpdateRegistry(t, groupUpdateWorkflows)
	for name := range groupUpdateWorkflows {
		t.Run(name, func(t *testing.T) {
			if err := ReplayExport(t.Context(), registry, groupUpdateExport(t, name)); err != nil {
				t.Fatal(err)
			}
		})
	}
	for _, name := range groupUpdateTurnExports {
		t.Run(name+" with turns", func(t *testing.T) {
			if err := ReplayExport(t.Context(), registry, groupUpdateExport(t, name+"-turns")); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestGroupUpdateReplayRefusesAChangedWorkflow(t *testing.T) {
	changed := map[string]func(workflow.Context, *groupUpdateState) (string, error){
		// Sequential activities where the group was recorded.
		"par-activities": func(ctx workflow.Context, s *groupUpdateState) (string, error) {
			first, err := groupUpdateActivity(4)(ctx)
			if err != nil {
				return "", err
			}
			second, err := groupUpdateActivity(4)(ctx)
			return groupUpdateFinish(ctx, s, []string{first, second}, err)
		},
		// The update no longer changes the state the workflow returns.
		"par-partial-two-updates": func(ctx workflow.Context, _ *groupUpdateState) (string, error) {
			got, err := workflow.Parallel(ctx, groupUpdateActivity(0), groupUpdateActivity(6))
			return groupUpdateFinish(ctx, &groupUpdateState{}, got, err)
		},
	}
	registry := groupUpdateRegistry(t, changed)
	for name := range changed {
		if err := ReplayExport(t.Context(), registry, groupUpdateExport(t, name)); err == nil {
			t.Fatalf("%s: a changed workflow replayed the recorded group update", name)
		}
	}
}
