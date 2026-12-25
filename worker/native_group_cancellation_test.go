package worker

import (
	"context"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/payload"
	"go.durable-workflow.com/sdk/workflow"
)

// The workflows that recorded the Native 3.57.0 group cancellation exports
// in testdata (#285). Each case starts a group, and a client requests
// cooperative cancellation while it waits. See testdata/README.md.
type groupCancelInput struct {
	ID   string
	Wait int
}

var (
	groupCancelSlow    = durableworkflow.Activity[groupCancelInput, string]("live285.slow")
	groupCancelCleanup = durableworkflow.Activity[groupCancelInput, string]("live285.cleanup")
)

func groupCancelFinish(ctx workflow.Context, err error) (string, error) {
	var cancelled *workflow.CancellationError
	if errors.As(err, &cancelled) {
		if _, cleanupErr := workflow.CallActivity(ctx, groupCancelCleanup, groupCancelInput{ID: "c"}); cleanupErr != nil {
			return "", cleanupErr
		}
	}
	return "", err
}

func groupCancelActivity(wait int) func(workflow.Context) (string, error) {
	return func(ctx workflow.Context) (string, error) {
		return workflow.CallActivity(ctx, groupCancelSlow, groupCancelInput{Wait: wait})
	}
}

func groupCancelSleep(d time.Duration) func(workflow.Context) (string, error) {
	return func(ctx workflow.Context) (string, error) { return "", workflow.Sleep(ctx, d) }
}

func groupCancelSelect(wait int, then func(workflow.Context, workflow.Selection) (string, error)) func(workflow.Context, groupCancelInput) (string, error) {
	return func(ctx workflow.Context, _ groupCancelInput) (string, error) {
		activity, err := workflow.PrepareActivity(groupCancelSlow, groupCancelInput{Wait: wait})
		if err != nil {
			return "", err
		}
		selection, err := workflow.Select(ctx, activity, workflow.PrepareTimer(time.Minute))
		if err != nil {
			return groupCancelFinish(ctx, err)
		}
		return then(ctx, selection)
	}
}

var groupCancelWorkflows = map[string]func(workflow.Context, groupCancelInput) (string, error){
	"par-activities": func(ctx workflow.Context, _ groupCancelInput) (string, error) {
		_, err := workflow.Parallel(ctx, groupCancelActivity(30), groupCancelActivity(30))
		return groupCancelFinish(ctx, err)
	},
	"par-partial": func(ctx workflow.Context, _ groupCancelInput) (string, error) {
		_, err := workflow.Parallel(ctx, groupCancelActivity(0), groupCancelActivity(30))
		return groupCancelFinish(ctx, err)
	},
	"par-timers": func(ctx workflow.Context, _ groupCancelInput) (string, error) {
		_, err := workflow.Parallel(ctx, groupCancelSleep(time.Minute), groupCancelSleep(2*time.Minute))
		return groupCancelFinish(ctx, err)
	},
	"select": groupCancelSelect(30, func(workflow.Context, workflow.Selection) (string, error) {
		return "", errors.New("the selection was not cancelled")
	}),
	"before-group": func(ctx workflow.Context, _ groupCancelInput) (string, error) {
		_, err := workflow.Parallel(ctx, groupCancelActivity(30), groupCancelActivity(30))
		return groupCancelFinish(ctx, err)
	},
	"after-group": func(ctx workflow.Context, _ groupCancelInput) (string, error) {
		got, err := workflow.Parallel(ctx, groupCancelActivity(0), groupCancelActivity(0))
		if err != nil {
			return "", err
		}
		if err := workflow.Sleep(ctx, time.Minute); err != nil {
			return groupCancelFinish(ctx, err)
		}
		return strings.Join(got, ","), nil
	},
	"after-select": groupCancelSelect(0, func(ctx workflow.Context, selection workflow.Selection) (string, error) {
		if err := selection.CancelLosers(); err != nil {
			return "", err
		}
		if _, err := workflow.CallActivity(ctx, groupCancelSlow, groupCancelInput{Wait: 30}); err != nil {
			return groupCancelFinish(ctx, err)
		}
		return "done", nil
	}),
}

func groupCancelRegistry(t *testing.T, workflows map[string]func(workflow.Context, groupCancelInput) (string, error)) *Registry {
	t.Helper()
	var registry Registry
	for name, body := range workflows {
		if err := RegisterWorkflow(&registry, durableworkflow.Workflow[groupCancelInput, string]("live285."+name), body); err != nil {
			t.Fatal(err)
		}
	}
	return &registry
}

func groupCancelExport(t *testing.T, name string) []byte {
	t.Helper()
	export, err := os.ReadFile("testdata/native-3.57.0-group-cancellation-" + name + "-export.json")
	if err != nil {
		t.Fatal(err)
	}
	return export
}

func TestNativeGroupCancellationExportsReplay(t *testing.T) {
	registry := groupCancelRegistry(t, groupCancelWorkflows)
	for name := range groupCancelWorkflows {
		t.Run(name, func(t *testing.T) {
			if err := ReplayExport(t.Context(), registry, groupCancelExport(t, name)); err != nil {
				t.Fatal(err)
			}
		})
	}
	for _, name := range []string{"par-activities", "select"} {
		t.Run(name+" with turns", func(t *testing.T) {
			export, err := os.ReadFile("testdata/native-3.57.0-group-cancellation-" + name + "-turns-export.json")
			if err != nil {
				t.Fatal(err)
			}
			if err := ReplayExport(t.Context(), registry, export); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestGroupCancellationRefusesAChangedGroup(t *testing.T) {
	// Sequential activities where the group was recorded.
	sequential := map[string]func(workflow.Context, groupCancelInput) (string, error){
		"par-activities": func(ctx workflow.Context, _ groupCancelInput) (string, error) {
			if _, err := workflow.CallActivity(ctx, groupCancelSlow, groupCancelInput{Wait: 30}); err != nil {
				return groupCancelFinish(ctx, err)
			}
			_, err := workflow.CallActivity(ctx, groupCancelSlow, groupCancelInput{Wait: 30})
			return groupCancelFinish(ctx, err)
		},
		"before-group": func(ctx workflow.Context, _ groupCancelInput) (string, error) {
			_, err := workflow.Parallel(ctx, groupCancelActivity(30), groupCancelActivity(30), groupCancelActivity(30))
			return groupCancelFinish(ctx, err)
		},
	}
	registry := groupCancelRegistry(t, sequential)
	for name := range sequential {
		err := ReplayExport(t.Context(), registry, groupCancelExport(t, name))
		if err == nil {
			t.Fatalf("%s: a changed group replayed the recorded group cancellation", name)
		}
		t.Log(name, err)
	}
}

func TestGroupCancellationRefusesChangedHistory(t *testing.T) {
	registry := groupCancelRegistry(t, groupCancelWorkflows)
	payloadOf := func(events []map[string]any, kind string, nth int) map[string]any {
		for _, event := range events {
			if event["type"] == kind {
				if nth == 0 {
					return event["payload"].(map[string]any)
				}
				nth--
			}
		}
		t.Fatalf("no %s event", kind)
		return nil
	}
	for name, test := range map[string]struct {
		export string
		edit   func([]map[string]any)
	}{
		"a wider delivery": {"par-activities", func(events []map[string]any) {
			payloadOf(events, "CooperativeCancellationDelivered", 0)["sequence_span"] = 3
		}},
		"a delivery without its span": {"par-timers", func(events []map[string]any) {
			delete(payloadOf(events, "CooperativeCancellationDelivered", 0), "sequence_span")
		}},
		"a delivery at one member": {"select", func(events []map[string]any) {
			delivery := payloadOf(events, "CooperativeCancellationDelivered", 0)
			delivery["call_kind"] = "activity"
			delete(delivery, "sequence_span")
		}},
		"an activity stop under another command": {"par-activities", func(events []map[string]any) {
			for _, event := range events {
				if event["type"] == "ActivityCancelled" {
					event["workflow_command_id"] = "another-command"
					return
				}
			}
		}},
		"a timer stop under another command": {"par-timers", func(events []map[string]any) {
			for _, event := range events {
				if event["type"] == "TimerCancelled" {
					event["workflow_command_id"] = "another-command"
					return
				}
			}
		}},
		"a timer stop for another timer": {"par-timers", func(events []map[string]any) {
			payloadOf(events, "TimerCancelled", 1)["timer_id"] = "another-timer"
		}},
	} {
		t.Run(name, func(t *testing.T) {
			changed := editPortableEvents(t, groupCancelExport(t, test.export), test.edit)
			err := ReplayExport(t.Context(), registry, changed)
			if err == nil {
				t.Fatal("replay accepted the changed group cancellation")
			}
			t.Log(err)
		})
	}
}

// A live claim that observes a pending request while a group waits asks
// Native to deliver at the whole group.
func TestPendingCancellationTargetsTheOpenGroup(t *testing.T) {
	for name, want := range map[string]cancellationBoundary{
		"par-activities": {Operation: 1, Kind: "parallel", Span: 2},
		"par-partial":    {Operation: 1, Kind: "parallel", Span: 2},
		"par-timers":     {Operation: 1, Kind: "parallel", Span: 2},
		"select":         {Operation: 1, Kind: "parallel", Span: 2},
		"before-group":   {Operation: 1, Kind: "parallel", Span: 2},
		"after-group":    {Operation: 3, Kind: "timer"},
		"after-select":   {Operation: 3, Kind: "activity"},
	} {
		t.Run(name, func(t *testing.T) {
			bundle, _, err := decodeReplayExport(groupCancelExport(t, name), nil)
			if err != nil {
				t.Fatal(err)
			}
			var history []historyEvent
			for _, event := range bundle.Events {
				if event.Type == cancellationDeliveredEvent {
					break
				}
				event.Kind, event.TaskID = event.Type, event.WorkflowTaskID
				history = append(history, event.historyEvent)
			}
			// Native records each member stop with the delivery, so the
			// claim's history ends at the request.
			for history[len(history)-1].Kind != cancellationRequestedEvent {
				history = history[:len(history)-1]
			}
			cancel, err := readCancellationHistory(history, bundle.Workflow.RunID)
			if err != nil || cancel == nil {
				t.Fatalf("cancellation history = %v, %v", cancel, err)
			}
			declaration, err := groupCancelRegistry(t, groupCancelWorkflows).declaration()
			if err != nil {
				t.Fatal(err)
			}
			handler := declaration.WorkflowHandlers[bundle.Workflow.Type]
			reader := offlineRedriveLikeReader(t)
			input, err := reader.handlerArgument(t.Context(), payload.WorkflowInput, bundle.Payloads.Codec, bundle.Payloads.Arguments.Data, handler.unitInput)
			if err != nil {
				t.Fatal(err)
			}
			ctx, stop := context.WithTimeout(t.Context(), 5*time.Second)
			defer stop()
			result, abandoned := runWorkflowReplay(ctx, history, bundle.Workflow.StartedAt, input, handler,
				replayOptions{reader: reader, runID: bundle.Workflow.RunID, cancellation: cancel})
			if abandoned || result.err != nil || result.command != nil || len(result.prefix) != 0 ||
				result.cancellationIntent == nil || *result.cancellationIntent != want {
				t.Fatalf("replay = %+v, abandoned %v; want intent %+v", result, abandoned, want)
			}
		})
	}
}

func offlineRedriveLikeReader(t *testing.T) replayPayloadReader {
	t.Helper()
	reader, err := offlineReplayReader(nil)
	if err != nil {
		t.Fatal(err)
	}
	return reader
}

// A settled group waits on after a member has failed, so it still takes a
// cancellation (server#2252). Other groups have returned the failure.
func TestSettledGroupTakesACancellationAfterAFailure(t *testing.T) {
	registry := groupCancelRegistry(t, map[string]func(workflow.Context, groupCancelInput) (string, error){
		"par-partial": func(ctx workflow.Context, _ groupCancelInput) (string, error) {
			_, err := workflow.ParallelSettled(ctx, groupCancelActivity(0), groupCancelActivity(30))
			return groupCancelFinish(ctx, err)
		},
	})
	for policy, accepted := range map[string]bool{groupPolicySettle: true, groupPolicyPropagate: false} {
		history := editPortableEvents(t, groupCancelExport(t, "par-partial"), func(events []map[string]any) {
			failed := false
			for _, event := range events {
				member := event["payload"].(map[string]any)
				if member["parallel_group_id"] == nil {
					continue
				}
				member["parallel_group_policy"] = policy
				for _, frame := range member["parallel_group_path"].([]any) {
					frame.(map[string]any)["parallel_group_policy"] = policy
				}
				if event["type"] == "ActivityCompleted" && !failed {
					failed = true
					event["type"] = "ActivityFailed"
					member["failure_id"], member["exception_type"], member["message"] = "failure-1", "refused", "refused"
					member["exception"] = map[string]any{"type": "refused", "message": "refused"}
					delete(member, "result")
				}
			}
			if !failed {
				t.Fatal("no member to fail")
			}
		})
		if err := ReplayExport(t.Context(), registry, history); (err == nil) != accepted {
			t.Errorf("%s: replay = %v", policy, err)
		} else {
			t.Log(policy, err)
		}
	}
}
