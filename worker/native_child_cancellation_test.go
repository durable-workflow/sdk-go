package worker

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/client"
	"go.durable-workflow.com/sdk/workflow"
)

// A parent waits for children together with other work, and the run, a scope or the group's first failure cancels them
// (durable-workflow/.github#1002).

type kidsInput struct {
	Case string
	Pol  string
	Wait int
}

var (
	kidsWorkflow = dw.Workflow[kidsInput, string]("kids1002.parent")
	kidsChild    = dw.Workflow[kidsInput, string]("kids1002.child")
	kidsEcho     = dw.Activity[kidsInput, string]("kids1002.echo")
	kidsStop     = dw.Update[kidsInput, string]("stop")
)

// kidsCases have the number of children that are open when they are cancelled.
var kidsCases = map[string]int{
	"group":      2, // two children, and the run is cancelled
	"mixed":      1, // a child, a timer and an activity that has ended
	"one-ended":  1, // two children, and the first one has ended
	"nested":     2, // a child in a group in the group
	"remaining":  2, // three children, the first one fails, and the group cancels the others
	"race":       1, // a child and a timer, and the run is cancelled
	"race-group": 2, // two children in a group against a timer
	"race-lost":  1, // the timer won, and then the run is cancelled at another step
	"race-late":  1, // the same, and an abandoned child ends by itself during the cleanup
	"scope":      1, // a child in a scope that an update cancels
	"scope-run":  1, // the same, and the run is cancelled before the worker knows
}

func kidsParent(ctx workflow.Context, in kidsInput) (string, error) {
	options := workflow.ChildWorkflowOptions{CancellationPolicy: workflow.ChildCancellationPolicy(in.Pol)}
	child := func(wait int) func(workflow.Context) (string, error) {
		return func(ctx workflow.Context) (string, error) {
			return workflow.CallChildWorkflowWithOptions(ctx, kidsChild, kidsInput{Wait: wait}, options)
		}
	}
	echo := func(name string) func(workflow.Context) (string, error) {
		return func(ctx workflow.Context) (string, error) {
			return workflow.CallActivity(ctx, kidsEcho, kidsInput{Case: name})
		}
	}
	sleep := func(ctx workflow.Context) (string, error) { return "", workflow.Sleep(ctx, time.Minute) }
	var err error
	switch in.Case {
	case "group":
		_, err = workflow.Parallel(ctx, child(60), child(60))
	case "mixed":
		_, err = workflow.Parallel(ctx, echo("first"), child(60), sleep)
	case "one-ended":
		_, err = workflow.Parallel(ctx, child(0), child(60))
	case "nested":
		_, err = workflow.Parallel(ctx, child(60), func(ctx workflow.Context) (string, error) {
			_, err := workflow.Parallel(ctx, child(60), sleep)
			return "", err
		})
	case "remaining":
		_, err = workflow.ParallelWithOptions(ctx, workflow.ParallelOptions{FailurePolicy: workflow.ParallelCancelRemaining}, child(-1), child(60), child(60))
	case "race", "race-lost", "race-late":
		length := map[string]time.Duration{"race": time.Minute, "race-late": time.Minute, "race-lost": time.Second}[in.Case]
		wait := map[string]int{"race": 60, "race-late": 2, "race-lost": 60}[in.Case]
		prepared, failed := workflow.PrepareChildWorkflowWithOptions(kidsChild, kidsInput{Wait: wait}, options)
		if failed != nil {
			return "", failed
		}
		if _, err = workflow.Select(ctx, prepared, workflow.PrepareTimer(length)); err == nil {
			_, err = sleep(ctx)
		}
	case "race-group":
		var children []*workflow.Future[string]
		for range 2 {
			prepared, failed := workflow.PrepareChildWorkflowWithOptions(kidsChild, kidsInput{Wait: 60}, options)
			if failed != nil {
				return "", failed
			}
			children = append(children, prepared)
		}
		group, failed := workflow.PrepareChildGroup(children...)
		if failed != nil {
			return "", failed
		}
		_, err = workflow.Select(ctx, group, workflow.PrepareTimer(time.Minute))
	case "scope", "scope-run":
		err = workflow.WithCancellationScope(ctx, workflow.CancellationScopeOptions{}, func(ctx workflow.Context, _ *workflow.CancellationScope) error {
			_, err := child(60)(ctx)
			return err
		})
	}
	var cancelled *workflow.CancellationError
	var failed *dw.ChildWorkflowError
	if !errors.As(err, &cancelled) && !errors.As(err, &failed) {
		return "", errors.Join(errors.New("the children were not cancelled"), err)
	}
	if in.Case == "race-late" {
		err = errors.Join(err, workflow.Sleep(ctx, 3*time.Second))
	}
	// The cleanup, or the next step.
	if _, next := echo("after")(ctx); next != nil {
		return "", errors.Join(next, err)
	}
	if in.Case == "remaining" || in.Case == "scope" {
		return "went on", nil
	}
	return "", err
}

func kidsRegistry(t *testing.T) *Registry {
	t.Helper()
	var registry Registry
	for _, err := range []error{
		RegisterWorkflow(&registry, kidsWorkflow, kidsParent),
		RegisterWorkflow(&registry, kidsChild, func(ctx workflow.Context, in kidsInput) (string, error) {
			if in.Wait < 0 {
				return "", errors.Join(workflow.Sleep(ctx, time.Second), &dw.ApplicationError{Type: "sold.out", Message: "sold out", NonRetryable: true})
			}
			if in.Wait > 0 {
				return "", workflow.Sleep(ctx, time.Duration(in.Wait)*time.Second)
			}
			return "done", nil
		}),
		RegisterActivity(&registry, kidsEcho, func(_ context.Context, in kidsInput) (string, error) { return in.Case, nil }),
		RegisterUpdate(&registry, kidsWorkflow, kidsStop, func(ctx workflow.Context, _ kidsInput) (string, error) {
			return "requested", workflow.CurrentCancellationScope(ctx).Cancel(ctx, workflow.ScopeCancelOptions{Reason: "stop"})
		}),
	} {
		if err != nil {
			t.Fatal(err)
		}
	}
	return &registry
}

// kidsPolicies are the policies of a recording's name. An empty one leaves it to the SDK.
var kidsPolicies = map[string]string{"default": "", "cancel": "try_cancel", "abandon": "abandon"}

func kidsStories(add func(name string, start, drive func(*recording), ends string)) {
	for name, open := range kidsCases {
		for label, policy := range kidsPolicies {
			ends := "WorkflowCancelled"
			if name == "remaining" || name == "scope" {
				ends = "WorkflowCompleted"
			}
			add("kids-"+name+"-"+label, recordStart(kidsWorkflow, kidsInput{Case: name, Pol: policy}), func(r *recording) {
				cancelRun := func(r *recording) {
					if _, err := r.handle.Cancel(r.ctx, client.CancelOptions{Reason: "stop"}); err != nil {
						r.t.Fatal(err)
					}
				}
				stop := func(r *recording) { recordUpdate(r, kidsStop, kidsInput{}) }
				switch name {
				case "scope", "scope-run":
					r.until("ChildRunStarted")
					if name == "scope" {
						stop(r)
					} else {
						inWindow("/cancellation-scopes/prepare", stop, cancelRun)(r)
					}
				case "remaining":
				default:
					r.until("ChildRunStarted", map[string]int{"group": 2, "one-ended": 2, "nested": 2, "race-group": 2}[name]+map[string]int{"mixed": 1, "race": 1, "race-late": 1, "race-lost": 1}[name])
					if after := map[string]string{"mixed": "ActivityCompleted", "one-ended": "ChildRunCompleted", "race-lost": "TimerFired"}[name]; after != "" {
						r.until(after)
					}
					time.Sleep(300 * time.Millisecond) // The parent has handled it.
					cancelRun(r)
				}
				r.until(ends)
				want := "cancelled"
				if policy == "abandon" || name == "race-lost" {
					want = "waiting"
				}
				if policy == "abandon" && name == "race-late" {
					want = "completed"
				}
				kidsEnd(r, want, open)
			}, ends)
		}
	}
}

// kidsEnd checks how many of the run's children have the status, and ends the rest.
func kidsEnd(r *recording, want string, count int) {
	r.t.Helper()
	var found []string
	for deadline := time.Now().Add(20 * time.Second); time.Now().Before(deadline); time.Sleep(100 * time.Millisecond) {
		found = nil
		for _, event := range exportEvents(r.t, r.export()) {
			if event["type"] != "ChildRunStarted" {
				continue
			}
			handle, err := client.SelectWorkflow[json.RawMessage](r.ctx, r.sdk, event["payload"].(map[string]any)["child_workflow_instance_id"].(string))
			if err != nil {
				r.t.Fatal(err)
			}
			shown, err := handle.Describe(r.ctx)
			if err != nil {
				r.t.Fatal(err)
			}
			found = append(found, string(shown.Status))
		}
		if len(slices.DeleteFunc(slices.Clone(found), func(status string) bool { return status != want })) == count {
			return
		}
	}
	r.t.Fatalf("%d children should be %s: %s", count, want, strings.Join(found, ", "))
}

func TestRecordedChildCancellationsReplay(t *testing.T) {
	registry := kidsRegistry(t)
	kidsStories(func(name string, _, _ func(*recording), ends string) {
		t.Run(name, func(t *testing.T) {
			export := recordedExport(t, name)
			if kinds := exportKinds(t, export); !slices.Contains(kinds, ends) {
				t.Fatalf("the recording has no %s: %v", ends, kinds)
			}
			if err := ReplayExport(t.Context(), registry, export); err != nil {
				t.Fatal(err)
			}
		})
	})
}

func TestChildCancellationsRefuseChangedHistory(t *testing.T) {
	registry := kidsRegistry(t)
	for name, test := range map[string]struct {
		recording string
		edit      func(stop map[string]any, event map[string]any)
	}{
		"another request":    {"kids-group-cancel", func(stop, _ map[string]any) { stop["parent_request_id"] = "another" }},
		"another command":    {"kids-group-cancel", func(_, event map[string]any) { event["workflow_command_id"] = "another" }},
		"another child":      {"kids-group-cancel", func(stop, _ map[string]any) { stop["child_workflow_run_id"] = "another" }},
		"another policy":     {"kids-group-cancel", func(stop, _ map[string]any) { stop["policy"] = "wait_cancellation_completed" }},
		"a step of no group": {"kids-group-cancel", func(stop, _ map[string]any) { stop["sequence"] = 3 }},
		"another first failure": {"kids-remaining-cancel", func(stop, _ map[string]any) {
			stop["parallel_group_cancellation"].(map[string]any)["failed_member_index"] = 1
		}},
		"another sibling": {"kids-remaining-cancel", func(stop, _ map[string]any) { stop["child_workflow_run_id"] = "another" }},
	} {
		t.Run(name, func(t *testing.T) {
			changed := editScopeExport(t, recordedExport(t, test.recording), func(bundle map[string]any) {
				for _, raw := range bundle["history_events"].([]any) {
					if event := raw.(map[string]any); event["type"] == "ChildCancellationRequested" {
						test.edit(event["payload"].(map[string]any), event)
						return
					}
				}
				t.Fatal("the recording has no cancelled child")
			})
			err := ReplayExport(t.Context(), registry, changed)
			if err == nil {
				t.Fatal("replay accepted the changed cancellation")
			}
			t.Log(err)
		})
	}
}

// A group and a race refuse to wait for a child's cleanup, and say what to use.
func TestGroupedChildRefusesToWaitForItsCleanup(t *testing.T) {
	for _, name := range []string{"group", "race", "race-group"} {
		_, err := RunWorkflowInProcess(t.Context(), kidsRegistry(t), kidsWorkflow, kidsInput{Case: name, Pol: "wait_cancellation_completed"},
			time.Unix(0, 0), InProcessNeverFinishes(kidsChild))
		if err == nil || !strings.Contains(err.Error(), "use ChildCancellationTryCancel or ChildCancellationAbandon there") {
			t.Errorf("%s: %v", name, err)
		}
	}
}
