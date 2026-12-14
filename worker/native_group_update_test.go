package worker

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/internal/historyexport"
	"go.durable-workflow.com/sdk/payload"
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

// A live claim for an update that arrives while a group waits replays every
// earlier update first, including one Native applied after a member had
// already resolved. It answers with the state those updates built.
func TestClaimedUpdateInsideAGroupSeesEarlierGroupUpdates(t *testing.T) {
	for _, name := range []string{"par-partial-two-updates", "select-two-updates"} {
		for _, export := range []string{name, name + "-turns"} {
			t.Run(export, func(t *testing.T) {
				bundle, _, err := decodeReplayExport(groupUpdateExport(t, export), nil)
				if err != nil {
					t.Fatal(err)
				}
				var claims []string
				for _, event := range bundle.Events {
					if event.Type == "UpdateAccepted" {
						var accepted acceptedWorkflowUpdate
						if err := json.Unmarshal(event.Payload, &accepted); err != nil {
							t.Fatal(err)
						}
						claims = append(claims, accepted.ID)
					}
				}
				if len(claims) != 2 {
					t.Fatalf("export has %d update admissions, want 2", len(claims))
				}
				// The claim's history ends at the second admission.
				var history []historyEvent
				for _, event := range bundle.Events {
					event.Kind, event.TaskID = event.Type, event.WorkflowTaskID
					history = append(history, event.historyEvent)
					if event.Kind == "UpdateAccepted" && strings.Contains(string(event.Payload), claims[1]) {
						break
					}
				}
				declaration, err := groupUpdateRegistry(t, groupUpdateWorkflows).declaration()
				if err != nil {
					t.Fatal(err)
				}
				handler := declaration.WorkflowHandlers[bundle.Workflow.Type]
				reader := offlineRedriveLikeReader(t)
				input, err := reader.handlerArgument(t.Context(), payload.WorkflowInput, bundle.Payloads.Codec, bundle.Payloads.Arguments.Data, handler.unitInput)
				if err != nil {
					t.Fatal(err)
				}
				result, abandoned := runWorkflowReplay(t.Context(), history, bundle.Workflow.StartedAt, input, handler, replayOptions{
					reader: reader, runID: bundle.Workflow.RunID, updateID: claims[1], timerSelection: true,
					updateHandlers: declaration.UpdateHandlers[bundle.Workflow.Type],
				})
				if abandoned || result.err != nil || result.command == nil || result.command.Type != "complete_update" ||
					result.command.UpdateID != claims[1] {
					t.Fatalf("claimed update = %+v, abandoned %v", result, abandoned)
				}
				var got int
				if err := decodeTestResult(result.command.Result.Blob, &got); err != nil || got != 2 {
					t.Fatalf("claimed update result = %d, %v; want 2", got, err)
				}
			})
		}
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

func TestGroupUpdateReplayRefusesChangedHistory(t *testing.T) {
	registry := groupUpdateRegistry(t, groupUpdateWorkflows)
	for name, test := range map[string]struct {
		export string
		edit   func(*testing.T, map[string]any)
	}{
		// Move the update's application after the group's last member
		// resolution. No open wait then owns it.
		"an update applied after the group closed": {"par-activities", func(t *testing.T, body map[string]any) {
			events := body["history_events"].([]any)
			var updates, rest []any
			for _, raw := range events {
				switch raw.(map[string]any)["type"] {
				case "UpdateApplied", "UpdateCompleted", "MessageCursorAdvanced":
					updates = append(updates, raw)
				default:
					rest = append(rest, raw)
				}
			}
			last := slices.IndexFunc(rest, func(raw any) bool { return raw.(map[string]any)["type"] == "WorkflowCompleted" })
			reordered := slices.Concat(rest[:last], updates, rest[last:])
			for index, raw := range reordered {
				raw.(map[string]any)["sequence"] = index + 1
			}
			body["history_events"] = reordered
		}},
		// Native records the update's input application on a turn. Without
		// it, the group cannot own the update.
		"a group update without its turn application": {"par-partial-two-updates-turns", func(t *testing.T, body map[string]any) {
			inputs := body["workflow_task_turn_inputs"].([]any)
			if len(inputs) == 0 {
				t.Fatal("export has no turn inputs")
			}
			body["workflow_task_turn_inputs"] = inputs[1:]
		}},
	} {
		t.Run(name, func(t *testing.T) {
			changed := editPortableBody(t, groupUpdateExport(t, test.export), func(body map[string]any) { test.edit(t, body) })
			err := ReplayExport(t.Context(), registry, changed)
			if err == nil {
				t.Fatal("replay accepted the changed group update history")
			}
			t.Log(err)
		})
	}
}

func TestBindGroupUpdatesRequiresOrderedLaterTurns(t *testing.T) {
	first := replayStep{updates: []*workflowUpdateOutcome{{appliedAt: 8}, {appliedAt: 12}}}
	for name, test := range map[string]struct {
		applications map[int]int
		want         int
	}{
		"each on a later turn":        {map[int]int{8: 2, 12: 3}, 3},
		"no application":              {map[int]int{8: 2}, -1},
		"applied on the group's turn": {map[int]int{8: 1, 12: 3}, -1},
		"applied out of order":        {map[int]int{8: 3, 12: 2}, -1},
		"two on one later turn":       {map[int]int{8: 2, 12: 2, 20: 4}, 2},
	} {
		t.Run(name, func(t *testing.T) {
			turn, err := bindGroupUpdates(first, test.applications, 1)
			if test.want < 0 {
				if err == nil {
					t.Fatalf("bound updates to turn %d", turn)
				}
				return
			}
			if err != nil || turn != test.want {
				t.Fatalf("bound updates to turn %d, %v; want %d", turn, err, test.want)
			}
			if _, left := test.applications[8]; left {
				t.Fatal("the update application was not consumed")
			}
		})
	}
}

// Condition groups keep their restriction: an update can change what a
// sibling predicate reads, and Native has no group re-evaluation for it.
func TestParallelConditionGroupsStillRefuseUpdateHandlers(t *testing.T) {
	wf := bindHandler(RegistrationSite{}, func(ctx workflow.Context, _ durableworkflow.Unit) ([]bool, error) {
		branch := func(branch workflow.Context) (bool, error) {
			return workflow.AwaitCondition(branch, workflow.ConditionOptions{Key: "ready", Revision: "fixture", Timeout: time.Minute}, func() bool { return false })
		}
		return workflow.Parallel(ctx, branch, branch)
	})
	update := bindHandler(RegistrationSite{}, func(workflow.Context, durableworkflow.Unit) (durableworkflow.Unit, error) {
		return durableworkflow.Unit{}, nil
	})
	history := []historyEvent{{Sequence: 1, Kind: "StartAccepted"}, {Sequence: 2, Kind: "WorkflowStarted"}}
	input, err := avro.Marshal(durableworkflow.Unit{})
	if err != nil {
		t.Fatal(err)
	}
	result, abandoned := runWorkflowReplay(t.Context(), history, time.Now(), input, wf, replayOptions{
		anchorConditions: true, updateHandlers: map[string]registeredHandler[workflow.Context]{"bump": update},
	})
	if abandoned || result.err == nil || !strings.Contains(result.err.Error(), "parallel condition groups require a workflow without update handlers") {
		t.Fatalf("condition group with update handlers = %v, %+v", result.err, result)
	}
}

// editPortableBody changes the replay body of a Native export and seals it
// again so replay reaches the history checks.
func editPortableBody(t *testing.T, export []byte, edit func(map[string]any)) []byte {
	t.Helper()
	decoded, err := historyexport.Decode(export)
	if err != nil {
		t.Fatal(err)
	}
	bundle := decoded.(map[string]any)
	edit(bundle["replay_body"].(map[string]any))
	integrity := bundle["integrity"].(map[string]any)
	delete(bundle, "integrity")
	canonical, err := historyexport.EncodeCanonical(bundle)
	if err != nil {
		t.Fatal(err)
	}
	checksum := sha256.Sum256(canonical)
	integrity["checksum"] = hex.EncodeToString(checksum[:])
	bundle["integrity"] = integrity
	changed, err := json.Marshal(bundle)
	if err != nil {
		t.Fatal(err)
	}
	return changed
}
