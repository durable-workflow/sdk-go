package worker

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/workflow"
)

type parallelPolicyMode struct {
	Text string `json:"text"`
}

// parallelPolicyRegistry registers the workflow that recorded the Native
// parallel policy exports (workflowtest's parallel failure policy test),
// with change replacing each explicit policy.
func parallelPolicyRegistry(t *testing.T, change workflow.ParallelFailurePolicy) *Registry {
	t.Helper()
	const queue = "fixture.dev-server-parallel-policy"
	work := dw.Activity[parallelPolicyMode, string](queue + ".work")
	call := func(text string) func(workflow.Context) (string, error) {
		return func(ctx workflow.Context) (string, error) {
			return workflow.CallActivity(ctx, work, parallelPolicyMode{Text: text})
		}
	}
	sleep := func(duration time.Duration) func(workflow.Context) (string, error) {
		return func(ctx workflow.Context) (string, error) { return "slept", workflow.Sleep(ctx, duration) }
	}
	policy := func(recorded workflow.ParallelFailurePolicy) workflow.ParallelOptions {
		if change != "" {
			recorded = change
		}
		return workflow.ParallelOptions{FailurePolicy: recorded}
	}
	describe := func(outcomes []workflow.ParallelOutcome[string]) string {
		var parts []string
		for _, outcome := range outcomes {
			if outcome.Err != nil {
				parts = append(parts, "failed")
			} else {
				parts = append(parts, outcome.Value)
			}
		}
		return strings.Join(parts, ",")
	}
	var registry Registry
	if err := RegisterWorkflow(&registry, dw.Workflow[parallelPolicyMode, string](queue), func(ctx workflow.Context, mode parallelPolicyMode) (string, error) {
		switch mode.Text {
		case "legacy-mixed":
			_, err := workflow.Parallel(ctx, call("fail"), sleep(time.Hour))
			var failed *dw.ActivityError
			if !errors.As(err, &failed) {
				return "", fmt.Errorf("legacy group returned %v", err)
			}
			return "first failure", nil
		case "propagate":
			results, err := workflow.ParallelWithOptions(ctx, policy(workflow.ParallelPropagate), call("ok"), call("ok"))
			return strings.Join(results, ","), err
		case "cancel":
			_, err := workflow.ParallelWithOptions(ctx, policy(workflow.ParallelCancelRemaining), call("slow"), call("fail"), sleep(time.Hour))
			var failed *dw.ActivityError
			if !errors.As(err, &failed) {
				return "", fmt.Errorf("cancel_remaining returned %v", err)
			}
			return "first failure", nil
		case "settle":
			branches := []func(workflow.Context) (string, error){call("fail"), sleep(2 * time.Second), call("ok"),
				func(ctx workflow.Context) (string, error) {
					results, err := workflow.Parallel(ctx, call("ok"), call("fail"))
					return strings.Join(results, ","), err
				}}
			if change != "" {
				_, err := workflow.ParallelWithOptions(ctx, policy(""), branches...)
				return "", err
			}
			outcomes, err := workflow.ParallelSettled(ctx, branches...)
			return describe(outcomes), err
		case "settle-futures":
			failing, err := workflow.PrepareActivity(work, parallelPolicyMode{Text: "fail"})
			if err != nil {
				return "", err
			}
			passing, err := workflow.PrepareActivity(work, parallelPolicyMode{Text: "ok"})
			if err != nil {
				return "", err
			}
			if change != "" {
				_, err := workflow.AllWithOptions(ctx, policy(""), failing, passing, failing)
				return "", err
			}
			outcomes, err := workflow.AllSettled(ctx, failing, passing, failing)
			if err != nil {
				return "", err
			}
			if _, again := failing.Get(ctx); again == nil {
				return "", errors.New("a settled future lost its failure")
			}
			return describe(outcomes), nil
		}
		return "", errors.New("unknown mode")
	}); err != nil {
		t.Fatal(err)
	}
	return &registry
}

// Native 3.71.0 exports of groups under each failure policy replay. The
// recorded policy applies when the workflow changes what a failure does to
// the other members. A group that waits for all its members is another call.
func TestReplayPublishedNativeParallelPolicies(t *testing.T) {
	for _, name := range []string{"propagate", "cancel", "settle", "settle-futures"} {
		for _, suffix := range []string{"", "-turns"} {
			t.Run(name+suffix, func(t *testing.T) {
				export, err := os.ReadFile("testdata/native-3.71.0-parallel-policy-" + name + suffix + "-export.json")
				if err != nil {
					t.Fatal(err)
				}
				if err := ReplayExport(t.Context(), parallelPolicyRegistry(t, ""), export); err != nil {
					t.Fatalf("replay: %v", err)
				}
				changed := map[string]workflow.ParallelFailurePolicy{
					"propagate": workflow.ParallelCancelRemaining, "cancel": workflow.ParallelPropagate,
					"settle": workflow.ParallelPropagate, "settle-futures": workflow.ParallelCancelRemaining,
				}[name]
				err = ReplayExport(t.Context(), parallelPolicyRegistry(t, changed), export)
				if !strings.HasPrefix(name, "settle") {
					if err != nil {
						t.Fatalf("replay with policy %s: %v", changed, err)
					}
					return
				}
				var mismatch *ShapeMismatch
				if !errors.As(err, &mismatch) ||
					!strings.HasPrefix(mismatch.Reason, "parallel_") {
					t.Fatalf("replay with policy %s = %v", changed, err)
				}
			})
		}
	}
}

// A cancel_remaining export records the sibling cancellations after the
// first failure, and replay checks that they name it.
func TestReplayChecksParallelGroupCancellations(t *testing.T) {
	export, err := os.ReadFile("testdata/native-3.71.0-parallel-policy-cancel-export.json")
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Count(export, []byte(`"failed_member_index":1`)) != 2 {
		t.Fatal("fixture lacks the activity and timer cancellations")
	}
	for name, edit := range map[string][2]string{
		"another member": {`"failed_member_index":1`, `"failed_member_index":2`},
		"another policy": {`"policy":"cancel_remaining","failure_event_sequence"`, `"policy":"settle","failure_event_sequence"`},
		"another schema": {`durable-workflow.parallel-group-cancellation/v1`, `durable-workflow.parallel-group-cancellation/v2`},
	} {
		t.Run(name, func(t *testing.T) {
			edited := bytes.Replace(export, []byte(edit[0]), []byte(edit[1]), 1)
			if bytes.Equal(edited, export) {
				t.Fatal("edit did not apply")
			}
			if err := ReplayExport(t.Context(), parallelPolicyRegistry(t, ""), edited); err == nil ||
				!strings.Contains(err.Error(), "parallel group cancellation") {
				t.Fatalf("replay = %v", err)
			}
		})
	}
}

// A mixed group that returns its first failure resumes at the next history
// cut with workflow task turns, and the timer the Server cancels when the
// run closes replays. v1.19.0 waited forever with turns and refused the
// export's TimerCancelled.
func TestReplayPublishedNativeMixedGroupFailure(t *testing.T) {
	for _, suffix := range []string{"", "-turns"} {
		export, err := os.ReadFile("testdata/native-3.71.0-parallel-mixed-failure" + suffix + "-export.json")
		if err != nil {
			t.Fatal(err)
		}
		if err := ReplayExport(t.Context(), parallelPolicyRegistry(t, ""), export); err != nil {
			t.Fatalf("replay%s: %v", suffix, err)
		}
	}
}

func TestParallelPolicyCommands(t *testing.T) {
	input, err := avro.Marshal(parallelPolicyMode{Text: "x"})
	if err != nil {
		t.Fatal(err)
	}
	history := []historyEvent{{Sequence: 1, Kind: "StartAccepted"}, {Sequence: 2, Kind: "WorkflowStarted"}}
	start := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	work := dw.Activity[parallelPolicyMode, string]("fixture.work")
	call := func(ctx workflow.Context) (string, error) {
		return workflow.CallActivity(ctx, work, parallelPolicyMode{Text: "x"})
	}
	all := []string{groupPolicyPropagate, groupPolicyCancelRemaining, groupPolicySettle}
	for name, test := range map[string]struct {
		run      func(workflow.Context) error
		policies []string
		want     string
		refused  string
	}{
		"cancel_remaining": {
			run: func(ctx workflow.Context) error {
				_, err := workflow.ParallelWithOptions(ctx, workflow.ParallelOptions{FailurePolicy: workflow.ParallelCancelRemaining}, call, call)
				return err
			},
			policies: all, want: groupPolicyCancelRemaining,
		},
		"settle with a nested group": {
			run: func(ctx workflow.Context) error {
				_, err := workflow.ParallelSettled(ctx, call, func(ctx workflow.Context) (string, error) {
					_, err := workflow.Parallel(ctx, call, call)
					return "", err
				})
				return err
			},
			policies: all, want: groupPolicySettle,
		},
		"not registered": {
			run: func(ctx workflow.Context) error {
				_, err := workflow.ParallelWithOptions(ctx, workflow.ParallelOptions{FailurePolicy: workflow.ParallelCancelRemaining}, call, call)
				return err
			},
			policies: []string{groupPolicySettle}, refused: "parallel_group_policy_unavailable",
		},
		"a nested policy": {
			run: func(ctx workflow.Context) error {
				_, err := workflow.ParallelSettled(ctx, call, func(ctx workflow.Context) (string, error) {
					_, err := workflow.ParallelWithOptions(ctx, workflow.ParallelOptions{FailurePolicy: workflow.ParallelPropagate}, call, call)
					return "", err
				})
				return err
			},
			policies: all, refused: "outermost group's failure policy",
		},
		"settle without outcomes": {
			run: func(ctx workflow.Context) error {
				_, err := workflow.ParallelWithOptions(ctx, workflow.ParallelOptions{FailurePolicy: workflow.ParallelSettle}, call)
				return err
			},
			policies: all, refused: "ParallelSettled",
		},
		"an unknown policy": {
			run: func(ctx workflow.Context) error {
				_, err := workflow.ParallelWithOptions(ctx, workflow.ParallelOptions{FailurePolicy: "first"}, call)
				return err
			},
			policies: all, refused: "invalid parallel failure policy",
		},
		"conditions": {
			run: func(ctx workflow.Context) error {
				wait := func(ctx workflow.Context) (bool, error) {
					return workflow.AwaitCondition(ctx, workflow.ConditionOptions{Key: "ready", Revision: "fixture", Timeout: time.Minute}, func() bool { return false })
				}
				_, err := workflow.ParallelSettled(ctx, wait, wait)
				return err
			},
			policies: all, refused: "condition groups take no failure policy",
		},
	} {
		t.Run(name, func(t *testing.T) {
			handler := bindHandler(RegistrationSite{}, func(ctx workflow.Context, _ parallelPolicyMode) (string, error) {
				return "", test.run(ctx)
			})
			result, _ := runWorkflowReplay(t.Context(), history, start, input, handler, replayOptions{groupPolicies: test.policies})
			if test.refused != "" {
				if result.err == nil || !strings.Contains(result.err.Error(), test.refused) || len(result.prefix) != 0 {
					t.Fatalf("result = %v, %d commands, want refusal %q", result.err, len(result.prefix), test.refused)
				}
				return
			}
			if result.err != nil || len(result.prefix) < 2 {
				t.Fatalf("result = %+v", result)
			}
			for _, command := range result.prefix {
				wire, err := json.Marshal(command)
				if err != nil {
					t.Fatal(err)
				}
				var shape struct {
					Policy string `json:"parallel_group_policy"`
					Path   []struct {
						Policy string `json:"parallel_group_policy"`
					} `json:"parallel_group_path"`
				}
				if err := json.Unmarshal(wire, &shape); err != nil || shape.Policy != test.want || len(shape.Path) == 0 {
					t.Fatalf("command %s", wire)
				}
				for _, frame := range shape.Path {
					if frame.Policy != test.want {
						t.Fatalf("command frame %s", wire)
					}
				}
			}
		})
	}
}

// A workflow worker registers the policies the Server advertises, with a
// manifest entry of exactly supported, version and policies.
func TestWorkflowWorkerRegistersParallelGroupPolicies(t *testing.T) {
	for name, test := range map[string]struct {
		advertised string
		want       []string
	}{
		"all":             {`{"supported":true,"version":1,"policies":["settle","propagate","cancel_remaining"]}`, []string{"propagate", "cancel_remaining", "settle"}},
		"some":            {`{"supported":true,"version":1,"policies":["settle","first"]}`, []string{"settle"}},
		"another version": {`{"supported":true,"version":2,"policies":["settle"]}`, nil},
		"not advertised":  {`null`, nil},
	} {
		t.Run(name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/api/cluster/info":
					_, _ = io.WriteString(w, `{"worker_protocol":{"version":"1.20","server_capabilities":{
						"worker_deregistration_fencing":{"supported":true},"parallel_group_policies":`+test.advertised+`}}}`)
				case "/api/worker/register":
					var request struct {
						Capabilities []string                   `json:"capabilities"`
						Manifest     map[string]json.RawMessage `json:"capability_manifest"`
					}
					if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
						t.Error(err)
					}
					entry, declared := request.Manifest[groupPoliciesCapability]
					if slices.Contains(request.Capabilities, groupPoliciesCapability) != (test.want != nil) || declared != (test.want != nil) {
						t.Errorf("registration offered %v with %s", request.Capabilities, entry)
					}
					if declared {
						want, _ := json.Marshal(map[string]any{"supported": true, "version": 1, "policies": test.want})
						var got, expected any
						_ = json.Unmarshal(entry, &got)
						_ = json.Unmarshal(want, &expected)
						if fmt.Sprint(got) != fmt.Sprint(expected) {
							t.Errorf("manifest entry %s", entry)
						}
					}
					w.WriteHeader(http.StatusCreated)
					_ = json.NewEncoder(w).Encode(workerReceipt())
				default:
					t.Errorf("unexpected request %s", r.URL.Path)
					w.WriteHeader(http.StatusNotFound)
				}
			}))
			defer server.Close()
			var registry Registry
			if err := RegisterWorkflow(&registry, dw.Workflow[parallelPolicyMode, string]("fixture.flow"),
				func(workflow.Context, parallelPolicyMode) (string, error) { return "", nil }); err != nil {
				t.Fatal(err)
			}
			registration, err := Register(t.Context(), &registry, Config{Endpoint: server.URL, WorkerID: "fixture-worker", TaskQueue: "queue"})
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(registration.groupPolicies, test.want) {
				t.Fatalf("group policies = %v", registration.groupPolicies)
			}
		})
	}
}
