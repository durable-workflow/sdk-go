package worker

import (
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	durableworkflow "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/workflow"
)

// testdata/shared/patched-cases.json is the copy of the cases that every SDK
// runs, conformance/versioning/patched-cases.json in durable-workflow/.github.
type patchedCase struct {
	Name     string            `json:"name"`
	History  []json.RawMessage `json:"history"`
	Workflow []struct {
		Patched        string `json:"patched"`
		DeprecatePatch string `json:"deprecate_patch"`
		Timer          int64  `json:"timer"`
	} `json:"workflow"`
	Decisions []bool           `json:"decisions"`
	Commands  []map[string]any `json:"commands"`
}

func readPatchedCases(t *testing.T) []patchedCase {
	t.Helper()
	data, err := os.ReadFile("testdata/shared/patched-cases.json")
	if err != nil {
		t.Fatal(err)
	}
	var shared struct {
		Cases []patchedCase `json:"cases"`
	}
	if err := json.Unmarshal(data, &shared); err != nil {
		t.Fatal(err)
	}
	if len(shared.Cases) == 0 {
		t.Fatal("no shared cases")
	}
	return shared.Cases
}

func (test patchedCase) history(t *testing.T) []historyEvent {
	t.Helper()
	var events []historyEvent
	for index, encoded := range test.History {
		var event struct {
			Type    string          `json:"type"`
			At      time.Time       `json:"recorded_at"`
			Payload json.RawMessage `json:"payload"`
		}
		if err := json.Unmarshal(encoded, &event); err != nil {
			t.Fatal(err)
		}
		events = append(events, historyEvent{Sequence: index + 1, Kind: event.Type, Recorded: event.At, Payload: event.Payload})
	}
	return events
}

func TestPatchedDecidesAsInEveryOtherSDK(t *testing.T) {
	t.Parallel()
	input, err := avro.Marshal(durableworkflow.Unit{})
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range readPatchedCases(t) {
		t.Run(test.Name, func(t *testing.T) {
			t.Parallel()
			decisions := []bool{}
			handler := bindHandler(RegistrationSite{}, func(ctx workflow.Context, _ durableworkflow.Unit) (string, error) {
				// The shared decisions belong to one execution of the workflow code.
				decisions = decisions[:0]
				skip := false
				for _, step := range test.Workflow {
					switch {
					case step.Patched != "":
						skip = !workflow.Patched(ctx, step.Patched)
						decisions = append(decisions, !skip)
						continue
					case step.DeprecatePatch != "":
						workflow.DeprecatePatch(ctx, step.DeprecatePatch)
					case !skip:
						if err := workflow.Sleep(ctx, time.Duration(step.Timer)*time.Second); err != nil {
							return "", err
						}
					}
					skip = false
				}
				return "done", nil
			})
			history := test.history(t)
			result, _ := runWorkflowReplay(t.Context(), history, history[0].Recorded, input, handler, replayOptions{})
			if result.err != nil {
				t.Fatal(result.err)
			}
			if fmt.Sprint(decisions) != fmt.Sprint(test.Decisions) {
				t.Errorf("decisions %v, want %v", decisions, test.Decisions)
			}
			commands := result.prefix
			if result.command != nil {
				commands = append(commands, *result.command)
			}
			var got []map[string]any
			for _, command := range commands {
				encoded, err := json.Marshal(command)
				if err != nil {
					t.Fatal(err)
				}
				var fields map[string]any
				if err := json.Unmarshal(encoded, &fields); err != nil {
					t.Fatal(err)
				}
				shared := map[string]any{}
				for _, name := range []string{"type", "change_id", "version", "min_supported", "max_supported", "delay_seconds"} {
					if value, found := fields[name]; found {
						shared[name] = value
					}
				}
				got = append(got, shared)
			}
			if fmt.Sprint(got) != fmt.Sprint(test.Commands) {
				t.Errorf("commands %v\nwant     %v", got, test.Commands)
			}
		})
	}
}

// A staged change waits for the Server's activation, and an offline replay
// at the end of an open run's history can't start the new code.
func TestPatchedKeepsTheOldCodeForAStagedChangeAndOffline(t *testing.T) {
	t.Parallel()
	input, err := avro.Marshal(durableworkflow.Unit{})
	if err != nil {
		t.Fatal(err)
	}
	start := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)
	history := []historyEvent{{Sequence: 1, Kind: "StartAccepted"}, {Sequence: 2, Kind: "WorkflowStarted"}}
	declared := map[string]struct{}{"pause": {}}
	for name, row := range map[string]struct {
		options replayOptions
		want    bool
	}{
		"ordinary":          {replayOptions{}, true},
		"staged, not ready": {replayOptions{stagedPatchIDs: declared}, false},
		"another is staged": {replayOptions{stagedPatchIDs: map[string]struct{}{"other": {}}}, true},
		"offline":           {replayOptions{offline: true}, false},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			var got bool
			result, _ := runWorkflowReplay(t.Context(), history, start, input, versionHandler(t, func(ctx workflow.Context) error {
				got = workflow.Patched(ctx, "pause")
				return nil
			}), row.options)
			if result.err != nil || got != row.want || (len(result.prefix) == 1) != row.want {
				t.Fatalf("Patched = %t with %d markers, %v; want %t", got, len(result.prefix), result.err, row.want)
			}
		})
	}
}

func TestInProcessRunsTakeThePatchedCode(t *testing.T) {
	t.Parallel()
	flow := durableworkflow.Workflow[durableworkflow.Unit, string]("patched")
	register := func(fail bool) *Registry {
		var registry Registry
		if err := RegisterWorkflow(&registry, flow, func(ctx workflow.Context, _ durableworkflow.Unit) (string, error) {
			if !workflow.Patched(ctx, "pause") {
				return "old", nil
			}
			if err := workflow.Sleep(ctx, time.Hour); err != nil {
				return "", err
			}
			workflow.DeprecatePatch(ctx, "older")
			if fail {
				return "", fmt.Errorf("refused")
			}
			return "new", nil
		}); err != nil {
			t.Fatal(err)
		}
		return &registry
	}
	start := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)
	run, err := RunWorkflowInProcess(t.Context(), register(false), flow, durableworkflow.Unit{}, start)
	if err != nil || run.Result != "new" || strings.Count(string(run.History), `"VersionMarkerRecorded"`) != 2 {
		t.Fatalf("run = %q, %v\n%s", run.Result, err, run.History)
	}
	if err := ReplayExport(t.Context(), register(false), run.History); err != nil {
		t.Fatalf("replay: %v", err)
	}
	run, err = RunWorkflowInProcess(t.Context(), register(true), flow, durableworkflow.Unit{}, start)
	if err == nil || !strings.Contains(string(run.History), `"WorkflowFailed"`) {
		t.Fatalf("failed run = %v\n%s", err, run.History)
	}
	if err := ReplayExport(t.Context(), register(true), run.History); err != nil {
		t.Fatalf("replay of the failed run: %v", err)
	}
}
