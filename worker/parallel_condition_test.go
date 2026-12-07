package worker

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/workflow"
)

func TestParallelConditionFalseWakePreservesEachSibling(t *testing.T) {
	type scopeKey struct{}
	start := time.Date(2026, 12, 8, 0, 0, 0, 0, time.UTC)
	input, err := avro.Marshal(dw.Unit{})
	if err != nil {
		t.Fatal(err)
	}
	for _, declared := range []bool{false, true} {
		t.Run(fmt.Sprintf("declared signal=%t", declared), func(t *testing.T) {
			history := []historyEvent{{Kind: "StartAccepted", Sequence: 1}, {Kind: "WorkflowStarted", Sequence: 2}}
			var calls int
			handler := bindHandler(RegistrationSite{}, func(ctx workflow.Context, _ dw.Unit) ([]string, error) {
				approvals := new(int)
				ctx = workflow.WithValue(ctx, scopeKey{}, approvals)
				makeBranch := func(name string, required int) func(workflow.Context) (string, error) {
					return func(branch workflow.Context) (string, error) {
						ready, err := workflow.AwaitCondition(branch, workflow.ConditionOptions{
							Key: "same-label", Revision: "fixture", Timeout: 10 * time.Second,
						}, func() bool { return *approvals >= required })
						if err == nil && !ready {
							err = errors.New("condition timed out before approval")
						}
						return name, err
					}
				}
				return workflow.Parallel(ctx, makeBranch("left", 1), makeBranch("right", 2))
			})
			signal := bindHandler(RegistrationSite{}, func(ctx workflow.Context, approved bool) (dw.Unit, error) {
				calls++
				if approved {
					*ctx.Value(scopeKey{}).(*int)++
				}
				return dw.Unit{}, nil
			})
			replay := func(claim *claimedSignal, wantCalls int) replayResult {
				t.Helper()
				calls = 0
				result, abandoned := runWorkflowReplay(t.Context(), history, start, input, handler, replayOptions{
					offline: claim == nil, signal: claim, anchorConditions: true,
					signalHandlers: map[string]registeredHandler[workflow.Context]{"adjust": signal},
				})
				if abandoned || result.err != nil || calls != wantCalls {
					t.Fatalf("condition replay = %+v, abandoned = %t, signal calls = %d, want %d", result, abandoned, calls, wantCalls)
				}
				return result
			}

			recordOpenings := func(at time.Time, result replayResult, positions []int) []map[string]any {
				t.Helper()
				if result.command != nil || len(result.prefix) != len(positions) {
					t.Fatalf("expected pending condition group: %+v", result)
				}
				var records []map[string]any
				for index, command := range result.prefix {
					position, err := command.parallelGroup.condition()
					if err != nil || command.Type != "open_condition_wait" ||
						position != (parallelConditionMember{base: 1, size: 2, index: positions[index]}) ||
						command.Occurrence != fmt.Sprintf("go:condition:v1:0.%d/0", positions[index]) ||
						command.Policy != "occurrence" || command.Budget == nil || *command.Budget != 10 ||
						command.Timeout == nil || *command.Timeout != int64(start.Add(10*time.Second).Sub(at)/time.Second) {
						t.Fatalf("condition opening = %+v, position = %+v, %v", command, position, err)
					}
					id := fmt.Sprintf("wait-%d", command.Sequence)
					var record map[string]any
					history, record = conditionFixtureOpen(t, history, &command, at, start.Add(10*time.Second), id, "timer-"+id)
					groupWire, err := json.Marshal(command.parallelGroup)
					if err != nil {
						t.Fatal(err)
					}
					var fields map[string]any
					if err := json.Unmarshal(groupWire, &fields); err != nil {
						t.Fatal(err)
					}
					maps.Copy(record, fields)
					for event := len(history) - 2; event < len(history); event++ {
						if err := json.Unmarshal(history[event].Payload, &fields); err != nil {
							t.Fatal(err)
						}
						history[event].Payload, err = json.Marshal(fields)
						if err != nil {
							t.Fatal(err)
						}
					}
					records = append(records, record)
				}
				return records
			}

			records := recordOpenings(start, replay(nil, 0), []int{0, 1})
			for wave, nextPositions := range [][]int{{0, 1}, {1}, {}} {
				at := start.Add(time.Duration(wave+1) * time.Second)
				var claim *claimedSignal
				history, claim = conditionFixtureReceive(t, history, at, wave != 0, fmt.Sprintf("wake-%d", wave))
				result := replay(claim, wave+1)
				history = conditionFixtureApply(t, history, at, wave != 0, records[0], claim, declared)
				for _, record := range records[1:] {
					satisfied := maps.Clone(record)
					satisfied["workflow_signal_id"], satisfied["signal_name"] = claim.ID, claim.Name
					history = appendConditionFixtureEvent(t, history, "ConditionWaitSatisfied", at, satisfied)
					cancelled := maps.Clone(record)
					cancelled["timer_kind"] = "condition_timeout"
					history = appendConditionFixtureEvent(t, history, "TimerCancelled", at, cancelled)
				}
				if len(nextPositions) == 0 {
					checkParallelConditionResult(t, result)
					break
				}
				records = recordOpenings(at, result, nextPositions)
			}
			checkParallelConditionResult(t, replay(nil, 3))

			// The last satisfaction belongs to the right sibling even though
			// its label also identifies the left sibling.
			lastSatisfaction := len(history) - 2
			var wrong map[string]any
			if err := json.Unmarshal(history[lastSatisfaction].Payload, &wrong); err != nil {
				t.Fatal(err)
			}
			wrong["condition_wait_occurrence_id"] = "go:condition:v1:0.0/0"
			history[lastSatisfaction].Payload, err = json.Marshal(wrong)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := collectWorkflowSteps(t.Context(), history, replayOptions{}); err == nil {
				t.Fatal("satisfaction used an occurrence from another authored sibling")
			}
		})
	}
}

func checkParallelConditionResult(t *testing.T, result replayResult) {
	t.Helper()
	if result.command == nil || result.command.Type != "complete_workflow" || result.command.Result == nil || len(result.prefix) != 0 {
		t.Fatalf("parallel conditions did not complete exactly once: %+v", result)
	}
	var values []string
	if err := decodeTestResult(result.command.Result.Blob, &values); err != nil || !slices.Equal(values, []string{"left", "right"}) {
		t.Fatalf("parallel branch results = %v, %v", values, err)
	}
}
