package worker

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"os"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/worker/interop"
	"go.durable-workflow.com/sdk/workflow"
)

type compiledConditionFixture struct {
	Waits map[string]struct {
		Branch   []conditionBranch `json:"branch"`
		Ordinal  uint64            `json:"ordinal"`
		Key      string            `json:"key"`
		Revision string            `json:"predicate_revision"`
	} `json:"waits"`
	Comparisons []struct {
		Recorded       string `json:"recorded"`
		Candidate      string `json:"candidate"`
		SameOccurrence bool   `json:"same_occurrence"`
		Replay         string `json:"replay"`
	} `json:"comparisons"`
	FalseWake struct {
		Wait              string `json:"wait"`
		OriginalTimeoutMS int64  `json:"original_timeout_ms"`
		ElapsedMS         int64  `json:"elapsed_ms"`
		RemainingMS       int64  `json:"reopen_remaining_timeout_ms"`
		SameOccurrence    bool   `json:"same_occurrence"`
	} `json:"false_wake"`
}

func TestCompiledConditionOccurrencesDependOnLogicalBranchAndOrdinal(t *testing.T) {
	fixture := loadCompiledConditionFixture(t)
	for _, pair := range fixture.Comparisons {
		t.Run(pair.Recorded+" to "+pair.Candidate, func(t *testing.T) {
			recorded := fixture.Waits[pair.Recorded]
			candidate := fixture.Waits[pair.Candidate]
			original := conditionOccurrence(keepsClockPrefix, recorded.Branch, recorded.Ordinal)
			changed := conditionOccurrence(keepsClockPrefix, candidate.Branch, candidate.Ordinal)
			if (original == changed) != pair.SameOccurrence {
				t.Fatalf("occurrence IDs %q and %q, same expected %t", original, changed, pair.SameOccurrence)
			}
		})
	}
}

func TestReplayPublishedNativeConditionExport(t *testing.T) {
	data, err := os.ReadFile("testdata/native-3.33.2-condition-export.json")
	if err != nil {
		t.Fatal(err)
	}
	if got := fmt.Sprintf("%x", sha256.Sum256(data)); got != "d54aecd6861f98a37e5f36201f18ded4772625d2f2b4e5395e28eb31b16c7e04" {
		t.Fatalf("published Native condition export changed: %s", got)
	}
	type stateKey struct{}
	type adjustment struct{ Ready bool }
	ref := durableworkflow.Workflow[durableworkflow.Unit, bool]("fixture.condition")
	var registry Registry
	var reads []time.Time
	if err := RegisterWorkflow(&registry, ref, func(ctx workflow.Context, _ durableworkflow.Unit) (bool, error) {
		state := false
		ctx = workflow.WithValue(ctx, stateKey{}, &state)
		reads = append(reads, ctx.Now())
		evaluations := 0
		ready, err := workflow.AwaitCondition(ctx, workflow.ConditionOptions{Key: "fixture.ready", Revision: "r1", Timeout: 10 * time.Second},
			func() bool {
				evaluations++
				if evaluations == 2 {
					reads = append(reads, ctx.Now())
				}
				return state
			})
		reads = append(reads, ctx.Now())
		return ready, err
	}); err != nil {
		t.Fatal(err)
	}
	if err := RegisterSignal(&registry, ref, durableworkflow.Signal[adjustment]("adjust"), func(ctx workflow.Context, message adjustment) error {
		*ctx.Value(stateKey{}).(*bool) = message.Ready
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := RegisterSignal(&registry, ref, durableworkflow.Signal[durableworkflow.Unit]("resume"), func(ctx workflow.Context, _ durableworkflow.Unit) error {
		*ctx.Value(stateKey{}).(*bool) = true
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := ReplayExport(t.Context(), &registry, data); err != nil {
		t.Fatal(err)
	}
	entry := time.Date(2026, 12, 3, 9, 25, 31, 116000000, time.UTC)
	if want := []time.Time{entry, entry, entry}; !reflect.DeepEqual(reads, want) {
		t.Fatalf("replay clock before the wait, on false wake, and after satisfaction = %v, want %v", reads, want)
	}

	var bundle map[string]json.RawMessage
	if err := json.Unmarshal(data, &bundle); err != nil {
		t.Fatal(err)
	}
	var events []struct {
		exportedHistoryEvent
		Fields map[string]any `json:"payload"`
	}
	if err := json.Unmarshal(bundle["history_events"], &events); err != nil {
		t.Fatal(err)
	}
	binding := interop.ConditionBinding{
		WorkflowType: ref.Name(), Key: "fixture.ready", GoRevision: "r1",
		RecordedFingerprint: "test:foreign:r1", RecordedOccurrence: "foreign:condition:0",
	}
	for index := range events {
		event := &events[index]
		if event.Fields["condition_wait_occurrence_id"] != nil {
			event.Fields["condition_wait_occurrence_id"] = binding.RecordedOccurrence
			event.Fields["condition_definition_fingerprint"] = binding.RecordedFingerprint
		}
		if event.Type == "ConditionWaitOpened" {
			event.Fields["condition_wait_resolution_clock_policy"] = "task_start_v1"
		}
		if event.Type == "ConditionWaitSatisfied" {
			// The task-start value differs from both receipt and insertion times.
			instant := "2026-12-03T09:25:34.411000Z"
			if event.Sequence == 15 {
				instant = "2026-12-03T09:25:34.572000Z"
			}
			event.Fields["condition_wait_resolution_clock"] = map[string]string{
				"schema": "durable-workflow.condition-wait-resolution-clock/v1", "resolved_at": instant,
			}
		}
	}
	events[11].Fields["signal_name"] = "resume"
	events[11].Fields["arguments"] = avroEnvelope{Codec: "avro", Blob: encodeHistoryValue(t, []any{})}
	events[13].Fields["signal_name"] = "resume"
	events[13].Fields["value"] = avroEnvelope{Codec: "avro", Blob: encodeHistoryValue(t, true)}
	events[14].Fields["signal_name"] = "resume"
	marshal := func() []byte {
		t.Helper()
		raw, err := json.Marshal(events)
		if err != nil {
			t.Fatal(err)
		}
		bundle["history_events"] = raw
		raw, err = json.Marshal(bundle)
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}
	compatible := marshal()
	t.Run("recorded clock and explicit identity", func(t *testing.T) {
		reads = nil
		if err := ReplayExportWithOptions(t.Context(), &registry, compatible, ReplayOptions{
			ConditionBindings: []interop.ConditionBinding{binding},
		}); err != nil {
			t.Fatal(err)
		}
		resolved := time.Date(2026, 12, 3, 9, 25, 34, 572000000, time.UTC)
		if want := []time.Time{entry, entry, resolved}; !reflect.DeepEqual(reads, want) {
			t.Fatalf("replay clocks = %v, want %v", reads, want)
		}
	})
	t.Run("foreign identity without a binding", func(t *testing.T) {
		err := ReplayExport(t.Context(), &registry, compatible)
		var mismatch *ShapeMismatch
		if !errors.As(err, &mismatch) || mismatch.Reason != "condition_wait_occurrence_history_mismatch" {
			t.Fatalf("foreign identity error = %v", err)
		}
	})
	t.Run("changed predicate under the same occurrence", func(t *testing.T) {
		changed := binding
		changed.GoRevision = "r2"
		if err := ReplayExportWithOptions(t.Context(), &registry, compatible, ReplayOptions{
			ConditionBindings: []interop.ConditionBinding{changed},
		}); err == nil {
			t.Fatal("replay accepted an unrelated predicate revision")
		}
	})
	t.Run("wrong application value for a unit signal", func(t *testing.T) {
		candidate := events[13].Fields["value"]
		events[13].Fields["value"] = avroEnvelope{Codec: "avro", Blob: encodeHistoryValue(t, false)}
		t.Cleanup(func() { events[13].Fields["value"] = candidate })
		err := ReplayExportWithOptions(t.Context(), &registry, marshal(), ReplayOptions{
			ConditionBindings: []interop.ConditionBinding{binding},
		})
		if err == nil || !strings.Contains(err.Error(), "applied condition signal differs from its receipt") {
			t.Fatalf("incorrect application value error = %v", err)
		}
	})
	t.Run("marked wait without a resolution timestamp", func(t *testing.T) {
		clock := events[14].Fields["condition_wait_resolution_clock"]
		delete(events[14].Fields, "condition_wait_resolution_clock")
		t.Cleanup(func() { events[14].Fields["condition_wait_resolution_clock"] = clock })
		reads = nil
		err := ReplayExportWithOptions(t.Context(), &registry, marshal(), ReplayOptions{
			ConditionBindings: []interop.ConditionBinding{binding},
		})
		if err != nil {
			t.Fatal(err)
		}
		if want := []time.Time{entry, entry, entry}; !reflect.DeepEqual(reads, want) {
			t.Fatalf("replay clocks = %v, want %v", reads, want)
		}
	})
	t.Run("unknown clock", func(t *testing.T) {
		events[14].Fields["condition_wait_resolution_clock"] = map[string]string{
			"schema": "durable-workflow.condition-wait-resolution-clock/v2", "resolved_at": "2026-12-03T09:25:34.572000Z",
		}
		err := ReplayExportWithOptions(t.Context(), &registry, marshal(), ReplayOptions{
			ConditionBindings: []interop.ConditionBinding{binding},
		})
		var clock *UnsupportedConditionClockError
		if !errors.As(err, &clock) || clock.Sequence != 15 {
			t.Fatalf("unknown clock error = %v", err)
		}
	})
}

func TestCompiledConditionLiveReplayKeepsOccurrenceAndRemainingBudget(t *testing.T) {
	fixture := loadCompiledConditionFixture(t)
	wait := fixture.Waits[fixture.FalseWake.Wait]
	start := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	timeout := time.Duration(fixture.FalseWake.OriginalTimeoutMS) * time.Millisecond
	wake := start.Add(time.Duration(fixture.FalseWake.ElapsedMS) * time.Millisecond)
	deadline := start.Add(timeout)
	options := workflow.ConditionOptions{Key: wait.Key, Revision: strings.TrimPrefix(wait.Revision, "revision:v1:"), Timeout: timeout}
	arg, err := avro.Marshal(durableworkflow.Unit{})
	if err != nil {
		t.Fatal(err)
	}
	type stateKey struct{}
	key := stateKey{}
	makeHandler := func(conditions workflow.ConditionOptions) registeredHandler[workflow.Context] {
		return bindHandler(RegistrationSite{}, func(ctx workflow.Context, _ durableworkflow.Unit) (bool, error) {
			var state bool
			ctx = workflow.WithValue(ctx, key, &state)
			return workflow.AwaitCondition(ctx, conditions, func() bool { return state })
		})
	}
	registeredSignal := bindHandler(RegistrationSite{}, func(ctx workflow.Context, value bool) (durableworkflow.Unit, error) {
		ctx.Logger().Info("apply signal", "value", value)
		state := ctx.Value(key).(*bool)
		*state = value
		return durableworkflow.Unit{}, nil
	})
	startHistory := []historyEvent{{Sequence: 1, Kind: "StartAccepted"}, {Sequence: 2, Kind: "WorkflowStarted"}}
	var logs capturedRecords
	replay := func(history []historyEvent, handler registeredHandler[workflow.Context], claim *claimedSignal) replayResult {
		t.Helper()
		result, abandoned := runWorkflowReplay(t.Context(), history, start, arg, handler, replayOptions{
			anchorConditions: true, signal: claim, offline: claim == nil,
			logger:         slog.New(captureHandler{store: &logs}),
			signalHandlers: map[string]registeredHandler[workflow.Context]{"adjust": registeredSignal},
		})
		if abandoned {
			t.Fatal("condition fixture abandoned its coroutine")
		}
		return result
	}
	original := replay(startHistory, makeHandler(options), nil)
	if original.err != nil || original.command == nil || original.command.Type != "open_condition_wait" ||
		original.command.Occurrence != conditionOccurrence(keepsClockPrefix, wait.Branch, wait.Ordinal) || original.command.Policy != "occurrence" ||
		original.command.Budget == nil || *original.command.Budget != int64(timeout/time.Second) {
		t.Fatalf("initial condition produced %+v", original)
	}
	history, record := conditionFixtureOpen(t, startHistory, original.command, start, deadline, "wait-1", "timer-1")
	firing := maps.Clone(record)
	firing["timer_kind"], firing["delay_seconds"] = "condition_timeout", original.command.Timeout
	fired := replay(appendConditionFixtureEvent(t, history, "TimerFired", deadline, firing), makeHandler(options), nil)
	if fired.err != nil || fired.command == nil || fired.command.Type != "complete_workflow" || !fired.observation.Now().Equal(deadline) {
		t.Fatalf("condition timer firing did not advance the replay clock: %+v", fired)
	}
	for _, comparison := range fixture.Comparisons {
		if comparison.Replay != "shape_mismatch" {
			continue
		}
		t.Run(comparison.Candidate, func(t *testing.T) {
			candidate := fixture.Waits[comparison.Candidate]
			changed := workflow.ConditionOptions{Key: candidate.Key,
				Revision: strings.TrimPrefix(candidate.Revision, "revision:v1:"), Timeout: timeout}
			result := replay(history, makeHandler(changed), nil)
			var mismatch *ShapeMismatch
			if result.command != nil || !errors.As(result.err, &mismatch) || mismatch.Sequence != 1 ||
				(mismatch.Reason != "condition_wait_key_mismatch" && mismatch.Reason != "condition_wait_definition_history_mismatch") {
				t.Fatalf("changed authored identity produced %+v", result)
			}
		})
	}
	received, claim := conditionFixtureReceive(t, history, wake, false, "input-1")
	if untreated := replay(received, makeHandler(options), nil); untreated.err != nil || untreated.command != nil {
		t.Fatalf("unapplied input changed predicate: %+v", untreated)
	}
	resumed := replay(received, makeHandler(options), claim)
	if resumed.err != nil || resumed.command == nil || resumed.command.Type != "open_condition_wait" ||
		(resumed.command.Occurrence == original.command.Occurrence) != fixture.FalseWake.SameOccurrence ||
		resumed.command.Sequence != 2 || resumed.command.Timeout == nil || *resumed.command.Timeout*1000 != fixture.FalseWake.RemainingMS ||
		resumed.command.Budget == nil || *resumed.command.Budget != *original.command.Budget {
		t.Fatalf("false wake produced %+v", resumed)
	}
	applied := conditionFixtureApply(t, received, wake, false, record, claim, true)
	cold := replay(applied, makeHandler(options), nil)
	if cold.err != nil || !reflect.DeepEqual(cold.command, resumed.command) {
		t.Fatalf("cold replay produced %+v, want %+v", cold, resumed)
	}
	reopened, replacement := conditionFixtureOpen(t, applied, resumed.command, wake, deadline, "wait-2", "timer-2")
	secondWake := wake.Add(time.Second)
	received, claim = conditionFixtureReceive(t, reopened, secondWake, true, "input-2")
	live := replay(received, makeHandler(options), claim)
	completed := conditionFixtureApply(t, received, secondWake, true, replacement, claim, true)
	offline := replay(completed, makeHandler(options), nil)
	if live.err != nil || offline.err != nil || live.command == nil || live.command.Type != "complete_workflow" ||
		!reflect.DeepEqual(live.command, offline.command) {
		t.Fatalf("applied true wake diverged: live %+v, offline %+v", live, offline)
	}
	if len(logs.records) != 2 || logs.records[0]["value"] != "false" || logs.records[1]["value"] != "true" {
		t.Fatalf("signal logs = %v, want one record per live input", logs.records)
	}

	loop := bindHandler(RegistrationSite{}, func(ctx workflow.Context, _ durableworkflow.Unit) (bool, error) {
		var state bool
		ctx = workflow.WithValue(ctx, key, &state)
		for range 2 {
			state = false
			if ok, err := workflow.AwaitCondition(ctx, options, func() bool { return state }); err != nil || !ok {
				return ok, err
			}
		}
		return true, nil
	})
	iteration := replay(completed, loop, nil)
	next := fixture.Waits["root_loop_second"]
	if iteration.err != nil || iteration.command == nil || iteration.command.Type != "open_condition_wait" ||
		iteration.command.Occurrence != conditionOccurrence(keepsClockPrefix, next.Branch, next.Ordinal) || iteration.command.Sequence != 3 {
		t.Fatalf("next loop pass did not allocate a distinct logical occurrence: %+v", iteration)
	}
}

func TestConditionWakeReplaysCommittedUpdateOnce(t *testing.T) {
	type stateKey struct{}
	start := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	wake := start.Add(2 * time.Second)
	options := workflow.ConditionOptions{Key: "fixture.approval", Revision: "r1", Timeout: 10 * time.Second}
	run := bindHandler(RegistrationSite{}, func(ctx workflow.Context, _ durableworkflow.Unit) (int64, error) {
		count := new(int64)
		ctx = workflow.WithValue(ctx, stateKey{}, count)
		ready, err := workflow.AwaitCondition(ctx, options, func() bool { return *count > 0 })
		if err != nil || !ready {
			return 0, err
		}
		if err := workflow.Sleep(ctx, time.Second); err != nil {
			return 0, err
		}
		return *count, nil
	})
	update := bindHandler(RegistrationSite{}, func(ctx workflow.Context, amount int64) (int64, error) {
		count := ctx.Value(stateKey{}).(*int64)
		*count += amount
		return *count, nil
	})
	input := workflowUpdateTestInput(t)
	replayWithTurns := func(events []historyEvent, wait string, offline bool, turns *replayTurnPlan) replayResult {
		t.Helper()
		result, abandoned := runWorkflowReplay(t.Context(), events, start, input, run, replayOptions{
			runID: "run-1", offline: offline, conditionUpdateWait: wait, turnPlan: turns,
			updateHandlers: map[string]registeredHandler[workflow.Context]{"approve": update},
		})
		if abandoned {
			t.Fatalf("condition replay failed: abandoned=%v, result=%+v", abandoned, result)
		}
		return result
	}
	replay := func(events []historyEvent, wait string, offline bool) replayResult {
		return replayWithTurns(events, wait, offline, nil)
	}
	events := []historyEvent{{Sequence: 1, Kind: "StartAccepted"}, {Sequence: 2, Kind: "WorkflowStarted"}}
	opened := replay(events, "", false)
	if opened.err != nil || opened.command == nil || opened.command.Type != "open_condition_wait" {
		t.Fatalf("expected an open condition: %+v", opened)
	}
	events, record := conditionFixtureOpen(t, events, opened.command, start, start.Add(options.Timeout), "wait-1", "timer-1")
	accepted := map[string]any{
		"workflow_run_id": "run-1", "workflow_command_id": "command-1", "update_id": "update-1", "update_name": "approve",
		"arguments": avroEnvelope{Codec: "avro", Blob: encodeHistoryValue(t, []any{int64(1)})},
	}
	events = appendConditionFixtureEvent(t, events, "UpdateAccepted", wake, accepted)
	if stillWaiting := replay(events, "", false); stillWaiting.err != nil || stillWaiting.command != nil || len(stillWaiting.prefix) != 0 {
		t.Fatalf("an accepted update changed the wait before committing: %+v", stillWaiting)
	}
	events = appendConditionFixtureEvent(t, events, "UpdateApplied", wake, accepted)
	events[len(events)-1].ID = "update-applied"
	completed := maps.Clone(accepted)
	completed["result"] = avroEnvelope{Codec: "avro", Blob: encodeHistoryValue(t, int64(1))}
	events = appendConditionFixtureEvent(t, events, "UpdateCompleted", wake, completed)
	if stillWaiting := replay(events, "", false); stillWaiting.err != nil || stillWaiting.command != nil || len(stillWaiting.prefix) != 0 {
		t.Fatalf("an application without settlement advanced the condition: %+v", stillWaiting)
	}
	woken := replay(events, "wait-1", false)
	if woken.err != nil || woken.command == nil || woken.command.Type != "start_timer" || woken.command.Sequence != 2 {
		t.Fatalf("condition re-evaluation did not advance: %+v", woken)
	}
	if len(woken.prefix) != 1 || woken.prefix[0].Type != "resolve_condition_wait" ||
		woken.prefix[0].ConditionID != "wait-1" || !woken.prefix[0].Satisfied || woken.prefix[0].InputReceipt != 5 {
		t.Fatalf("the continuation is missing the condition decision: %+v", woken.prefix)
	}
	firstEnd, updateEnd := 4, len(events)
	evaluation := workflowTaskTurn{Sequence: 3, HistoryStart: updateEnd}
	plan := replayTurnPlan{
		projection: workflowTurnProjection{
			Turns: []workflowTaskTurn{
				{Sequence: 1, HistoryStart: 2, HistoryEnd: &firstEnd},
				{Sequence: 2, HistoryStart: 5, HistoryEnd: &updateEnd},
				evaluation,
			},
			Inputs: []workflowTaskTurnInput{{HistorySequence: 6, TurnSequence: 2}},
		},
		current: &evaluation, conditionUpdateWait: "wait-1", conditionUpdateSource: "update-applied",
	}
	if tracked := replayWithTurns(events, "wait-1", false, &plan); tracked.err != nil ||
		tracked.command == nil || tracked.command.Type != "start_timer" || len(tracked.prefix) != 1 {
		t.Fatalf("the tracked condition evaluation did not resume: %+v", tracked)
	}
	plan.conditionUpdateSource = "different-event"
	if tracked := replayWithTurns(events, "wait-1", false, &plan); tracked.err == nil || tracked.command != nil {
		t.Fatalf("the tracked condition evaluation accepted an unrelated source: %+v", tracked)
	}
	record["input_receipt_sequence"] = 6
	unmatched := appendConditionFixtureEvent(t, slices.Clone(events), "ConditionWaitSatisfied", wake, record)
	var mismatch *ShapeMismatch
	if result := replay(unmatched, "", true); !errors.As(result.err, &mismatch) || mismatch.Reason != "recorded_command_detail_mismatch" {
		t.Fatalf("the recorded settlement accepted a different receipt: %+v", result)
	}
	record["input_receipt_sequence"] = 5
	events = appendConditionFixtureEvent(t, events, "ConditionWaitSatisfied", wake, record)
	cancelled := maps.Clone(record)
	cancelled["timer_kind"] = "condition_timeout"
	events = appendConditionFixtureEvent(t, events, "TimerCancelled", wake, cancelled)
	if recorded := replay(events, "", false); recorded.err != nil || recorded.command == nil || recorded.command.Type != "start_timer" ||
		recorded.command.Sequence != 2 || len(recorded.prefix) != 0 {
		t.Fatalf("live replay did not advance from the recorded settlement: %+v", recorded)
	}
	next := map[string]any{"sequence": 2, "timer_id": "timer-2", "delay_seconds": 1}
	events = appendConditionFixtureEvent(t, events, "TimerScheduled", wake, next)
	events = appendConditionFixtureEvent(t, events, "TimerFired", wake.Add(time.Second), next)
	finished := replay(events, "", true)
	if finished.err != nil || finished.command == nil || finished.command.Type != "complete_workflow" || finished.command.Result == nil {
		t.Fatalf("offline replay did not finish: %+v", finished)
	}
	var count int64
	if err := decodeTestResult(finished.command.Result.Blob, &count); err != nil || count != 1 {
		t.Fatalf("offline replay applied the update %d times: %v", count, err)
	}
}

// An update that makes the condition true moves the clock to the time at which
// the Server accepted it, in the first run and in a replay.
func TestConditionMovesTheClockToItsUpdate(t *testing.T) {
	type stateKey struct{}
	start := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	arrived, applied := start.Add(3*time.Hour), start.Add(3*time.Hour+time.Second)
	options := workflow.ConditionOptions{Key: "fixture.approval", Revision: "r1", Timeout: 24 * time.Hour}
	var seen time.Time
	run := bindHandler(RegistrationSite{}, func(ctx workflow.Context, _ durableworkflow.Unit) (int64, error) {
		count := new(int64)
		ctx = workflow.WithValue(ctx, stateKey{}, count)
		_, err := workflow.AwaitCondition(ctx, options, func() bool { return *count > 0 })
		seen = ctx.Now()
		if err != nil {
			return 0, err
		}
		return *count, workflow.Sleep(ctx, time.Second)
	})
	update := bindHandler(RegistrationSite{}, func(ctx workflow.Context, amount int64) (int64, error) {
		*ctx.Value(stateKey{}).(*int64) += amount
		return amount, nil
	})
	input := workflowUpdateTestInput(t)
	for _, inputClock := range []bool{false, true} {
		replay := func(events []historyEvent, wait string, opensInputClock bool) replayResult {
			t.Helper()
			result, abandoned := runWorkflowReplay(t.Context(), events, start, input, run, replayOptions{
				runID: "run-1", conditionUpdateWait: wait, opensInputClock: opensInputClock,
				updateHandlers: map[string]registeredHandler[workflow.Context]{"approve": update},
			})
			if abandoned || result.err != nil {
				t.Fatalf("condition replay failed: abandoned=%v, result=%+v", abandoned, result)
			}
			return result
		}
		want := start
		if inputClock {
			want = arrived
		}
		events := []historyEvent{{Sequence: 1, Kind: "StartAccepted"}, {Sequence: 2, Kind: "WorkflowStarted"}}
		opened := replay(events, "", inputClock)
		if opened.command == nil || strings.HasPrefix(opened.command.Occurrence, inputClockPrefix) != inputClock {
			t.Fatalf("expected an open condition: %+v", opened)
		}
		events, record := conditionFixtureOpen(t, events, opened.command, start, start.Add(options.Timeout), "wait-1", "timer-1")
		accepted := map[string]any{
			"workflow_run_id": "run-1", "workflow_command_id": "command-1", "update_id": "update-1", "update_name": "approve",
			"arguments": avroEnvelope{Codec: "avro", Blob: encodeHistoryValue(t, []any{int64(1)})},
		}
		events = appendConditionFixtureEvent(t, events, "UpdateAccepted", arrived, accepted)
		events = appendConditionFixtureEvent(t, events, "UpdateApplied", applied, accepted)
		completed := maps.Clone(accepted)
		completed["result"] = avroEnvelope{Codec: "avro", Blob: encodeHistoryValue(t, int64(1))}
		events = appendConditionFixtureEvent(t, events, "UpdateCompleted", applied, completed)
		record["input_receipt_sequence"] = 5
		settled := appendConditionFixtureEvent(t, slices.Clone(events), "ConditionWaitSatisfied", applied, record)
		// A worker of either release follows the recorded wait.
		for _, opens := range []bool{false, true} {
			seen = time.Time{}
			if first := replay(events, "wait-1", opens); first.command == nil || first.command.Type != "start_timer" || !seen.Equal(want) {
				t.Errorf("first run: input clock %v, worker %v: %v, want %v", inputClock, opens, seen, want)
			}
			seen = time.Time{}
			if again := replay(settled, "", opens); again.command == nil || again.command.Type != "start_timer" || !seen.Equal(want) {
				t.Errorf("replay: input clock %v, worker %v: %v, want %v", inputClock, opens, seen, want)
			}
		}
	}
}

func TestConditionSignalHandlerFaultUsesFencedTypedReport(t *testing.T) {
	for _, test := range []struct {
		name, mode, reason, message string
		recorded, uncontracted      bool
	}{
		{name: "missing on live claim", mode: "missing", reason: "signal_handler_unavailable",
			message: "Go workflow signal handler is not registered"},
		{name: "missing on history", recorded: true, mode: "missing", reason: "signal_handler_unavailable",
			message: "Go workflow signal handler is not registered"},
		{name: "first handler error", mode: "error", reason: "signal_handler_failed", message: "Go workflow signal handler failed"},
		{name: "recorded handler error", recorded: true, mode: "error", reason: "recorded_command_detail_mismatch",
			message: "Go workflow signal handler no longer reproduces the recorded application"},
		{name: "recorded handler panic", recorded: true, mode: "panic", reason: "recorded_command_detail_mismatch",
			message: "Go workflow signal handler no longer reproduces the recorded application"},
		{name: "missing after uncontracted wake", recorded: true, uncontracted: true, mode: "missing",
			reason: "signal_handler_unavailable", message: "Go workflow signal handler is not registered"},
		{name: "handler error after uncontracted wake", recorded: true, uncontracted: true, mode: "error",
			reason: "recorded_command_detail_mismatch", message: "Go workflow signal handler no longer reproduces the recorded application"},
	} {
		t.Run(test.name, func(t *testing.T) {
			claim := newWorkflowClaimFixture(t)
			start := claim.Clock.Start
			timeout := int64(10)
			command := &workflowCommand{Sequence: 1, conditionFields: conditionFields{
				Key: "ready", Revision: "revision:v1:r1", Occurrence: "go:condition:v1:0", Timeout: &timeout,
			}}
			history, record := conditionFixtureOpen(t, claim.Events, command, start, start.Add(10*time.Second), "first", "timer")
			wake := start.Add(time.Second)
			history, signal := conditionFixtureReceive(t, history, wake, true, "input-1")
			if test.recorded {
				history = conditionFixtureApply(t, history, wake, true, record, signal, !test.uncontracted)
			} else {
				signal.ResumeKind = "workflow_signal"
				claim.claimedSignal = *signal
			}
			claim.Events, claim.LastSequence = history, len(history)
			var reports atomic.Int32
			registration := newWorkflowTaskHTTPWorker(t, func(ctx workflow.Context, _ durableworkflow.Unit) (string, error) {
				_, err := workflow.AwaitCondition(ctx, workflow.ConditionOptions{Key: "ready", Revision: "r1", Timeout: 10 * time.Second},
					func() bool { return false })
				return "", err
			}, func(w http.ResponseWriter, request *http.Request) {
				switch request.URL.Path {
				case workflowTaskPath + "/poll":
					writeWorkflowClaimFixture(w, claim)
				case workflowFixturePath + "/fail":
					reports.Add(1)
					var report struct {
						workflowFence
						Failure workflowTaskFailure `json:"failure"`
					}
					err := json.NewDecoder(request.Body).Decode(&report)
					if err != nil || report.workflowFence != claim.workflowFence || report.Failure.Sequence != 5 ||
						report.Failure.Reason != test.reason || report.Failure.Message != test.message ||
						report.Failure.Type != "GoWorkflowSignalHandlerFailure" ||
						(test.mode != "missing" && !strings.Contains(report.Failure.StackTrace, "InvalidArgument")) {
						t.Errorf("unexpected condition signal report: %+v, %v", report, err)
					}
					_, _ = io.WriteString(w, `{"recorded":true}`)
				default:
					t.Errorf("unexpected condition task path %s", request.URL.Path)
					w.WriteHeader(http.StatusNotFound)
				}
			})
			if test.mode != "missing" {
				signalHandler := bindHandler(RegistrationSite{}, func(workflow.Context, bool) (durableworkflow.Unit, error) {
					if test.mode == "panic" {
						panic("InvalidArgument fixture detail")
					}
					return durableworkflow.Unit{}, errors.New("InvalidArgument fixture detail")
				})
				registration.signals = map[string]map[string]registeredHandler[workflow.Context]{
					claim.Type: {signal.Name: signalHandler},
				}
			}
			worked, err := registration.RunOneWorkflow(t.Context())
			var fault *conditionSignalFault
			if !worked || reports.Load() != 1 || !errors.As(err, &fault) || fault.reason != test.reason {
				t.Fatalf("condition task worked=%t and reported %d times, error=%v", worked, reports.Load(), err)
			}
		})
	}
}

func TestUncontractedConditionSignalReplayCorpus(t *testing.T) {
	data, err := os.ReadFile("../testdata/replay-regressions/uncontracted-condition-signal.json")
	if err != nil {
		t.Fatal(err)
	}
	var fixture struct {
		History  []historyEvent
		Expected struct {
			Command string
			Result  bool
		}
	}
	if err := json.Unmarshal(data, &fixture); err != nil || len(fixture.History) != 6 {
		t.Fatalf("invalid uncontracted condition fixture: %v", err)
	}
	type stateKey struct{}
	handler := bindHandler(RegistrationSite{}, func(ctx workflow.Context, _ durableworkflow.Unit) (bool, error) {
		var ready bool
		ctx = workflow.WithValue(ctx, stateKey{}, &ready)
		return workflow.AwaitCondition(ctx, workflow.ConditionOptions{Key: "fixture.ready", Revision: "r1"}, func() bool { return ready })
	})
	signalHandler := bindHandler(RegistrationSite{}, func(ctx workflow.Context, message struct{ Ready bool }) (durableworkflow.Unit, error) {
		*ctx.Value(stateKey{}).(*bool) = message.Ready
		return durableworkflow.Unit{}, nil
	})
	input, err := avro.Marshal(durableworkflow.Unit{})
	if err != nil {
		t.Fatal(err)
	}
	start := fixture.History[1].Recorded
	t.Run("recorded satisfaction", func(t *testing.T) {
		result, abandoned := runWorkflowReplay(t.Context(), fixture.History, start, input, handler, replayOptions{
			offline: true, signalHandlers: map[string]registeredHandler[workflow.Context]{"adjust": signalHandler},
		})
		if abandoned || result.err != nil || result.command == nil || result.command.Type != fixture.Expected.Command ||
			result.command.Result == nil || result.command.Result.Blob != encodeHistoryValue(t, fixture.Expected.Result) {
			t.Fatalf("uncontracted condition replay produced command=%+v, abandoned=%t, error=%v", result.command, abandoned, result.err)
		}
	})
	t.Run("cursor alone", func(t *testing.T) {
		result, abandoned := runWorkflowReplay(t.Context(), fixture.History[:5], start, input, handler, replayOptions{offline: true})
		if abandoned || result.err != nil || result.command != nil {
			t.Fatalf("cursor-only history should keep waiting with no signal handler: %+v, abandoned=%t, error=%v", result.command, abandoned, result.err)
		}
	})
}

func TestConditionSatisfactionRequiresMatchingSignalIdentity(t *testing.T) {
	for _, test := range []struct {
		name, id, signal, stream string
		bindBeforeSatisfaction   bool
	}{
		{name: "unknown receipt", id: "unknown", signal: "adjust", stream: "instance:instance-1"},
		{name: "different signal name", id: "input-1", signal: "other", stream: "instance:instance-1"},
		{name: "different receipt than SignalApplied", id: "input-2", signal: "adjust", stream: "instance:instance-1", bindBeforeSatisfaction: true},
		{name: "cursor on another instance stream", id: "input-1", signal: "adjust", stream: "instance:another-instance"},
	} {
		t.Run(test.name, func(t *testing.T) {
			start := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
			fields := conditionFields{Key: "ready", Revision: "revision:v1:r1", Occurrence: "go:condition:v1:0"}
			step := replayStep{id: "wait-1", condition: &conditionStep{conditionFields: fields}}
			arguments := inlineSignalTestEnvelope(encodeHistoryValue(t, []any{true}))
			receipt := &conditionSignal{receipt: signalPayload{
				WorkflowID: "instance-1", RunID: "run-1", SignalID: "input-1", SignalName: "adjust", CommandID: "command-1", Arguments: arguments,
			}, at: start, sequence: 4}
			pending := map[string]*conditionSignal{"input-1": receipt}
			previous := 0
			cursor := stepEvent{signalPayload: signalPayload{Stream: test.stream, Previous: &previous, Position: 1}}
			if err := step.recordConditionSignal(t.Context(), historyEvent{Kind: "MessageCursorAdvanced", Sequence: 6}, cursor, pending, replayPayloadReader{}); err != nil {
				t.Fatalf("cursor did not participate in the test: %v", err)
			}
			if test.bindBeforeSatisfaction {
				other := *receipt
				other.receipt.SignalID, other.receipt.CommandID, other.sequence = "input-2", "command-2", 5
				pending[other.receipt.SignalID] = &other
				application := stepEvent{signalPayload: receipt.receipt}
				application.Value = inlineSignalTestEnvelope(encodeHistoryValue(t, true))
				if err := step.recordConditionSignal(t.Context(), historyEvent{Kind: "SignalApplied", Sequence: 7}, application, pending, replayPayloadReader{}); err != nil {
					t.Fatalf("valid SignalApplied did not bind the first receipt: %v", err)
				}
			}
			bound, count := step.condition.signal, len(pending)
			satisfaction := stepEvent{ConditionID: step.id, ConditionSignalID: test.id, conditionFields: fields,
				signalPayload: signalPayload{SignalName: test.signal}}
			err := step.recordConditionSignal(t.Context(), historyEvent{Kind: "ConditionWaitSatisfied", Sequence: 8}, satisfaction, pending, replayPayloadReader{})
			if err == nil || !step.resolved.IsZero() || step.condition.signal != bound || len(pending) != count {
				t.Fatalf("mismatched satisfaction affected the recorded wait or pending receipts: %v", err)
			}
		})
	}
}

func TestRecordedConditionClockProducesTypedFencedRefusal(t *testing.T) {
	t.Run("marked opening", func(t *testing.T) {
		claim := newWorkflowClaimFixture(t)
		claim.Events = appendConditionFixtureEvent(t, claim.Events, "ConditionWaitOpened", claim.Clock.Start, map[string]any{
			"sequence": 1, "condition_wait_id": "first", "condition_wait_occurrence_id": "foreign:condition:0",
			"condition_key": "ready", "condition_definition_fingerprint": "revision:v1:r1",
			"condition_wait_resolution_clock_policy": "task_start_v1",
		})
		assertConditionClockRefusal(t, claim, 3)
	})
	t.Run("v1 satisfaction without an opening policy", func(t *testing.T) {
		claim := newWorkflowClaimFixture(t)
		start := claim.Clock.Start
		wait := map[string]any{
			"sequence": 1, "condition_wait_id": "first", "condition_wait_occurrence_id": "go:condition:v1:0",
			"condition_key": "ready", "condition_definition_fingerprint": "revision:v1:r1",
		}
		claim.Events = appendConditionFixtureEvent(t, claim.Events, "ConditionWaitOpened", start, wait)
		history, signal := conditionFixtureReceive(t, claim.Events, start.Add(time.Second), true, "approval")
		wait["condition_wait_resolution_clock"] = map[string]string{
			"schema": "durable-workflow.condition-wait-resolution-clock/v1", "resolved_at": "2026-12-02T12:00:01.123456Z",
		}
		claim.Events = conditionFixtureApply(t, history, start.Add(2*time.Second), true, wait, signal, true)
		// This wait is untimed. The fixture helper also appends a timer cancellation.
		claim.Events = claim.Events[:len(claim.Events)-1]
		assertConditionClockRefusal(t, claim, 7)
	})
}

func assertConditionClockRefusal(t *testing.T, claim workflowClaim, sequence int) {
	t.Helper()
	claim.LastSequence = len(claim.Events)
	var reports atomic.Int32
	registration := newWorkflowTaskHTTPWorker(t, func(workflow.Context, durableworkflow.Unit) (string, error) {
		t.Error("a worker without the marked clock reached workflow code")
		return "", nil
	}, func(w http.ResponseWriter, request *http.Request) {
		switch request.URL.Path {
		case workflowTaskPath + "/poll":
			writeWorkflowClaimFixture(w, claim)
		case workflowFixturePath + "/fail":
			reports.Add(1)
			var report struct {
				workflowFence
				Failure workflowTaskFailure `json:"failure"`
			}
			if err := json.NewDecoder(request.Body).Decode(&report); err != nil || report.workflowFence != claim.workflowFence ||
				report.Failure.Type != "GoWorkflowConditionClockUnsupported" || report.Failure.Reason != "condition_wait_resolution_clock_unsupported" ||
				report.Failure.Message != "Recorded workflow condition requires a compatible resolution clock" || report.Failure.Sequence != sequence {
				t.Errorf("unexpected marked condition clock refusal: %+v, %v", report, err)
			}
			_, _ = io.WriteString(w, `{"recorded":true}`)
		default:
			t.Errorf("unexpected marked condition task path %s", request.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	})
	worked, err := registration.RunOneWorkflow(t.Context())
	var unsupported *UnsupportedConditionClockError
	if !worked || reports.Load() != 1 || !errors.As(err, &unsupported) || unsupported.Sequence != sequence {
		t.Fatalf("marked clock task worked=%t, reports=%d, error=%v", worked, reports.Load(), err)
	}
}

func loadCompiledConditionFixture(t *testing.T) compiledConditionFixture {
	t.Helper()
	data, err := os.ReadFile("../testdata/compiled-identity/definition-and-condition-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	var fixture compiledConditionFixture
	if err := json.Unmarshal(data, &fixture); err != nil || len(fixture.Comparisons) != 4 || fixture.FalseWake.Wait == "" {
		t.Fatalf("invalid compiled condition fixture: %v", err)
	}
	return fixture
}

func conditionFixtureOpen(t *testing.T, events []historyEvent, command *workflowCommand, now, deadline time.Time, waitID, timerID string) ([]historyEvent, map[string]any) {
	t.Helper()
	record := map[string]any{
		"sequence": command.Sequence, "condition_wait_id": waitID, "condition_key": command.Key,
		"condition_definition_fingerprint": command.Revision, "condition_wait_occurrence_id": command.Occurrence,
		"timeout_seconds": command.Timeout, "deadline_policy": command.Policy, "condition_wait_timeout_budget_seconds": command.Budget,
	}
	events = appendConditionFixtureEvent(t, events, "ConditionWaitOpened", now, record)
	record["timer_id"] = timerID
	timer := maps.Clone(record)
	timer["timer_kind"], timer["delay_seconds"], timer["fire_at"] = "condition_timeout", command.Timeout, deadline
	return appendConditionFixtureEvent(t, events, "TimerScheduled", now, timer), record
}

func conditionFixtureReceive(t *testing.T, events []historyEvent, at time.Time, value bool, id string) ([]historyEvent, *claimedSignal) {
	t.Helper()
	args := inlineSignalTestEnvelope(encodeHistoryValue(t, []any{value}))
	claim := &claimedSignal{Run: "run-1", Name: "adjust", ID: id, Command: id + "-command", Arguments: args}
	received := appendConditionFixtureEvent(t, events, "SignalReceived", at, map[string]any{
		"signal_id": claim.ID, "signal_name": claim.Name, "workflow_command_id": claim.Command,
		"workflow_run_id": claim.Run, "workflow_instance_id": "instance-1", "arguments": args,
	})
	return received, claim
}

func conditionFixtureApply(t *testing.T, events []historyEvent, at time.Time, value bool, record map[string]any, claim *claimedSignal, explicitApplication bool) []historyEvent {
	t.Helper()
	events = appendConditionFixtureEvent(t, events, "MessageCursorAdvanced", at, map[string]any{
		"stream_key": "instance:instance-1", "previous_position": 0, "new_position": 1,
	})
	if explicitApplication {
		events = appendConditionFixtureEvent(t, events, "SignalApplied", at, map[string]any{
			"signal_id": claim.ID, "signal_name": claim.Name, "workflow_command_id": claim.Command,
			"value": avroEnvelope{Codec: "avro", Blob: encodeHistoryValue(t, value)},
		})
	}
	satisfied := maps.Clone(record)
	satisfied["workflow_signal_id"], satisfied["signal_name"] = claim.ID, claim.Name
	events = appendConditionFixtureEvent(t, events, "ConditionWaitSatisfied", at, satisfied)
	cancelled := maps.Clone(record)
	cancelled["timer_kind"] = "condition_timeout"
	return appendConditionFixtureEvent(t, events, "TimerCancelled", at, cancelled)
}

func appendConditionFixtureEvent(t *testing.T, events []historyEvent, kind string, at time.Time, value map[string]any) []historyEvent {
	t.Helper()
	data, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return append(events, historyEvent{Sequence: len(events) + 1, Kind: kind, Recorded: at, Payload: data})
}

func TestTrackedConditionUpdateReplayCorpus(t *testing.T) {
	for _, name := range []string{"tracked-condition-settled-by-update", "tracked-condition-evaluation-after-update"} {
		t.Run(name, func(t *testing.T) { checkTrackedConditionReplay(t, name) })
	}
}

func checkTrackedConditionReplay(t *testing.T, name string) {
	t.Helper()
	data, err := os.ReadFile("../testdata/replay-regressions/" + name + ".json")
	if err != nil {
		t.Fatal(err)
	}
	var fixture struct {
		Workflow struct {
			workflowTurnProjection
			ConditionUpdateWait   string `json:"condition_update_wait"`
			ConditionUpdateSource string `json:"condition_update_source"`
		}
		History  []historyEvent
		Expected struct {
			Command          string
			Sequence         int
			Result           *int64
			ConditionReceipt int `json:"condition_receipt"`
		}
	}
	if err := json.Unmarshal(data, &fixture); err != nil || len(fixture.History) < 2 || len(fixture.Workflow.Turns) == 0 {
		t.Fatalf("invalid tracked condition fixture: %v", err)
	}
	type stateKey struct{}
	type approval struct {
		Value int64 `json:"value"`
	}
	run := bindHandler(RegistrationSite{}, func(ctx workflow.Context, _ durableworkflow.Unit) (int64, error) {
		count := new(int64)
		ctx = workflow.WithValue(ctx, stateKey{}, count)
		options := workflow.ConditionOptions{Key: "approval", Revision: "r1", Timeout: 15 * time.Second}
		ready, err := workflow.AwaitCondition(ctx, options, func() bool { return *count == 1 })
		if err != nil || !ready {
			return 0, err
		}
		if err := workflow.Sleep(ctx, time.Second); err != nil {
			return 0, err
		}
		return *count, nil
	})
	update := bindHandler(RegistrationSite{}, func(ctx workflow.Context, approved approval) (int64, error) {
		count := ctx.Value(stateKey{}).(*int64)
		*count += approved.Value
		return *count, nil
	})
	plan := &replayTurnPlan{projection: fixture.Workflow.workflowTurnProjection}
	author := fixture.Workflow.ConditionUpdateWait != ""
	if author {
		plan.current = &plan.projection.Turns[len(plan.projection.Turns)-1]
		plan.conditionUpdateWait = fixture.Workflow.ConditionUpdateWait
		plan.conditionUpdateSource = fixture.Workflow.ConditionUpdateSource
	}
	result, abandoned := runWorkflowReplay(t.Context(), fixture.History, fixture.History[1].Recorded,
		workflowUpdateTestInput(t), run, replayOptions{
			runID: "run-1", offline: !author, turnPlan: plan,
			conditionUpdateWait: fixture.Workflow.ConditionUpdateWait,
			updateHandlers:      map[string]registeredHandler[workflow.Context]{"approve": update},
		})
	if abandoned || result.err != nil || result.command == nil || result.command.Type != fixture.Expected.Command {
		t.Fatalf("tracked condition replay produced command=%+v, abandoned=%t, error=%v", result.command, abandoned, result.err)
	}
	if fixture.Expected.Result != nil &&
		(result.command.Result == nil || result.command.Result.Blob != encodeHistoryValue(t, *fixture.Expected.Result)) {
		t.Fatalf("tracked condition replay produced result %+v", result.command.Result)
	}
	if author && (result.command.Sequence != fixture.Expected.Sequence ||
		len(result.prefix) != 1 || result.prefix[0].Type != "resolve_condition_wait" ||
		result.prefix[0].ConditionID != fixture.Workflow.ConditionUpdateWait ||
		!result.prefix[0].Satisfied || result.prefix[0].InputReceipt != fixture.Expected.ConditionReceipt) {
		t.Fatalf("tracked condition evaluation produced prefix=%+v, command=%+v", result.prefix, result.command)
	}
}
