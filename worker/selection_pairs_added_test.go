package worker

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/internal/historyexport"
	"go.durable-workflow.com/sdk/workflow"
)

// exportEvents returns the history events of a Native export.
func exportEvents(t *testing.T, export []byte) []map[string]any {
	t.Helper()
	decoded, err := historyexport.Decode(export)
	if err != nil {
		t.Fatal(err)
	}
	var events []map[string]any
	for _, raw := range decoded.(map[string]any)["history_events"].([]any) {
		events = append(events, raw.(map[string]any))
	}
	return events
}

func exportEventsOf(events []map[string]any, kind string) []map[string]any {
	var matched []map[string]any
	for _, event := range events {
		if event["type"] == kind {
			matched = append(matched, event)
		}
	}
	return matched
}

// exportNumber reads a number of a decoded export.
func exportNumber(value any) float64 {
	number, ok := value.(json.Number)
	if !ok {
		return -1
	}
	parsed, err := number.Float64()
	if err != nil {
		return -1
	}
	return parsed
}

// Native 3.67.0 records Select over a child and a timer with each winner,
// a child group and a timer, and a timer and a condition with each winner
// (#424). Each export is refused when the members are authored in the
// other order.
func TestNative367SelectionPairExportsReplay(t *testing.T) {
	for _, name := range pairsCases {
		t.Run(name, func(t *testing.T) {
			export := native367Export(t, "select-"+name)
			if err := ReplayExport(t.Context(), pairsRegistry(t, false), export); err != nil {
				t.Fatalf("replay: %v", err)
			}
			err := ReplayExport(t.Context(), pairsRegistry(t, true), export)
			var mismatch *ShapeMismatch
			if !errors.As(err, &mismatch) {
				t.Fatalf("replay with swapped members = %v", err)
			}
		})
	}
}

// The wire shapes the exports pin: each pair's winner, and the coordinates
// of a cancelled timer loser, at the selection's first or last command
// sequence.
func TestNative367SelectionPairExportsRecordTheWinner(t *testing.T) {
	for name, want := range map[string]struct {
		winner, resolution string
		index              float64
		cancelledAt        float64
	}{
		"child-beats-timer":     {"child", "ChildRunCompleted", 0, 2},
		"timer-beats-child":     {"timer", "TimerFired", 1, 0},
		"group-beats-timer":     {"group", "ChildRunCompleted", 0, 3},
		"timer-beats-condition": {"timer", "TimerFired", 0, 0},
		"condition-beats-timer": {"condition", "ConditionWaitSatisfied", 1, 1},
	} {
		t.Run(name, func(t *testing.T) {
			events := exportEvents(t, native367Export(t, "select-"+name))
			resolved := exportEventsOf(events, "SelectionResolved")
			if len(resolved) != 1 || len(exportEventsOf(events, "SelectionCandidateReady")) != 0 {
				t.Fatalf("selection resolutions = %v", resolved)
			}
			winner := resolved[0]["payload"].(map[string]any)
			if winner["operation_kind"] != want.winner || winner["resolution_event_type"] != want.resolution ||
				exportNumber(winner["member_index"]) != want.index {
				t.Fatalf("winner = %v", winner)
			}
			cancelled := exportEventsOf(events, "SelectionOperationCancelled")
			if want.cancelledAt == 0 {
				if len(cancelled) != 0 {
					t.Fatalf("a child or condition loser was cancelled: %v", cancelled)
				}
				return
			}
			if len(cancelled) != 1 || len(exportEventsOf(events, "TimerCancelled")) != 1 {
				t.Fatalf("timer loser cancellations = %v", cancelled)
			}
			receipt := cancelled[0]["payload"].(map[string]any)
			if receipt["operation_kind"] != "timer" || exportNumber(receipt["member_base_sequence"]) != want.cancelledAt || exportNumber(receipt["member_size"]) != 1 {
				t.Fatalf("timer loser receipt = %v", receipt)
			}
		})
	}
}

func TestNative367SelectionPairReplayRefusesChangedHistory(t *testing.T) {
	for name, test := range map[string]struct {
		export string
		edit   func(map[string]any)
	}{
		"a cancelled loser at another sequence": {"child-beats-timer", func(body map[string]any) {
			editEvent(body, "SelectionOperationCancelled", func(payload map[string]any) { payload["member_base_sequence"] = 1.0 })
		}},
		"a group winner of another size": {"group-beats-timer", func(body map[string]any) {
			editEvent(body, "SelectionResolved", func(payload map[string]any) { payload["member_size"] = 1.0 })
		}},
		"a timer winner that names another event": {"timer-beats-condition", func(body map[string]any) {
			editEvent(body, "SelectionResolved", func(payload map[string]any) { payload["resolution_event_type"] = "ConditionWaitSatisfied" })
		}},
	} {
		t.Run(name, func(t *testing.T) {
			changed := editScopeExport(t, native367Export(t, "select-"+test.export), test.edit)
			if err := ReplayExport(t.Context(), pairsRegistry(t, false), changed); err == nil {
				t.Fatal("replay accepted the changed selection history")
			}
		})
	}
}

// Native 3.67.0 records a scoped abandon activity (#424). Its delivery
// writes nothing for it. In before its result is recorded before the
// delivery and the await returns it; in after it is recorded later and the
// await returns the scope's cancellation; in open the run closes first and
// Native settles the activity with a run_closed ActivityCancelled.
func TestNative367ScopedAbandonExportsReplay(t *testing.T) {
	for _, name := range abandonCases {
		t.Run(name, func(t *testing.T) {
			export := native367Export(t, "scope-abandon-"+name)
			if err := ReplayExport(t.Context(), abandonRegistry(t, abandonScoped), export); err != nil {
				t.Fatalf("replay: %v", err)
			}
			events := exportEvents(t, export)
			first := map[string]float64{}
			for _, event := range events {
				if _, seen := first[event["type"].(string)]; !seen {
					first[event["type"].(string)] = exportNumber(event["sequence"])
				}
			}
			for _, stop := range exportEventsOf(events, "ActivityCancelled") {
				payload := stop["payload"].(map[string]any)
				if payload["cancellation_scope"] != nil || payload["cancellation_reason"] != "run_closed" || name != "open" {
					t.Fatalf("the abandoned activity was stopped: %v", payload)
				}
			}
			completed, delivered := first["ActivityCompleted"], first["CancellationScopeDelivered"]
			if delivered == 0 || (name == "before") != (completed != 0 && completed < delivered) {
				t.Fatalf("ActivityCompleted at %v, CancellationScopeDelivered at %v", completed, delivered)
			}
		})
	}
}

// The workflow tasks of the abandon exports, replayed as live claims. In
// before the claim delivers at the activity after its result is recorded,
// and then continues with that result. In after the result recorded after
// the delivery wakes the run, and its task finds nothing new to do.
func TestNative367ScopedAbandonClaims(t *testing.T) {
	capability := scopeCapability()
	capability.ActivityPolicies = append(capability.ActivityPolicies, "abandon")
	claim := func(name string) (deliveryFixture, []map[string]any) {
		path := "testdata/native-3.67.0-scope-abandon-" + name + "-export.json"
		fixture := loadClaimFixture(t, path, abandonRegistry(t, abandonScoped))
		fixture.options.cooperativeCancellation, fixture.options.cancellationScopes = true, capability
		fixture.options.scopeDelivery, fixture.options.timerSelection = true, true
		return fixture, exportEvents(t, native367Export(t, "scope-abandon-"+name))
	}
	at := func(events []map[string]any, kind string) int {
		return int(exportNumber(exportEventsOf(events, kind)[0]["sequence"]))
	}

	fixture, events := claim("before")
	delivering := fixture.replay(t, at(events, "CancellationScopeDelivered")-1, nil)
	if intent := delivering.scopeIntent; delivering.err != nil || intent == nil || intent.route != "deliver" ||
		intent.boundary.Operation != 2 || intent.boundary.Kind != "activity" {
		t.Fatalf("before the delivery: %+v (%v)", delivering, delivering.err)
	}
	delivered := fixture.replay(t, at(events, "CancellationScopeDelivered"), nil)
	if delivered.err != nil || delivered.command == nil || delivered.command.Type != "schedule_activity" ||
		delivered.command.ActivityType != abandonEcho.Name() || delivered.command.Sequence != 4 {
		t.Fatalf("after the delivery: %+v (%v)", delivered, delivered.err)
	}

	fixture, events = claim("after")
	woken := fixture.replay(t, at(events, "ActivityCompleted"), nil)
	if woken.err != nil || woken.command != nil || len(woken.prefix) != 0 || woken.scopeIntent != nil {
		t.Fatalf("the late result's task: %+v (%v)", woken, woken.err)
	}
}

func TestNative367ScopedAbandonReplayRefusesAChangedWorkflow(t *testing.T) {
	tryCancel := func(ctx workflow.Context, in abandonInput) (string, error) {
		err := workflow.WithCancellationScope(ctx, workflow.CancellationScopeOptions{}, func(ctx workflow.Context, _ *workflow.CancellationScope) error {
			_, err := workflow.CallActivityWithOptions(ctx, abandonSlow, in, workflow.ActivityOptions{
				CancellationPolicy: workflow.ActivityCancellationTryCancel, ScheduleToCloseTimeout: time.Minute,
				RetryPolicy: &workflow.ActivityRetryPolicy{MaxAttempts: 1},
			})
			return err
		})
		return "", err
	}
	for _, name := range abandonCases {
		t.Run(name, func(t *testing.T) {
			err := ReplayExport(t.Context(), abandonRegistry(t, tryCancel), native367Export(t, "scope-abandon-"+name))
			var mismatch *ShapeMismatch
			if !errors.As(err, &mismatch) {
				t.Fatalf("replay with try_cancel = %v", err)
			}
		})
	}
}

// swapEvents swaps the first adjacent pair of events of the two kinds, and
// their sequences.
func swapEvents(first, second string) func(map[string]any) {
	return func(body map[string]any) {
		events := body["history_events"].([]any)
		for index := range events[:len(events)-1] {
			left, right := events[index].(map[string]any), events[index+1].(map[string]any)
			if left["type"] == first && right["type"] == second {
				left["sequence"], right["sequence"] = right["sequence"], left["sequence"]
				events[index], events[index+1] = right, left
				return
			}
		}
		panic("no adjacent " + first + " and " + second)
	}
}

func TestNative367ScopedAbandonReplayRefusesChangedHistory(t *testing.T) {
	for name, test := range map[string]struct {
		export string
		edit   func(map[string]any)
	}{
		// The await would return the scope's cancellation, not the result.
		"an outcome moved after the delivery": {"before", swapEvents("ActivityCompleted", "CancellationScopeDelivered")},
		// The await would return the result, not the scope's cancellation.
		"an outcome moved before the delivery": {"after", func(body map[string]any) {
			swapEvents("SignalWaitOpened", "ActivityCompleted")(body)
			swapEvents("CancellationScopeDelivered", "ActivityCompleted")(body)
		}},
		"a scope fence on the abandoned activity": {"open", func(body map[string]any) {
			var scope any
			editEvent(body, "CancellationScopeDelivered", func(payload map[string]any) { scope = payload["scope_id"] })
			editEvent(body, "ActivityCancelled", func(payload map[string]any) {
				payload["cancellation_scope"] = map[string]any{"schema": scopedActivityStopSchema, "scope_id": scope}
			})
		}},
	} {
		t.Run(name, func(t *testing.T) {
			changed := editScopeExport(t, native367Export(t, "scope-abandon-"+test.export), test.edit)
			err := ReplayExport(t.Context(), abandonRegistry(t, abandonScoped), changed)
			if err == nil {
				t.Fatal("replay accepted the changed scope history")
			}
			t.Log(err)
		})
	}
}

// A selection pair that Native 3.67.0 added needs the Server's
// selection_member_pairs. Without it the pair is refused before any
// command, as on earlier Servers.
func TestSelectionAddedPairsNeedTheServerList(t *testing.T) {
	start := time.Date(2026, 12, 18, 0, 0, 0, 0, time.UTC)
	input, err := avro.Marshal(dw.Unit{})
	if err != nil {
		t.Fatal(err)
	}
	native := readSelectionPairs(json.RawMessage(`[["activity","timer"],["child","signal"],["child","condition"],` +
		`["group","signal"],["group","condition"],["signal","signal"],["child","timer"],["group","timer"],["timer","condition"]]`))
	original := readSelectionPairs(json.RawMessage(`[["activity","timer"],["child","signal"],["child","condition"],` +
		`["group","signal"],["group","condition"],["signal","signal"]]`))
	child := func(name string) *workflow.Future[string] {
		future, err := workflow.PrepareChildWorkflow(pairsChild, pairsInput{Case: name})
		if err != nil {
			panic(err)
		}
		return future
	}
	for name, test := range map[string]struct {
		members  func() []workflow.Awaitable
		commands []string
	}{
		"child and timer": {func() []workflow.Awaitable {
			return []workflow.Awaitable{child("a"), workflow.PrepareTimer(time.Second)}
		}, []string{"start_child_workflow", "start_timer"}},
		"timer and group": {func() []workflow.Awaitable {
			group, err := workflow.PrepareChildGroup(child("a"), child("b"))
			if err != nil {
				panic(err)
			}
			return []workflow.Awaitable{workflow.PrepareTimer(time.Second), group}
		}, []string{"start_timer", "start_child_workflow", "start_child_workflow"}},
		"condition and timer": {func() []workflow.Awaitable {
			condition, err := workflow.PrepareCondition(workflow.ConditionOptions{Key: "ready", Revision: "v1"}, func() bool { return false })
			if err != nil {
				panic(err)
			}
			return []workflow.Awaitable{condition, workflow.PrepareTimer(time.Second)}
		}, []string{"open_condition_wait", "start_timer"}},
	} {
		handler := bindHandler(RegistrationSite{}, func(ctx workflow.Context, _ dw.Unit) (string, error) {
			_, err := workflow.Select(ctx, test.members()...)
			return "", err
		})
		for _, refused := range []struct {
			label   string
			options replayOptions
		}{
			{"no list", replayOptions{timerSelection: true}},
			{"the original list", replayOptions{timerSelection: true, selectionPairs: original}},
			{"offline replay without the list", replayOptions{offline: true}},
		} {
			t.Run(name+" with "+refused.label, func(t *testing.T) {
				opened, _ := runWorkflowReplay(t.Context(), turnFixtureHistory("StartAccepted", "WorkflowStarted"), start, input, handler, refused.options)
				if len(opened.prefix) != 0 || opened.command != nil || !opened.workflowReturnedError || opened.err == nil ||
					!strings.Contains(opened.err.Error(), "selection_member_pairs") {
					t.Fatalf("Select = %+v (%v)", opened, opened.err)
				}
			})
		}
		t.Run(name+" with the Native 3.67.0 list", func(t *testing.T) {
			opened, _ := runWorkflowReplay(t.Context(), turnFixtureHistory("StartAccepted", "WorkflowStarted"), start, input, handler,
				replayOptions{timerSelection: true, selectionPairs: native})
			if opened.err != nil || len(opened.prefix) != len(test.commands) {
				t.Fatalf("Select = %+v (%v)", opened, opened.err)
			}
			id := fmt.Sprintf("select-calls:1:%d", len(test.commands))
			for index, command := range opened.prefix {
				frames := command.parallelGroup.Path
				if command.Type != test.commands[index] || command.Sequence != index+1 || len(frames) == 0 ||
					frames[0].ID != id || frames[0].Mode != "select" || frames[0].Kind != "mixed" {
					t.Fatalf("command %d = %+v", index, command)
				}
			}
		})
	}
}

func TestSelectionMemberPairsCapability(t *testing.T) {
	listed := func(raw string) selectionPairs { return readSelectionPairs(json.RawMessage(raw)) }
	for name, test := range map[string]struct {
		pairs selectionPairs
		lists map[string]bool
	}{
		"absent": {readSelectionPairs(nil), map[string]bool{"activity+timer": true, "timer+child": false, "signal+signal": true}},
		"null":   {listed("null"), map[string]bool{"child+condition": true, "condition+timer": false}},
		"listed in one order": {listed(`[["timer","condition"],["child","signal"]]`),
			map[string]bool{"condition+timer": true, "timer+condition": true, "signal+child": true, "activity+timer": false}},
		"malformed": {listed(`{"child":"timer"}`), map[string]bool{"activity+timer": false}},
		"unknown pairs": {listed(`[["timer","timer"],["activity"],["update","timer"]]`),
			map[string]bool{"timer+timer": false, "activity+timer": false}},
		"discovery without the list and a reply with it": {readSelectionPairs(nil).intersect(listed(`[["child","timer"],["activity","timer"]]`)),
			map[string]bool{"activity+timer": true, "child+timer": false}},
		"both lists": {listed(`[["child","timer"],["group","timer"]]`).intersect(listed(`[["timer","child"]]`)),
			map[string]bool{"child+timer": true, "timer+child": true, "group+timer": false}},
	} {
		t.Run(name, func(t *testing.T) {
			for pair, want := range test.lists {
				first, second, _ := strings.Cut(pair, "+")
				if got := test.pairs.lists(first, second); got != want {
					t.Errorf("lists(%s) = %t, want %t", pair, got, want)
				}
			}
		})
	}
	if readSelectionPairs(nil).intersect(nil) != nil {
		t.Fatal("two absent lists became a list")
	}
}

// A scoped abandon activity needs abandon in the Server's
// activity_cancellation_policies (Native 3.67.0).
func TestCancellationScopeAbandonActivityNeedsTheServerPolicy(t *testing.T) {
	history := append(scopeTestStart(), scopeOpened(t, 3, 1, "scope-1", rootScope, false))
	body := func(ctx workflow.Context, _ *workflow.CancellationScope) error {
		_, err := workflow.CallActivityWithOptions(ctx, scopeTestActivity, scopeTestInput{},
			workflow.ActivityOptions{CancellationPolicy: workflow.ActivityCancellationAbandon, ScheduleToCloseTimeout: time.Minute})
		return err
	}
	var refusal *workflow.CancellationScopeError
	for label, options := range map[string]replayOptions{
		"without abandon listed": {cooperativeCancellation: true, cancellationScopes: scopeCapability()},
		"offline":                {offline: true},
	} {
		refused := runScopeWorkflow(t, history, options, body)
		if !errors.As(refused.err, &refusal) || refusal.Reason != workflow.CancellationScopeActivityAbandonNotSupported || refused.command != nil {
			t.Fatalf("%s: %+v (%v)", label, refused, refused.err)
		}
	}
	capability := scopeCapability()
	capability.ActivityPolicies = append(capability.ActivityPolicies, "abandon")
	admitted := runScopeWorkflow(t, history, replayOptions{cooperativeCancellation: true, cancellationScopes: capability}, body)
	command := admitted.command
	if admitted.err != nil || command == nil || command.Type != "schedule_activity" || command.Sequence != 2 ||
		command.MemberScope != "scope-1" || command.CancellationPolicy != "abandon" || command.ActivityTimeouts.ScheduleToClose != 60 {
		t.Fatalf("with abandon listed: %+v (%v)", admitted, admitted.err)
	}
}
