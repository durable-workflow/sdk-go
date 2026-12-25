package worker

import (
	"encoding/json"
	"errors"
	"testing"
	"time"

	"go.durable-workflow.com/sdk/workflow"
)

// A scope is cancelled while the workflow waits in it. Before the workflow
// hears of it, the scope around it is cancelled, too. A worker that takes the
// run over at that point, or repeats its task, first finishes the delivery
// that the Server has prepared. The outer scope's own comes at the next step.
func TestAPreparedDeliveryComesBeforeALaterOuterCancellation(t *testing.T) {
	t.Parallel()
	start := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	type recorded struct{ id, kind, payload string }
	requested := func(scope string) recorded {
		return recorded{"requested-" + scope, scopeRequestedEvent, `{"schema":"` + scopeRequestSchema + `","workflow_run_id":"run-1","scope_id":"` + scope + `",
			"request_id":"` + scope + `-request","cancellation":{"schema":"` + scopedContextSchema + `",
				"root_context":{"schema":"` + cancellationContextSchema + `","request_id":"` + scope + `-request","reason":"stop",
					"requested_at":"2026-12-14T12:00:00Z","cleanup_deadline_at":"2026-12-14T12:01:00Z"},
				"lineage":[{"scope_id":"` + scope + `","request_id":"` + scope + `-request","cleanup_deadline_at":"2026-12-14T12:01:00Z"}]}}`}
	}
	boundary := `"workflow_run_id":"run-1","scope_id":"inner","request_id":"inner-request","sequence":3,"call_kind":"timer"`
	prepared := recorded{"prepared", scopePreparedEvent, `{"schema":"` + scopePreparationSchema + `",` + boundary + `}`}
	stopped := recorded{"stopped", "TimerCancelled", `{"sequence":3,"timer_id":"timer-1","cancellation_scope_id":"inner",
		"cancellation_scope":{"schema":"` + scopedTimerStopSchema + `","scope_id":"inner"}}`}
	delivered := recorded{"delivered", scopeDeliveredEvent, `{"schema":"` + scopeDeliverySchema + `","preparation_history_event_id":"prepared",` + boundary + `}`}
	for name, test := range map[string]struct {
		events       []recorded
		route, scope string
		operation    int
	}{
		"prepared, then the outer request":           {[]recorded{requested("inner"), prepared, requested("outer")}, "deliver", "inner", 3},
		"the step has stopped, then the outer one":   {[]recorded{requested("inner"), prepared, stopped, requested("outer")}, "deliver", "inner", 3},
		"both requests, then the preparation":        {[]recorded{requested("inner"), requested("outer"), prepared}, "deliver", "inner", 3},
		"delivered, and the outer one at the next":   {[]recorded{requested("inner"), prepared, requested("outer"), stopped, delivered}, "prepare", "outer", 4},
		"both requests, and no preparation for them": {[]recorded{requested("inner"), requested("outer")}, "prepare", "outer", 3},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			history := append(scopeTestStart(), scopeOpened(t, 3, 1, "outer", rootScope, false), scopeOpened(t, 4, 2, "inner", "outer", false),
				historyEvent{ID: "timer", Sequence: 5, Kind: "TimerScheduled", Recorded: start, Payload: json.RawMessage(`{"sequence":3,"timer_id":"timer-1",
					"delay_seconds":60,"cancellation_scope_id":"inner"}`)})
			for _, event := range test.events {
				history = append(history, historyEvent{ID: event.id, Sequence: len(history) + 1, Kind: event.kind, Recorded: start.Add(time.Second), Payload: json.RawMessage(event.payload)})
			}
			result := runScopeWorkflow(t, history, replayOptions{}, func(ctx workflow.Context, _ *workflow.CancellationScope) error {
				err := workflow.WithCancellationScope(ctx, workflow.CancellationScopeOptions{}, func(ctx workflow.Context, _ *workflow.CancellationScope) error {
					return workflow.Sleep(ctx, time.Minute)
				})
				var cancelled *workflow.CancellationError
				if !errors.As(err, &cancelled) {
					return err // the workflow still waits in the inner scope
				}
				if cancelled.ScopeID != "inner" {
					t.Errorf("the inner scope ended with the cancellation of %s", cancelled.ScopeID)
				}
				return workflow.Sleep(ctx, time.Hour)
			})
			intent := result.scopeIntent
			if result.err != nil || intent == nil || intent.route != test.route || intent.scopeID != test.scope || intent.boundary.Operation != test.operation {
				t.Fatalf("intent = %+v, err = %v", intent, result.err)
			}
		})
	}
}
