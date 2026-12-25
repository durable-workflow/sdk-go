package worker

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"go.durable-workflow.com/sdk/internal/transport"
	"go.durable-workflow.com/sdk/workflow"
)

// From Server 3.79.0 on, the deadline in a scope's request is far away, so that a late delivery is still accepted. The end
// of the cleanup time stands in the delivery. The preparation can lack it: a local activity's request may have recorded it.
func TestAScopesCleanupDeadlineIsTheEndOfItsCleanupTime(t *testing.T) {
	t.Parallel()
	const requested, year, ends = "2026-12-14T12:00:00Z", "2027-12-14T12:00:00Z", "2026-12-14T12:10:30Z"
	const field = `,"cleanup_ends_at":"` + ends + `"`
	for name, test := range map[string]struct {
		deadline, recorded, prepared, delivered, want string
	}{
		"in both":                        {year, "2026-12-14T12:10:00Z", field, field, ends},
		"only in the delivery":           {year, "2026-12-14T12:10:00Z", "", field, ends},
		"only in the preparation":        {year, "2026-12-14T12:10:00Z", field, "", year},
		"only in the request":            {"2026-12-14T12:00:30Z", "2026-12-14T12:00:01Z", "", "", "2026-12-14T12:00:30Z"},
		"null in the delivery":           {"2026-12-14T12:00:30Z", "2026-12-14T12:00:01Z", "", `,"cleanup_ends_at":null`, "2026-12-14T12:00:30Z"},
		"delivered after the time ended": {"2026-12-14T12:00:30Z", "2026-12-14T12:10:00Z", field, field, ends},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			recorded, err := time.Parse(time.RFC3339, test.recorded)
			if err != nil {
				t.Fatal(err)
			}
			event := func(sequence int, id, kind, payload string) historyEvent {
				return historyEvent{ID: id, Sequence: sequence, Kind: kind, Recorded: recorded, Payload: json.RawMessage(payload)}
			}
			boundary := `"workflow_run_id":"run-1","scope_id":"scope-1","request_id":"request-1","sequence":3,"call_kind":"timer"`
			history := append(scopeTestStart(), scopeOpened(t, 3, 1, "scope-1", rootScope, false),
				event(4, "requested", scopeRequestedEvent, `{"schema":"`+scopeRequestSchema+`","workflow_run_id":"run-1","scope_id":"scope-1",
					"request_id":"request-1","cancellation":{"schema":"`+scopedContextSchema+`",
					"root_context":{"schema":"`+cancellationContextSchema+`","request_id":"request-1","reason":"done",
						"requested_at":"`+requested+`","cleanup_deadline_at":"`+test.deadline+`"},
					"lineage":[{"scope_id":"scope-1","request_id":"request-1","cleanup_deadline_at":"`+test.deadline+`"}]}}`),
				event(5, "step", scopeRequestStepEvent, `{"schema":"`+scopeRequestStepSchema+`","workflow_run_id":"run-1","scope_id":"scope-1",
					"request_id":"request-1","request_outcome":"accepted","sequence":2}`),
				event(6, "prepared", scopePreparedEvent, `{"schema":"`+scopePreparationSchema+`",`+boundary+test.prepared+`}`),
				event(7, "delivered", scopeDeliveredEvent, `{"schema":"`+scopeDeliverySchema+`","preparation_history_event_id":"prepared",`+boundary+test.delivered+`}`))
			var got []string
			result := runScopeWorkflow(t, history, replayOptions{}, func(ctx workflow.Context, scope *workflow.CancellationScope) error {
				if err := scope.Cancel(ctx, workflow.ScopeCancelOptions{Reason: "done"}); err != nil {
					return err
				}
				// The scope's next step ends with the same cancellation as the one that it was delivered at.
				for range 2 {
					var cancelled *workflow.CancellationError
					if err := workflow.Sleep(ctx, time.Minute); !errors.As(err, &cancelled) {
						return err
					}
					got = append(got, cancelled.CleanupDeadline.Format(time.RFC3339))
				}
				return nil
			})
			if result.err != nil || len(got) != 2 || got[0] != test.want || got[1] != test.want {
				t.Fatalf("deadlines = %v, want %s; err = %v", got, test.want, result.err)
			}
		})
	}
}

func TestAScopesDeliveryAsksForTheEndOfItsCleanupTime(t *testing.T) {
	t.Parallel()
	for route, want := range map[string]bool{"open": false, "prepare": true, "deliver": true} {
		t.Run(route, func(t *testing.T) {
			t.Parallel()
			var body map[string]any
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
				if err := json.NewDecoder(request.Body).Decode(&body); err != nil {
					t.Error(err)
				}
				w.WriteHeader(http.StatusConflict)
				_, _ = w.Write([]byte(`{"reason":"cancellation_scope_workflow_claim_mismatch"}`))
			}))
			defer server.Close()
			client, err := transport.New(transport.Config{Endpoint: server.URL})
			if err != nil {
				t.Fatal(err)
			}
			r := Registration{http: client}
			claim := &workflowClaim{TaskID: "task", RunID: "run", LeaseExpires: time.Now().Add(time.Minute)}
			if _, err := r.callScopeRoute(context.Background(), "/task", claim, workflowHistoryPage{}, &scopeIntent{route: route, scopeID: "scope-1"}); err == nil {
				t.Fatal("the refusal is lost")
			}
			if asks := body["accepts_cleanup_ends_at"] == true; asks != want || len(body) < 4 {
				t.Fatalf("asks = %t, body = %v", asks, body)
			}
		})
	}
}
