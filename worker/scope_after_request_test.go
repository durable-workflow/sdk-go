package worker

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"go.durable-workflow.com/sdk/internal/transport"
	"go.durable-workflow.com/sdk/workflow"
)

func pendingCancellation(delivery, refused int) *cancellationReplay {
	at := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	return &cancellationReplay{
		cause:   &workflow.CancellationError{RequestID: "request", RequestedAt: at, CleanupDeadline: at.Add(time.Hour), Cause: workflow.CancellationRequested},
		request: 2, requestAcceptedAt: at, delivery: delivery, scopeRefused: refused,
	}
}

func scopeNotActive(err error) bool {
	var refused *workflow.CancellationScopeError
	return errors.As(err, &refused) && refused.Reason == workflow.CancellationScopeRunNotActive
}

func TestAScopeAfterTheRunsCancellationRequest(t *testing.T) {
	t.Parallel()
	nothing := func(workflow.Context, *workflow.CancellationScope) error { return nil }
	enabled := func(cancel *cancellationReplay) replayOptions {
		return replayOptions{cooperativeCancellation: true, cancellationScopes: scopeCapability(), cancellation: cancel}
	}
	for name, test := range map[string]struct {
		options replayOptions
		asks    bool
	}{
		"before the delivery":        {enabled(pendingCancellation(0, 0)), true},
		"refused by the Server":      {enabled(pendingCancellation(0, 1)), false},
		"refused at an earlier step": {enabled(pendingCancellation(0, 7)), true},
		"on a Server without scopes": {replayOptions{cooperativeCancellation: true, cancellation: pendingCancellation(0, 0)}, false},
		"on replay without a Server": {replayOptions{cooperativeCancellation: true, cancellationScopes: scopeCapability(), cancellation: pendingCancellation(0, 0), offline: true}, false},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			result := runScopeWorkflow(t, scopeTestStart(), test.options, nothing)
			if test.asks {
				if result.err != nil || result.scopeIntent == nil || result.scopeIntent.route != "open" || result.scopeIntent.sequence != 1 {
					t.Fatalf("result = %+v, err = %v", result, result.err)
				}
			} else if !scopeNotActive(result.err) || result.scopeIntent != nil {
				t.Fatalf("result = %+v, err = %v", result, result.err)
			}
		})
	}
}

func TestARefusedScopeIsAskedForOnce(t *testing.T) {
	t.Parallel()
	for name, test := range map[string]struct {
		status     int
		reason     string
		replays    int
		checkpoint int
	}{
		"the run is not active": {http.StatusConflict, "cancellation_scope_run_not_active", 2, 0},
		"the checkpoint":        {http.StatusConflict, "cancellation_requested", 2, 1},
		"another refusal":       {http.StatusConflict, "cancellation_scope_workflow_claim_mismatch", 1, 0},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			requests := 0
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				requests++
				w.WriteHeader(test.status)
				_, _ = w.Write([]byte(`{"reason":"` + test.reason + `"}`))
			}))
			defer server.Close()
			client, err := transport.New(transport.Config{Endpoint: server.URL})
			if err != nil {
				t.Fatal(err)
			}
			r := Registration{http: client, cancellationScopes: scopeCapability()}
			claim := &workflowClaim{TaskID: "task", RunID: "run", LeaseExpires: time.Now().Add(time.Minute)}
			replays := 0
			result, _ := r.replayScopes(context.Background(), "/task", claim, workflowHistoryPage{}, pendingCancellation(0, 0), nil,
				func(_ workflowHistoryPage, cancel *cancellationReplay) (replayResult, bool) {
					if replays++; cancel.scopeRefused == 4 {
						return replayResult{command: &workflowCommand{Type: "complete_workflow"}}, false
					}
					return replayResult{scopeIntent: &scopeIntent{
						route: "open", sequence: 4, parent: rootScope, start: 3,
						checkpoint: []workflowCommand{{Type: "record_side_effect"}}[:test.checkpoint],
					}}, false
				})
			if requests != 1 || replays != test.replays || (result.err == nil) != (test.replays == 2) {
				t.Fatalf("requests=%d replays=%d result=%+v", requests, replays, result)
			}
		})
	}
}

func TestNoScopeIsAskedForAfterTheDelivery(t *testing.T) {
	t.Parallel()
	for delivery, asks := range map[int]bool{0: true, 3: false} {
		r := workflowReplay{
			cooperativeCancellation: true, cancellationScopes: scopeCapability(), cancellation: pendingCancellation(delivery, 0),
		}
		if r.canOpenPendingCancellation() != asks {
			t.Fatalf("delivery %d: asks = %v", delivery, !asks)
		}
	}
}
