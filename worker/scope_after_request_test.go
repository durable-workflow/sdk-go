package worker

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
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
		return replayOptions{cancellation: cancel}
	}
	for name, test := range map[string]struct {
		options replayOptions
		asks    bool
	}{
		"before the delivery":        {enabled(pendingCancellation(0, 0)), true},
		"in the cleanup":             {enabled(pendingCancellation(3, 0)), true},
		"refused by the Server":      {enabled(pendingCancellation(0, 1)), false},
		"refused at an earlier step": {enabled(pendingCancellation(0, 7)), true},
		"on replay without a Server": {replayOptions{cancellation: pendingCancellation(0, 0), offline: true}, false},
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
		"the checkpoint":        {http.StatusConflict, "cancellation_scope_run_not_active", 2, 1},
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
			r := Registration{http: client}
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

// What ran before the scope is recorded, or each new try would run it again.
func TestAScopeCheckpointThatCannotBeSentKeepsWhatRan(t *testing.T) {
	t.Parallel()
	large := &avroEnvelope{Codec: "avro", Blob: strings.Repeat("x", 100)}
	checkpoint := []workflowCommand{{Type: localActivityCommand}, {Type: "record_side_effect", Result: large}}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte(`{}`)) }))
	defer server.Close()
	client, err := transport.New(transport.Config{Endpoint: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	r := Registration{http: client, payloadLimits: workerPayloadLimits{PayloadBytes: 10}}
	result, _ := r.replayScopes(t.Context(), "/task", &workflowClaim{}, workflowHistoryPage{}, nil, nil,
		func(workflowHistoryPage, *cancellationReplay) (replayResult, bool) {
			return replayResult{scopeIntent: &scopeIntent{route: "open", checkpoint: checkpoint}}, false
		})
	if ran := result.ranLocally(); result.err == nil || len(ran.prefix) != 1 || ran.prefix[0].Type != localActivityCommand {
		t.Fatalf("ran = %+v, error = %v", ran, result.err)
	}
}

// Servers before 3.77.0 refused a scope in a cleanup. The step that the
// workflow took instead is in history.
func TestAScopeThatWasRefusedStaysRefusedOnReplay(t *testing.T) {
	t.Parallel()
	for _, delivery := range []int{0, 3} {
		r := workflowReplay{cancellation: pendingCancellation(delivery, 0), steps: make([]replayStep, 1)}
		if r.canOpenAfterRequest() {
			t.Fatalf("delivery %d: the worker asks for a scope before a recorded step", delivery)
		}
	}
}
