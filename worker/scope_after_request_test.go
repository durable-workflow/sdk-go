package worker

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"go.durable-workflow.com/sdk/internal/transport"
	"go.durable-workflow.com/sdk/workflow"
)

func pendingCancellation(delivery int) *cancellationReplay {
	at := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	return &cancellationReplay{
		cause:   &workflow.CancellationError{RequestID: "request", RequestedAt: at, CleanupDeadline: at.Add(time.Hour), Cause: workflow.CancellationRequested},
		request: 2, requestAcceptedAt: at, delivery: delivery,
	}
}

func TestAScopeAfterTheRunsCancellationRequest(t *testing.T) {
	t.Parallel()
	for name, delivery := range map[string]int{"before the delivery": 0, "in the cleanup": 3} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			result := runScopeWorkflow(t, scopeTestStart(), replayOptions{cancellation: pendingCancellation(delivery)},
				func(workflow.Context, *workflow.CancellationScope) error { return nil })
			if result.err != nil || result.scopeIntent == nil || result.scopeIntent.route != "open" || result.scopeIntent.sequence != 1 {
				t.Fatalf("result = %+v, err = %v", result, result.err)
			}
		})
	}
}

// The Server refuses a new scope once the time for the run's cleanup or the
// run's own time is over, and it is about to close the run. The task ends there.
func TestARefusedScopeEndsTheTask(t *testing.T) {
	t.Parallel()
	for _, checkpoint := range []int{0, 1} {
		requests, replays := 0, 0
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			requests++
			w.WriteHeader(http.StatusConflict)
			_, _ = w.Write([]byte(`{"reason":"cancellation_scope_run_not_active"}`))
		}))
		defer server.Close()
		client, err := transport.New(transport.Config{Endpoint: server.URL})
		if err != nil {
			t.Fatal(err)
		}
		r := Registration{http: client}
		claim := &workflowClaim{TaskID: "task", RunID: "run", LeaseExpires: time.Now().Add(time.Minute)}
		result, _ := r.replayScopes(t.Context(), "/task", claim, workflowHistoryPage{}, pendingCancellation(0), nil,
			func(workflowHistoryPage, *cancellationReplay) (replayResult, bool) {
				replays++
				return replayResult{scopeIntent: &scopeIntent{
					route: "open", sequence: 4, parent: rootScope, start: 3,
					checkpoint: []workflowCommand{{Type: "record_side_effect"}}[:checkpoint],
				}}, false
			})
		if requests != 1 || replays != 1 || result.err == nil {
			t.Fatalf("requests=%d replays=%d result=%+v", requests, replays, result)
		}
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
			return replayResult{scopeIntent: &scopeIntent{route: "open", start: 3, checkpoint: checkpoint}}, false
		})
	if result.err == nil || len(result.prefix) != 2 || result.start != 3 || !result.ranLocally() {
		t.Fatalf("result = %+v", result)
	}
}
