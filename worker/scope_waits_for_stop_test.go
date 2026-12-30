package worker

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"go.durable-workflow.com/sdk/internal/transport"
)

// A task that asked again until the activity had stopped would keep one of the
// worker's slots, and other runs would wait for it.
func TestATaskEndsWhileAnActivityOfItsCancelledScopeStops(t *testing.T) {
	asked := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		asked++
		_, _ = fmt.Fprint(w, `{"task_id":"task","prepared":true,"delivered":false,"reason":"cancellation_scope_activity_stop_not_acknowledged"}`)
	}))
	defer server.Close()
	client, err := transport.New(transport.Config{Endpoint: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	claim := &workflowClaim{TaskID: "task", RunID: "run", LeaseExpires: time.Now().Add(7 * time.Second),
		workflowFence: workflowFence{LeaseOwner: "worker", Attempt: 1}}
	result, abandoned := (&Registration{http: client}).replayScopes(t.Context(), "/task", claim, workflowHistoryPage{}, nil, nil,
		func(workflowHistoryPage, *cancellationReplay) (replayResult, bool) {
			return replayResult{scopeIntent: &scopeIntent{route: "deliver", scopeID: "scope", requestID: "request"}}, false
		})
	if result.err != nil || result.command != nil || len(result.prefix) != 0 || result.skipReport || abandoned || asked != 1 {
		t.Fatalf("result = %+v after %d requests", result, asked)
	}
}
