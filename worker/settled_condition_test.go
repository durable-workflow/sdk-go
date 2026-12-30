package worker

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/internal/transport"
	"go.durable-workflow.com/sdk/workflow"
)

// The Server can refuse the end of a condition that has a time limit. The
// worker finds that out before it runs a local activity or a side effect.
func TestAConditionsEndIsRecordedBeforeCodeRuns(t *testing.T) {
	for _, step := range []string{"local activity", "side effect"} {
		for _, limit := range []time.Duration{0, 5 * time.Second} {
			t.Run(fmt.Sprintf("%s, limit %s", step, limit), func(t *testing.T) {
				ran := false
				handler := bindHandler(RegistrationSite{}, func(ctx workflow.Context, _ string) (string, error) {
					options := workflow.ConditionOptions{Key: "ready", Revision: "v1", Timeout: limit}
					if _, err := workflow.AwaitCondition(ctx, options, func() bool { return true }); err != nil {
						return "", err
					}
					if step == "local activity" {
						_, err := workflow.CallLocalActivity(ctx, localRef, localInput{Order: "42"})
						return "", err
					}
					return workflow.SideEffect(ctx, func() (string, error) { ran = true; return "", nil })
				})
				opened := map[string]any{"sequence": 1, "condition_wait_id": "wait", "condition_key": "ready", "condition_definition_fingerprint": "revision:v1:v1"}
				if limit > 0 {
					opened["timeout_seconds"] = 5
				}
				payload, err := json.Marshal(opened)
				if err != nil {
					t.Fatal(err)
				}
				input, err := avro.Marshal("in")
				if err != nil {
					t.Fatal(err)
				}
				local := &unusedLocalRunner{t: t}
				history := append(scopeTestStart(), historyEvent{Sequence: 3, Kind: "ConditionWaitOpened", Payload: payload})
				result, _ := runWorkflowReplay(t.Context(), history, time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC), input, handler, replayOptions{runID: "run-1", local: local})
				intent := result.scopeIntent
				if limit == 0 {
					// The Server takes this end, so it costs no request.
					if intent != nil || !ran && local.runs != 1 {
						t.Fatalf("replay = %+v, ran %t and %d", result, ran, local.runs)
					}
					return
				}
				if ran || local.runs != 0 || intent == nil || intent.route != settleRoute || intent.start != 2 ||
					len(intent.checkpoint) != 1 || intent.checkpoint[0].Type != resolveConditionCommand || intent.checkpoint[0].Sequence != 1 {
					t.Fatalf("replay = %+v, ran %t and %d", result, ran, local.runs)
				}
			})
		}
	}
}

func TestARefusedConditionEndLeavesTheTaskToTheServer(t *testing.T) {
	var asked []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		asked = append(asked, request.URL.Path)
		w.WriteHeader(http.StatusConflict)
		_, _ = fmt.Fprint(w, `{"reason":"condition_wait_ended"}`)
	}))
	defer server.Close()
	client, err := transport.New(transport.Config{Endpoint: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	claim := &workflowClaim{TaskID: "task", RunID: "run", workflowFence: workflowFence{LeaseOwner: "worker", Attempt: 1}}
	result, _ := (&Registration{http: client}).replayScopes(t.Context(), "/task", claim, workflowHistoryPage{}, nil, nil,
		func(workflowHistoryPage, *cancellationReplay) (replayResult, bool) {
			return replayResult{scopeIntent: &scopeIntent{route: settleRoute, start: 2,
				checkpoint: []workflowCommand{{Type: resolveConditionCommand, Sequence: 1}}}}, false
		})
	if !result.skipReport || result.err != nil || len(asked) != 1 || asked[0] != "/task/cancellation-scopes/checkpoint" {
		t.Fatalf("result = %+v after %q", result, asked)
	}
}
