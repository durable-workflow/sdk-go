package worker

import (
	"encoding/json"
	"errors"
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
					options := workflow.ConditionOptions{Key: "ready", Revision: "v1"}
					var err error
					if limit > 0 {
						_, err = workflow.AwaitConditionFor(ctx, limit, options, func() bool { return true })
					} else {
						err = workflow.AwaitCondition(ctx, options, func() bool { return true })
					}
					if err != nil {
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

// The Server can't record the outcome of a local activity behind a step that it
// refuses, and then the activity would run again on every try.
func TestNoLocalActivityRunsBehindAStepThatTheServerCanRefuse(t *testing.T) {
	local := func(ctx workflow.Context) error {
		_, err := workflow.CallLocalActivity(ctx, localRef, localInput{Order: "42"})
		return err
	}
	for name, test := range map[string]struct {
		step      func(workflow.Context) error
		refusable bool
	}{
		"nothing":          {func(workflow.Context) error { return nil }, false},
		"a local activity": {local, false},
		"a side effect": {func(ctx workflow.Context) error {
			_, err := workflow.SideEffect(ctx, func() (string, error) { return "", nil })
			return err
		}, false},
		"a patch": {func(ctx workflow.Context) error { workflow.Patched(ctx, "later"); return nil }, false},
		"a search attribute": {func(ctx workflow.Context) error {
			return workflow.UpsertSearchAttributes(ctx, workflow.SearchAttributeInt("a.b", 1))
		}, true},
		"a memo": {func(ctx workflow.Context) error {
			return workflow.UpsertMemo(ctx, map[string]any{"stage": "open"})
		}, true},
		"a stream": {func(ctx workflow.Context) error {
			return workflow.AppendStream(ctx, "progress", workflow.StreamItem{Payload: 1})
		}, true},
		"a new condition": {func(ctx workflow.Context) error {
			return workflow.AwaitCondition(ctx, workflow.ConditionOptions{Key: "ready", Revision: "v1"}, func() bool { return true })
		}, true},
	} {
		t.Run(name, func(t *testing.T) {
			handler := bindHandler(RegistrationSite{}, func(ctx workflow.Context, _ string) (string, error) {
				return "", errors.Join(test.step(ctx), local(ctx))
			})
			input, err := avro.Marshal("in")
			if err != nil {
				t.Fatal(err)
			}
			runner := &unusedLocalRunner{t: t}
			result, _ := runWorkflowReplay(t.Context(), scopeTestStart(), time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC), input, handler, replayOptions{runID: "run-1", streamIdentity: "task-1", local: runner})
			if intent := result.scopeIntent; (intent != nil) != test.refusable || (runner.runs == 0) != test.refusable {
				t.Fatalf("the activity ran %d times: %+v", runner.runs, result)
			}
		})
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
