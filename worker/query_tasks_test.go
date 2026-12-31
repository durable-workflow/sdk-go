package worker

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	"go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/internal/transport"
	"go.durable-workflow.com/sdk/internal/workflowcontext"
	"go.durable-workflow.com/sdk/payload"
	"go.durable-workflow.com/sdk/workflow"
)

// A workflow that returns an error, such as its *workflow.CancellationError
// after the cleanup, still has a state to query.
func TestQueryReadsARunWhoseWorkflowReturnedAnError(t *testing.T) {
	t.Parallel()
	type stageKey struct{}
	start := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)
	query := durableworkflow.Query[durableworkflow.Unit, string]("stage")
	ref := durableworkflow.Workflow[durableworkflow.Unit, durableworkflow.Unit]("fixture.failed-query")
	var registry Registry
	if err := RegisterWorkflow(&registry, ref, func(ctx workflow.Context, _ durableworkflow.Unit) (durableworkflow.Unit, error) {
		stage := "waiting"
		ctx = workflow.WithValue(ctx, stageKey{}, &stage)
		if err := workflow.Sleep(ctx, time.Second); err != nil {
			return durableworkflow.Unit{}, err
		}
		stage = "failed"
		return durableworkflow.Unit{}, errors.New("the order failed")
	}); err != nil {
		t.Fatal(err)
	}
	if err := RegisterQuery(&registry, ref, query, func(ctx workflow.ReadOnlyContext, _ durableworkflow.Unit) (string, error) {
		return *ctx.Value(stageKey{}).(*string), nil
	}); err != nil {
		t.Fatal(err)
	}
	decl, err := registry.declaration()
	if err != nil {
		t.Fatal(err)
	}
	worker := Registration{queries: decl.QueryHandlers, workflows: decl.WorkflowHandlers}
	arguments, err := json.Marshal(avroEnvelope{Codec: "avro", Blob: encodeHistoryValue(t, []any{durableworkflow.Unit{}})})
	if err != nil {
		t.Fatal(err)
	}
	history := []historyEvent{
		{Sequence: 1, Kind: "StartAccepted"}, {Sequence: 2, Kind: "WorkflowStarted"},
		timerEvent(3, "TimerScheduled", 1, "timer-1", 1, start),
		timerEvent(4, "TimerFired", 1, "timer-1", 1, start.Add(time.Second)),
		{Sequence: 5, Kind: "WorkflowFailed", Recorded: start.Add(2 * time.Second)},
	}
	for events, want := range map[int]string{3: "waiting", 4: "failed", 5: "failed"} {
		frame, fault, abandoned := worker.executeQuery(t.Context(), &queryClaim{
			Name: query.Name(), QueryArguments: arguments,
			workflowObservation: workflowObservation{
				Run: "run-1", Workflow: ref.Name(), Codec: "avro",
				Clock: replayClock{
					Schema: "durable-workflow.worker-replay-clock/v1", Source: "run_started_at", RunID: "run-1", Start: start,
				},
				WorkflowArguments: arguments, LastSequence: events, History: history[:events],
			},
		})
		if fault != nil || abandoned {
			t.Fatalf("query after event %d: %v, abandoned=%t", events, fault, abandoned)
		}
		var stage string
		if err := avro.Unmarshal(frame, &stage); err != nil {
			t.Fatal(err)
		}
		if stage != want {
			t.Fatalf("stage after event %d = %q, want %q", events, stage, want)
		}
	}
}

func TestQueryReadsWorkflowContextAtItsHistoryCut(t *testing.T) {
	type phaseKey struct{}
	type scopeKey struct{}
	type observation struct {
		Time  string
		Phase string
		Scope string
	}
	start := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	wake := start.Add(time.Second)
	query := durableworkflow.Query[durableworkflow.Unit, observation]("observe")
	ref := durableworkflow.Workflow[durableworkflow.Unit, durableworkflow.Unit]("fixture.query")
	var registry Registry
	if err := RegisterWorkflow(&registry, ref, func(ctx workflow.Context, _ durableworkflow.Unit) (durableworkflow.Unit, error) {
		ctx = workflow.WithValue(ctx, scopeKey{}, "workflow")
		ctx = workflow.WithValue(ctx, phaseKey{}, "waiting")
		defer func() { _ = workflow.Sleep(workflow.WithValue(ctx, phaseKey{}, "unwinding"), time.Second) }()
		if err := workflow.Sleep(ctx, time.Second); err != nil {
			return durableworkflow.Unit{}, err
		}
		ctx = workflow.WithValue(ctx, phaseKey{}, "resumed")
		return durableworkflow.Unit{}, workflow.Sleep(ctx, time.Second)
	}); err != nil {
		t.Fatal(err)
	}
	if err := RegisterQuery(&registry, ref, query, func(ctx workflow.ReadOnlyContext, _ durableworkflow.Unit) (observation, error) {
		phase, _ := ctx.Value(phaseKey{}).(string)
		scope, _ := ctx.Value(scopeKey{}).(string)
		return observation{Time: ctx.Now().Format(time.RFC3339Nano), Phase: phase, Scope: scope}, nil
	}); err != nil {
		t.Fatal(err)
	}
	decl, err := registry.declaration()
	if err != nil {
		t.Fatal(err)
	}
	worker := Registration{queries: decl.QueryHandlers, workflows: decl.WorkflowHandlers}
	arguments, err := json.Marshal(avroEnvelope{Codec: "avro", Blob: encodeHistoryValue(t, []any{durableworkflow.Unit{}})})
	if err != nil {
		t.Fatal(err)
	}
	task := &queryClaim{
		Name: query.Name(), QueryArguments: arguments,
		workflowObservation: workflowObservation{
			Run: "run-1", Workflow: ref.Name(), Codec: "avro",
			Clock: replayClock{
				Schema: "durable-workflow.worker-replay-clock/v1", Source: "run_started_at", RunID: "run-1", Start: start,
			},
			WorkflowArguments: arguments, LastSequence: 4,
			History: []historyEvent{
				{Sequence: 1, Kind: "StartAccepted"}, {Sequence: 2, Kind: "WorkflowStarted"},
				timerEvent(3, "TimerScheduled", 1, "timer-1", 1, start),
				timerEvent(4, "TimerFired", 1, "timer-1", 1, wake),
			},
		},
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	checkObservation := func(t *testing.T, frame []byte, at time.Time, phase string) {
		t.Helper()
		var got observation
		if err := avro.Unmarshal(frame, &got); err != nil {
			t.Fatal(err)
		}
		want := observation{Time: at.Format(time.RFC3339Nano), Phase: phase, Scope: "workflow"}
		if got != want {
			t.Fatalf("query observation = %+v, want %+v", got, want)
		}
	}
	for _, terminal := range []string{"", "WorkflowCompleted", "WorkflowFailed", "WorkflowContinuedAsNew",
		"WorkflowTerminated", "WorkflowTimedOut", "WorkflowCancelled"} {
		t.Run(terminal, func(t *testing.T) {
			claim := *task
			if terminal != "" {
				claim.LastSequence++
				claim.History = append(claim.History, historyEvent{Sequence: claim.LastSequence, Kind: terminal, Recorded: wake.Add(time.Second)})
			}
			frame, err, abandoned := worker.executeQuery(ctx, &claim)
			if err != nil || abandoned {
				t.Fatalf("query replay failed: %v, abandoned=%t", err, abandoned)
			}
			checkObservation(t, frame, wake, "resumed")
		})
	}
	t.Run("protected query binds its retained contract", func(t *testing.T) {
		protector := replayFixtureProtector{frames: make(map[payload.Boundary][]byte)}
		protectedWorker := Registration{
			queries: decl.QueryHandlers, workflows: decl.WorkflowHandlers, namespace: replayFixtureNamespace,
			payloadCodec:         payload.Codec{Protector: &protector, AllowPlainRead: true},
			workflowFingerprints: map[string]string{ref.Name(): "revision:v1:observation"},
		}
		claim := *task
		requireBuildMatch := true
		fingerprint := "revision:v1:observation"
		contract := goQueryContract(query.Name())
		claim.Protected = &protectedQuery{
			Contract: &contract, RequireBuildMatch: &requireBuildMatch, Fingerprint: &fingerprint,
		}
		var envelope avroEnvelope
		if err := json.Unmarshal(claim.QueryArguments, &envelope); err != nil {
			t.Fatal(err)
		}
		envelope.Blob = protector.frame(t, payload.QueryInput, envelope.Blob)
		wire, err := json.Marshal(envelope)
		if err != nil {
			t.Fatal(err)
		}
		claim.QueryArguments = wire
		frame, fault, abandoned := protectedWorker.executeQuery(ctx, &claim)
		if fault != nil || abandoned {
			t.Fatalf("protected query failed: %v, abandoned=%t", fault, abandoned)
		}
		checkObservation(t, frame, wake, "resumed")

		claim.QueryArguments = claim.WorkflowArguments
		_, fault, abandoned = protectedWorker.executeQuery(ctx, &claim)
		if fault == nil || fault.Reason != "query_payload_decode_failed" || abandoned {
			t.Fatalf("plain input entered a protected query: %v", fault)
		}

		claim.QueryArguments = wire
		// The run started before a worker registered.
		claim.Protected.Contract = nil
		frame, fault, abandoned = protectedWorker.executeQuery(ctx, &claim)
		if fault != nil || abandoned {
			t.Fatalf("protected query without a recorded contract failed: %v, abandoned=%t", fault, abandoned)
		}
		checkObservation(t, frame, wake, "resumed")

		fingerprint = "revision:v1:different"
		_, fault, abandoned = protectedWorker.executeQuery(ctx, &claim)
		if fault == nil || fault.Reason != "query_rejected" || abandoned {
			t.Fatalf("changed fingerprint entered a protected query: %v", fault)
		}

		fingerprint = "revision:v1:observation"
		protectedWorker.buildID = "build-v2"
		matchingBuild := "build-v2"
		claim.Protected.Build = &matchingBuild
		frame, fault, abandoned = protectedWorker.executeQuery(ctx, &claim)
		if fault != nil || abandoned {
			t.Fatalf("protected query with matching build ID failed: %v, abandoned=%t", fault, abandoned)
		}
		checkObservation(t, frame, wake, "resumed")

		otherBuild := "build-v1"
		claim.Protected.Build = &otherBuild
		_, fault, abandoned = protectedWorker.executeQuery(ctx, &claim)
		if fault == nil || fault.Reason != "query_rejected" || abandoned {
			t.Fatalf("mismatched build ID entered a protected query: %v", fault)
		}

		claim.Protected.Build = nil
		_, fault, abandoned = protectedWorker.executeQuery(ctx, &claim)
		if fault == nil || fault.Reason != "query_rejected" || abandoned {
			t.Fatalf("unset build ID entered a versioned worker's protected query: %v", fault)
		}
	})
	t.Run("turn projection without turn features replays plain history", func(t *testing.T) {
		// #334: Native projects turns onto queries for any flag reader once
		// the run has a turn row. Workflow tasks replay this history without
		// a turn plan, so the query must too, and not refuse it.
		reader := Registration{queries: decl.QueryHandlers, workflows: decl.WorkflowHandlers}
		end := 3
		for _, terminal := range []string{"", "WorkflowCompleted"} {
			claim := *task
			claim.Turns = []workflowTaskTurn{{Sequence: 1, HistoryStart: 2, HistoryEnd: &end}, {Sequence: 2, HistoryStart: 4}}
			claim.Inputs = []workflowTaskTurnInput{}
			if terminal != "" {
				claim.LastSequence++
				claim.History = append(slices.Clone(claim.History), historyEvent{Sequence: claim.LastSequence, Kind: terminal, Recorded: wake.Add(time.Second)})
			}
			frame, fault, abandoned := reader.executeQuery(ctx, &claim)
			if fault != nil || abandoned {
				t.Fatalf("query refused a turn projection it does not need (%q): %v, abandoned=%t", terminal, fault, abandoned)
			}
			checkObservation(t, frame, wake, "resumed")
		}
	})
}

func TestQueryUsesTheBehaviorFlagsOfItsSnapshotTurn(t *testing.T) {
	start := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	query := durableworkflow.Query[durableworkflow.Unit, string]("state")
	ref := durableworkflow.Workflow[durableworkflow.Unit, durableworkflow.Unit]("fixture.query")
	var registry Registry
	var workflowCalls, queryCalls atomic.Int32
	if err := RegisterWorkflow(&registry, ref, func(ctx workflow.Context, _ durableworkflow.Unit) (durableworkflow.Unit, error) {
		workflowCalls.Add(1)
		return durableworkflow.Unit{}, workflow.Sleep(ctx, time.Second)
	}); err != nil {
		t.Fatal(err)
	}
	if err := RegisterQuery(&registry, ref, query, func(workflow.ReadOnlyContext, durableworkflow.Unit) (string, error) {
		queryCalls.Add(1)
		return "waiting", nil
	}); err != nil {
		t.Fatal(err)
	}
	decl, err := registry.declaration()
	if err != nil {
		t.Fatal(err)
	}
	worker := Registration{queries: decl.QueryHandlers, workflows: decl.WorkflowHandlers}
	arguments, err := json.Marshal(avroEnvelope{Codec: "avro", Blob: encodeHistoryValue(t, []any{durableworkflow.Unit{}})})
	if err != nil {
		t.Fatal(err)
	}
	end := 4
	task := &queryClaim{
		Name: query.Name(), QueryArguments: arguments,
		workflowObservation: workflowObservation{
			Run: "run-1", Workflow: ref.Name(), Codec: "avro",
			Clock: replayClock{
				Schema: "durable-workflow.worker-replay-clock/v1", Source: "run_started_at", RunID: "run-1", Start: start,
			},
			WorkflowArguments: arguments, LastSequence: end,
			History: []historyEvent{
				{Sequence: 1, Kind: "StartAccepted"}, {Sequence: 2, Kind: "WorkflowStarted"},
				timerEvent(3, "TimerScheduled", 1, "timer-1", 1, start),
				{Sequence: 4, Kind: sdkBehaviorFlagActivation, Recorded: start, Payload: json.RawMessage(`{
				"schema_version":1,"turn_sequence":1,"effective_history_sequence":4,"added_sdk_behavior_flags":["go.fixture.future"]
			}`)},
			},
			workflowTurnProjection: workflowTurnProjection{
				Turns:  []workflowTaskTurn{{Sequence: 1, HistoryStart: 2, HistoryEnd: &end}},
				Inputs: []workflowTaskTurnInput{},
			},
		},
	}
	frame, fault, abandoned := worker.executeQuery(t.Context(), task)
	if fault != nil || abandoned || base64.StdEncoding.EncodeToString(frame) != encodeHistoryValue(t, "waiting") {
		t.Fatalf("the emitter snapshot should use its inherited behavior: %v, abandoned=%t", fault, abandoned)
	}
	task.Turns = append(task.Turns, workflowTaskTurn{Sequence: 2, HistoryStart: end})
	_, fault, abandoned = worker.executeQuery(t.Context(), task)
	var unsupported *unsupportedBehaviorFlag
	if fault == nil || abandoned || !errors.As(fault, &unsupported) || unsupported.id != "go.fixture.future" || unsupported.turn != 2 {
		t.Fatalf("the successor snapshot should refuse its unknown flag: %v, abandoned=%t", fault, abandoned)
	}
	if workflowCalls.Load() != 1 || queryCalls.Load() != 1 {
		t.Fatalf("the successor snapshot invoked callbacks: workflow=%d query=%d", workflowCalls.Load(), queryCalls.Load())
	}
}

func TestQueryReportRetryRequiresMatchingTerminalReceipt(t *testing.T) {
	for _, tc := range []struct {
		name, action, outcome, recorded string
		protected, unavailable          bool
		foreignAttempt                  bool
		wantReports                     int32
		wantCode                        string
	}{
		{name: "acknowledged", action: "complete", outcome: "completed", recorded: "true", protected: true, wantReports: 1},
		{name: "retained completion", action: "complete", outcome: "completed", recorded: "false", protected: true, unavailable: true, wantReports: 2},
		{name: "retained failure", action: "fail", outcome: "failed", recorded: "false", protected: true, unavailable: true, wantReports: 2},
		{name: "missing recording status", action: "complete", outcome: "completed", protected: true, unavailable: true, wantReports: 2, wantCode: "invalid_query_receipt"},
		{name: "different attempt", action: "complete", outcome: "completed", recorded: "false", protected: true, unavailable: true, foreignAttempt: true, wantReports: 2, wantCode: "invalid_query_receipt"},
		{name: "initial duplicate", action: "complete", outcome: "completed", recorded: "false", protected: true, wantReports: 1, wantCode: "invalid_query_receipt"},
		{name: "ordinary report", action: "complete", outcome: "completed", unavailable: true, wantReports: 1, wantCode: "try_again"},
		{name: "released query", action: "fail", outcome: "released", protected: true, unavailable: true, wantReports: 1, wantCode: "try_again"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			claim := queryClaim{ID: "query-1", queryFence: queryFence{LeaseOwner: "worker", Attempt: 2}}
			if tc.protected {
				claim.Protected = &protectedQuery{}
			}
			request := queryReport{queryFence: claim.queryFence}
			if tc.action == "complete" {
				request.Result = &avroEnvelope{Codec: "avro", Blob: "fixture"}
			} else {
				request.Failure = newQueryFailure("query_rejected", "Go query handler failed", nil)
			}
			body, err := json.Marshal(request)
			if err != nil {
				t.Fatal(err)
			}
			var reports atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				wire, err := io.ReadAll(r.Body)
				if err != nil || string(wire) != string(body) || r.Method != http.MethodPost ||
					r.URL.Path != queryTaskPath+"/query-1/"+tc.action {
					t.Error("query report changed the route, fence, or payload")
				}
				if reports.Add(1) == 1 && tc.unavailable {
					w.WriteHeader(http.StatusServiceUnavailable)
					_, _ = io.WriteString(w, `{"reason":"try_again"}`)
					return
				}
				attempt := claim.Attempt
				if tc.foreignAttempt {
					attempt++
				}
				receipt := map[string]any{"query_task_id": claim.ID, "query_task_attempt": attempt, "outcome": tc.outcome}
				if tc.recorded != "" {
					receipt["recorded"] = json.RawMessage(tc.recorded)
				}
				_ = json.NewEncoder(w).Encode(receipt)
			}))
			defer server.Close()
			client, err := transport.New(transport.Config{Endpoint: server.URL})
			if err != nil {
				t.Fatal(err)
			}
			registration := Registration{http: client, protectedQueries: tc.protected}
			err = registration.sendQueryReport(t.Context(), &claim, tc.action, tc.outcome, request)
			var refusal *transport.Error
			if tc.wantCode == "" {
				if err != nil {
					t.Fatal(err)
				}
			} else if !errors.As(err, &refusal) || refusal.Code != tc.wantCode {
				t.Fatalf("query report error = %v, want %s", err, tc.wantCode)
			}
			if got := reports.Load(); got != tc.wantReports {
				t.Fatalf("sent %d reports, want %d", got, tc.wantReports)
			}
		})
	}
}

func TestRunOneQueryReportsFencedResultsAndFailures(t *testing.T) {
	const queryName = "state"
	type queryInput struct{ N int8 }
	longMessage := "a" + strings.Repeat("é", 3000)
	for _, tc := range []struct {
		name          string
		reason        string
		message       string
		transportCode string
		protected     bool
		limit         int
	}{
		{name: "complete"},
		{name: "protected complete", protected: true},
		{name: "protected frame exceeds limit", protected: true, limit: 6,
			reason: "query_result_exceeds_budget", message: "the query's result is 120 bytes and exceeds the Server's limit of 6 bytes"},
		{name: "protected body exceeds limit", protected: true, limit: 130,
			reason: "query_result_exceeds_budget", message: "the query's result is 211 bytes and exceeds the Server's limit of 130 bytes"},
		{name: "protected handler error", protected: true,
			reason: "query_rejected", message: "Go query handler failed"},
		{name: "empty workflow arguments"},
		{name: "negotiated flag reader"},
		{name: "wrong receipt", transportCode: "invalid_query_receipt"},
		{name: "wrong owner", transportCode: "invalid_query_claim"},
		{name: "unknown query", reason: "rejected_unknown_query", message: "Go query is not registered"},
		{name: "invalid envelope", reason: "query_payload_decode_failed", message: "Go query arguments could not be decoded"},
		{name: "wrong input type", reason: "query_payload_decode_failed", message: "Go query arguments could not be decoded"},
		{name: "invalid clock", reason: "query_rejected", message: "Go query could not replay workflow history"},
		{name: "invalid workflow input", reason: "query_rejected", message: "Go query could not replay workflow history"},
		{name: "invalid history", reason: "query_rejected", message: "Go query could not replay workflow history"},
		{name: "panic", reason: "query_rejected", message: "Go query handler panicked"},
		{name: "handler error", reason: "query_rejected", message: longMessage[:4095]},
		{name: "invalid output", reason: "query_rejected", message: "Go query result could not be encoded"},
		{name: "advertised limit", reason: "query_result_exceeds_budget", message: "the query's result is 284 bytes and exceeds the Server's limit of 180 bytes"},
		{name: "server limit", reason: "query_result_exceeds_budget", message: "Go query result exceeds the Server limit"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			base := newWorkflowClaimFixture(t)
			claim := queryClaim{
				queryFence: queryFence{LeaseOwner: "owner", Attempt: 2}, ID: "query-1", Name: queryName,
				Deadline: base.LeaseExpires, Lease: base.LeaseExpires,
				workflowObservation: workflowObservation{
					Run: base.RunID, Workflow: base.Type, Codec: base.PayloadCodec,
					WorkflowArguments: base.Arguments, History: base.Events, LastSequence: base.LastSequence, Clock: base.Clock,
				},
				QueryArguments: json.RawMessage(`"` + encodeHistoryValue(t, []any{queryInput{N: 5}}) + `"`),
			}
			switch tc.name {
			case "empty workflow arguments":
				claim.WorkflowArguments = json.RawMessage(`"wwHioz3/VYAiNwwA"`)
			case "wrong owner":
				claim.LeaseOwner = "other"
			case "unknown query":
				claim.Name = "absent"
			case "invalid envelope":
				claim.QueryArguments = json.RawMessage(`"invalid"`)
			case "wrong input type":
				claim.QueryArguments = json.RawMessage(`"` + encodeHistoryValue(t, []any{map[string]int64{"N": 300}}) + `"`)
			case "invalid clock":
				claim.Clock.RunID = "other"
			case "invalid workflow input":
				claim.WorkflowArguments = json.RawMessage(`"invalid"`)
			case "invalid history":
				claim.History = append(claim.History, historyEvent{Sequence: 3, Kind: "OtherEvent", Payload: json.RawMessage(`{}`)})
				claim.LastSequence = 3
			}

			wantComplete := tc.reason == "" && tc.name != "wrong owner" || tc.name == "server limit"
			wantFail := tc.reason != ""
			var complete, failed atomic.Bool
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
				if request.Method != http.MethodPost || request.Header.Get(protocolHeader) != workflowTurnsProtocol {
					t.Error("query request did not use the worker protocol")
				}
				switch request.URL.Path {
				case queryTaskPath + "/poll":
					_ = json.NewEncoder(w).Encode(map[string]any{"task": claim})
				case queryTaskPath + "/query-1/complete":
					if complete.Swap(true) {
						t.Error("query was completed twice")
					}
					var body struct {
						queryReport
						Projection json.RawMessage `json:"result"`
					}
					err := json.NewDecoder(request.Body).Decode(&body)
					if err != nil || body.queryFence != claim.queryFence || body.Failure != nil || body.Result == nil ||
						body.Result.Codec != "avro" || body.Projection != nil {
						t.Error("invalid fenced query completion")
					} else if tc.protected {
						frame, err := base64.StdEncoding.DecodeString(body.Result.Blob)
						if err != nil || !avro.IsProtectedValue(frame) {
							t.Error("query result is missing the protected Avro frame")
						}
					} else if body.Result.Blob != encodeHistoryValue(t, int8(5)) {
						t.Error("incorrect query result")
					}
					if tc.name == "server limit" {
						w.WriteHeader(http.StatusRequestEntityTooLarge)
						_, _ = io.WriteString(w, `{"reason":"query_result_exceeds_budget"}`)
						return
					}
					if tc.name == "wrong receipt" {
						_, _ = io.WriteString(w, `{"query_task_id":"query-2","query_task_attempt":2,"outcome":"completed","recorded":true}`)
						return
					}
					_, _ = io.WriteString(w, `{"query_task_id":"query-1","query_task_attempt":2,"outcome":"completed","recorded":true}`)
				case queryTaskPath + "/query-1/fail":
					if failed.Swap(true) {
						t.Error("query failure was reported twice")
					}
					var body struct {
						queryFence
						Failure struct {
							Type    string `json:"type"`
							Reason  string `json:"reason"`
							Message string `json:"message"`
						} `json:"failure"`
					}
					err := json.NewDecoder(request.Body).Decode(&body)
					if err != nil || body.queryFence != claim.queryFence || body.Failure.Type != "GoQueryFailure" ||
						body.Failure.Reason != tc.reason || body.Failure.Message != tc.message || !utf8.ValidString(body.Failure.Message) {
						t.Errorf("invalid fenced query failure, reason=%q, message %q", body.Failure.Reason, body.Failure.Message)
					}
					_, _ = io.WriteString(w, `{"query_task_id":"query-1","query_task_attempt":2,"outcome":"failed","recorded":true}`)
				default:
					t.Errorf("unexpected query route %s", request.URL.Path)
					w.WriteHeader(http.StatusNotFound)
				}
			}))
			defer server.Close()
			client, err := transport.New(transport.Config{Endpoint: server.URL})
			if err != nil {
				t.Fatal(err)
			}
			var registration Registration
			handler := bindHandler(RegistrationSite{}, func(_ workflow.ReadOnlyContext, in queryInput) (any, error) {
				if !registration.queryBusy.Load() {
					t.Error("a running query reported an idle slot")
				}
				switch tc.name {
				case "panic":
					panic("fixture detail")
				case "handler error", "protected handler error":
					return nil, errors.New(longMessage)
				case "invalid output":
					return math.NaN(), nil
				case "advertised limit":
					return strings.Repeat("x", 200), nil
				}
				return in.N, nil
			})
			recorder := &metricRecorder{}
			registration = Registration{
				http: client, workerID: "owner", taskQueue: "queue", querySlot: make(chan struct{}, 1),
				metrics: recorder,
				queries: map[string]map[string]registeredHandler[workflow.ReadOnlyContext]{base.Type: {queryName: handler}},
				workflows: map[string]registeredHandler[workflow.Context]{base.Type: bindHandler(RegistrationSite{},
					func(workflow.Context, durableworkflow.Unit) (durableworkflow.Unit, error) {
						return durableworkflow.Unit{}, nil
					})},
			}
			if tc.name == "advertised limit" {
				registration.payloadLimits.PayloadBytes = 180
			}
			protector := &commandPayloadProtector{}
			if tc.protected {
				registration.namespace = "Registered.Namespace"
				registration.payloadCodec = payload.Codec{Protector: protector, AllowPlainRead: true}
				registration.payloadLimits.PayloadBytes = tc.limit
			}
			worked, err := registration.RunOneQuery(t.Context())
			var wantContexts []payload.Context
			if tc.protected && (wantComplete || tc.limit != 0) {
				wantContexts = []payload.Context{{Namespace: registration.namespace, Boundary: payload.QueryResult}}
			}
			if !slices.Equal(protector.contexts, wantContexts) {
				t.Fatalf("unexpected query seal contexts: %v", protector.contexts)
			}
			if registration.queryBusy.Load() {
				t.Fatal("query slot stayed occupied after reporting the result")
			}
			if !worked || complete.Load() != wantComplete || failed.Load() != wantFail {
				t.Fatalf("worked=%t complete=%t failed=%t", worked, complete.Load(), failed.Load())
			}
			if tc.transportCode != "" {
				var refusal *transport.Error
				if !errors.As(err, &refusal) || refusal.Code != tc.transportCode {
					t.Fatalf("expected %s, got %v", tc.transportCode, err)
				}
			} else if wantFail {
				var fault *queryFailure
				if !errors.As(err, &fault) || fault.Reason != tc.reason {
					t.Fatalf("expected %s, got %v", tc.reason, err)
				}
			} else if err != nil {
				t.Fatal(err)
			}
			if tc.name != "wrong owner" {
				outcome := "completed"
				if err != nil {
					outcome = "failed"
				}
				assertTaskMetric(t, recorder, "query", outcome)
			}
		})
	}
}

// A dw.Unit query takes the same argument lists as a dw.Unit signal. The
// Server sends an empty list for both an empty and an absent request input.
func TestUnitQueryAcceptsTheArgumentListsAUnitSignalAccepts(t *testing.T) {
	type order struct{ Separator string }
	ref := durableworkflow.Workflow[durableworkflow.Unit, durableworkflow.Unit]("fixture.unit-query")
	unitQuery := durableworkflow.Query[durableworkflow.Unit, string]("items")
	structQuery := durableworkflow.Query[order, string]("joined")
	unitSignal := durableworkflow.Signal[durableworkflow.Unit]("poke")
	var registry Registry
	if err := RegisterWorkflow(&registry, ref, func(ctx workflow.Context, _ durableworkflow.Unit) (durableworkflow.Unit, error) {
		return durableworkflow.Unit{}, workflow.Sleep(ctx, time.Hour)
	}); err != nil {
		t.Fatal(err)
	}
	if err := RegisterQuery(&registry, ref, unitQuery, func(workflow.ReadOnlyContext, durableworkflow.Unit) (string, error) {
		return "widget", nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := RegisterQuery(&registry, ref, structQuery, func(_ workflow.ReadOnlyContext, in order) (string, error) {
		return "widget" + in.Separator, nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := RegisterSignal(&registry, ref, unitSignal, func(workflow.Context, durableworkflow.Unit) error { return nil }); err != nil {
		t.Fatal(err)
	}
	decl, err := registry.declaration()
	if err != nil {
		t.Fatal(err)
	}
	worker := Registration{queries: decl.QueryHandlers, workflows: decl.WorkflowHandlers}
	signal := decl.SignalHandlers[ref.Name()][unitSignal.Name()]
	envelope := func(t *testing.T, arguments []any) json.RawMessage {
		t.Helper()
		wire, err := json.Marshal(avroEnvelope{Codec: "avro", Blob: encodeHistoryValue(t, arguments)})
		if err != nil {
			t.Fatal(err)
		}
		return wire
	}
	start := time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)
	claim := func(t *testing.T, name string, arguments json.RawMessage) *queryClaim {
		return &queryClaim{
			Name: name, QueryArguments: arguments,
			workflowObservation: workflowObservation{
				Run: "run-1", Workflow: ref.Name(), Codec: "avro",
				Clock: replayClock{
					Schema: "durable-workflow.worker-replay-clock/v1", Source: "run_started_at", RunID: "run-1", Start: start,
				},
				WorkflowArguments: envelope(t, []any{}), LastSequence: 2,
				History: []historyEvent{{Sequence: 1, Kind: "StartAccepted"}, {Sequence: 2, Kind: "WorkflowStarted"}},
			},
		}
	}
	for _, shape := range []struct {
		name      string
		arguments []any
		accepted  bool
	}{
		// {"input": []} and an absent input both reach the worker as no arguments.
		{name: "no arguments", arguments: []any{}, accepted: true},
		{name: "one encoded unit", arguments: []any{durableworkflow.Unit{}}, accepted: true},
		{name: "one empty map", arguments: []any{map[string]any{}}, accepted: true},
		// The Server encodes {"input": [{}]} as PHP does: {} becomes an empty list.
		{name: "one empty list", arguments: []any{[]any{}}, accepted: false},
		{name: "one null", arguments: []any{nil}, accepted: false},
		{name: "two arguments", arguments: []any{map[string]any{}, map[string]any{}}, accepted: false},
	} {
		t.Run(shape.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			arguments := envelope(t, shape.arguments)
			frame, err := worker.payloadReader().handlerArgument(ctx, payload.SignalInput, "avro", arguments, signal.unitInput)
			if err == nil {
				err = signal.validateArgument(frame)
			}
			if signalAccepted := err == nil; signalAccepted != shape.accepted {
				t.Fatalf("dw.Unit signal accepted = %t (%v), want %t", signalAccepted, err, shape.accepted)
			}
			result, fault, abandoned := worker.executeQuery(ctx, claim(t, unitQuery.Name(), arguments))
			if abandoned {
				t.Fatal("query abandoned its slot")
			}
			if !shape.accepted {
				if fault == nil || fault.Reason != "query_payload_decode_failed" {
					t.Fatalf("dw.Unit query fault = %v, want query_payload_decode_failed", fault)
				}
				return
			}
			if fault != nil {
				t.Fatalf("dw.Unit query failed: %v", fault)
			}
			var got string
			if err := avro.Unmarshal(result, &got); err != nil || got != "widget" {
				t.Fatalf("dw.Unit query result = %q, %v", got, err)
			}
		})
	}
	t.Run("struct input still requires its argument", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		_, fault, _ := worker.executeQuery(ctx, claim(t, structQuery.Name(), envelope(t, []any{})))
		if fault == nil || fault.Reason != "query_payload_decode_failed" {
			t.Fatalf("struct query with no arguments: %v, want query_payload_decode_failed", fault)
		}
		result, fault, _ := worker.executeQuery(ctx, claim(t, structQuery.Name(), envelope(t, []any{order{Separator: "!"}})))
		var got string
		if fault != nil || avro.Unmarshal(result, &got) != nil || got != "widget!" {
			t.Fatalf("struct query result = %q, %v", got, fault)
		}
	})
}

// The caller of a query sees which step of the workflow's code no longer fits.
// With protected payloads, the answer names no detail.
func TestQueryReplayFailureNamesTheChangedStep(t *testing.T) {
	fault := shapeMismatch(1, "side effect", "timer", "recorded_command_mismatch",
		"workflow authored side effect but history has timer", workflowcontext.Source{File: "/app/flow.go", Line: 12})
	message := queryReplayFailure(fmt.Errorf("replay: %w", fault), false).Message
	for _, part := range []string{"Go query could not replay workflow history: ", "flow.go:12", "history has timer", "workflow.GetVersion"} {
		if !strings.Contains(message, part) {
			t.Errorf("message %q lacks %q", message, part)
		}
	}
	if message := queryReplayFailure(fault, true).Message; message != "Go query could not replay workflow history" {
		t.Errorf("protected message = %q", message)
	}
}
