package worker

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	durableworkflow "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/internal/transport"
	"go.durable-workflow.com/sdk/workflow"
)

// A query and an update validation read their history like a workflow task:
// the first page comes with the task, and the others by token. Without every
// event, the worker reports a failure and never answers.
func TestQueriesAndValidationsReadTheirHistoryByPages(t *testing.T) {
	type ticks struct{ Count int }
	flow := durableworkflow.Workflow[durableworkflow.Unit, durableworkflow.Unit]("fixture.pages")
	count := durableworkflow.Query[durableworkflow.Unit, ticks]("count")
	change := durableworkflow.Update[durableworkflow.Unit, durableworkflow.Unit]("change")
	type stateKey struct{}
	seen := 0
	var registry Registry
	for _, err := range []error{
		RegisterWorkflow(&registry, flow, func(ctx workflow.Context, _ durableworkflow.Unit) (durableworkflow.Unit, error) {
			state := new(ticks)
			ctx = workflow.WithValue(ctx, stateKey{}, state)
			for {
				if err := workflow.Sleep(ctx, time.Second); err != nil {
					return durableworkflow.Unit{}, err
				}
				state.Count++
			}
		}),
		RegisterQuery(&registry, flow, count, func(ctx workflow.ReadOnlyContext, _ durableworkflow.Unit) (ticks, error) {
			seen = ctx.Value(stateKey{}).(*ticks).Count
			return ticks{seen}, nil
		}),
		RegisterUpdate(&registry, flow, change, func(workflow.Context, durableworkflow.Unit) (durableworkflow.Unit, error) {
			return durableworkflow.Unit{}, nil
		}),
		RegisterUpdateValidator(&registry, flow, change, func(ctx workflow.ReadOnlyContext, _ durableworkflow.Unit) error {
			seen = ctx.Value(stateKey{}).(*ticks).Count
			return nil
		}),
	} {
		if err != nil {
			t.Fatal(err)
		}
	}
	declaration, err := registry.declaration()
	if err != nil {
		t.Fatal(err)
	}
	base := newWorkflowClaimFixture(t)
	start := base.Clock.Start
	events := []historyEvent{{Sequence: 1, Kind: "StartAccepted"}, {Sequence: 2, Kind: "WorkflowStarted"}}
	for tick, at := 1, start; tick <= 3; tick, at = tick+1, at.Add(time.Second) {
		timer := "timer-" + string(rune('0'+tick))
		events = append(events, timerEvent(2*tick+1, "TimerScheduled", tick, timer, 1, at),
			timerEvent(2*tick+2, "TimerFired", tick, timer, 1, at.Add(time.Second)))
	}
	page := func(next string, events ...historyEvent) workflowHistoryPage {
		return workflowHistoryPage{Events: events, Next: next}
	}
	for _, test := range []struct {
		name  string
		first workflowHistoryPage
		pages map[string]workflowHistoryPage // by token, "" without one
		after int
		kept  int
		reads []string
		fails bool
	}{
		{name: "no token", first: page("", events...)},
		{name: "three pages", first: page("p2", events[:3]...), reads: []string{"p2", "p3"},
			pages: map[string]workflowHistoryPage{"p2": page("p3", events[3:6]...), "p3": page("", events[6:]...)}},
		{name: "the run goes on meanwhile", first: page("p2", events[:3]...), reads: []string{"p2"},
			pages: map[string]workflowHistoryPage{"p2": page("p3", append(slices.Clone(events[3:]), historyEvent{Sequence: 9, Kind: "SignalReceived"})...)}},
		{name: "the last page is missing", first: page("p2", events[:3]...), reads: []string{"p2"}, fails: true,
			pages: map[string]workflowHistoryPage{"p2": page("", events[3:6]...)}},
		{name: "a page in between is missing", first: page("p3", events[:3]...), reads: []string{"p3"}, fails: true,
			pages: map[string]workflowHistoryPage{"p3": page("", events[6:]...)}},
		{name: "a token that doesn't go on", first: page("p2", events[:3]...), reads: []string{"p2"}, fails: true,
			pages: map[string]workflowHistoryPage{"p2": page("p2", events[3:6]...)}},
		{name: "the worker has the first events", first: page("p2", events[4:6]...), after: 4, kept: 4, reads: []string{"p2"},
			pages: map[string]workflowHistoryPage{"p2": page("", events[6:]...)}},
		{name: "the worker has every event", first: page(""), after: 8, kept: 8},
		{name: "the worker has fewer events", first: page("", events[4:]...), after: 4, kept: 2, reads: []string{"", "p2"},
			pages: map[string]workflowHistoryPage{"": page("p2", events[:5]...), "p2": page("", events[5:]...)}},
		{name: "the worker has nothing", first: page("", events[4:]...), after: 4, reads: []string{""},
			pages: map[string]workflowHistoryPage{"": page("", events...)}},
	} {
		for _, kind := range []string{"query", "validation"} {
			t.Run(test.name+"/"+kind, func(t *testing.T) {
				last := len(events)
				observation := workflowObservation{WorkflowID: "workflow-1", Run: base.RunID, Workflow: flow.Name(), Codec: base.PayloadCodec,
					WorkflowArguments: base.Arguments, Clock: base.Clock, History: test.first.Events, Next: test.first.Next, LastSequence: last,
					StickyMode: "cold_replay"}
				if test.after != 0 {
					observation.StickyMode, observation.HistoryAfter, observation.HistoryLast = stickyHitExpected, test.after, &last
				}
				// The Server's clock is further behind than a lease is long.
				serverTime := time.Now().Add(-time.Hour)
				lease := serverTime.Add(time.Minute)
				path, attempt := queryTaskPath, "query_task_attempt"
				var claim any = queryClaim{queryFence: queryFence{LeaseOwner: "worker", Attempt: 2}, workflowObservation: observation,
					ID: "task-1", Name: count.Name(), QueryArguments: base.Arguments, Lease: lease, Deadline: lease, ServerTime: serverTime}
				if kind == "validation" {
					path, attempt = updateValidationPath, "update_validation_attempt"
					claim = updateValidationClaim{updateValidationFence: updateValidationFence{LeaseOwner: "worker", Attempt: 2}, workflowObservation: observation,
						ID: "task-1", UpdateID: "task-1", Kind: "update_validation", Name: change.Name(), Queue: "queue", Lease: lease, Arguments: base.Arguments}
				}
				var reads []string
				report := ""
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					action := strings.TrimPrefix(r.URL.Path, path)
					if action == "/poll" {
						_ = json.NewEncoder(w).Encode(map[string]any{"task": claim, "server_time": serverTime})
						return
					}
					var body map[string]any
					_ = json.NewDecoder(r.Body).Decode(&body)
					if body["lease_owner"] != "worker" || body[attempt] != 2.0 {
						t.Errorf("%s lost its lease: %v", action, body)
					}
					if action == "/task-1/history" {
						token, _ := body["next_history_page_token"].(string)
						reads = append(reads, token)
						_ = json.NewEncoder(w).Encode(test.pages[token])
						return
					}
					report = strings.TrimPrefix(action, "/task-1/")
					outcome := map[string]string{"complete": "completed", "fail": "failed", "approve": "approved", "reject": "failed"}[report]
					_ = json.NewEncoder(w).Encode(map[string]any{"query_task_id": "task-1", "update_validation_task_id": "task-1", "update_id": "task-1",
						attempt: 2, "outcome": outcome, "recorded": true})
				}))
				defer server.Close()
				client, err := transport.New(transport.Config{Endpoint: server.URL})
				if err != nil {
					t.Fatal(err)
				}
				cache := newStickyHistoryCache(4, nil)
				key := stickyKey{"workflow-1", base.RunID, "build"}
				if test.kept != 0 {
					cache.remember(key, cloneHistoryEvents(events[:test.kept]))
				}
				worker := Registration{http: client, workerID: "worker", taskQueue: "queue", sticky: cache, stickyBuild: "build",
					querySlot: make(chan struct{}, 1), validationSlot: make(chan struct{}, 1), workflows: declaration.WorkflowHandlers,
					queries: declaration.QueryHandlers, updates: declaration.UpdateHandlers, validators: declaration.UpdateValidators}
				seen = -1
				run, answer := worker.RunOneQuery, "complete"
				if kind == "validation" {
					run, answer = worker.RunOneUpdateValidation, "approve"
				}
				_, err = run(t.Context())
				if !slices.Equal(reads, test.reads) {
					t.Errorf("read the pages %q, want %q", reads, test.reads)
				}
				if test.fails {
					if err == nil || seen != -1 || report != "fail" && report != "reject" {
						t.Fatalf("ran on a part of the history: %d ticks, reported %q, %v", seen, report, err)
					}
					return
				}
				if err != nil || seen != 3 || report != answer {
					t.Fatalf("saw %d of 3 ticks, reported %q: %v", seen, report, err)
				}
				if _, entries, _ := cache.snapshot(); entries != min(test.kept, 1) {
					t.Errorf("the run's next workflow task finds %d kept histories", entries)
				}
			})
		}
	}
}

func TestARefreshKeepsTheEndOfItsFirstPageInABusyRun(t *testing.T) {
	// Every page names the run's current end, and events arrive between two pages.
	claim := newWorkflowClaimFixture(t)
	start := claim.Clock.Start
	events := []historyEvent{claim.Events[0], claim.Events[1],
		timerEvent(3, "TimerScheduled", 1, "timer-1", 1, start), timerEvent(4, "TimerFired", 1, "timer-1", 1, start.Add(time.Second)),
		timerEvent(5, "TimerScheduled", 2, "timer-2", 1, start.Add(time.Second))}
	for _, test := range []struct {
		name string
		ends [2]int
		want int
		bad  string
	}{
		{"nothing arrives", [2]int{4, 4}, 4, ""},
		{"an event arrives", [2]int{4, 5}, 4, ""},
		{"an earlier end", [2]int{5, 4}, 0, "changed the claim snapshot"},
	} {
		t.Run(test.name, func(t *testing.T) {
			worker := newWorkflowTaskHTTPWorker(t, func(workflow.Context, durableworkflow.Unit) (string, error) { return "", nil },
				func(w http.ResponseWriter, r *http.Request) {
					var request struct {
						Token string `json:"next_history_page_token"`
					}
					_ = json.NewDecoder(r.Body).Decode(&request)
					page := map[string]any{"task_id": claim.TaskID, "workflow_task_attempt": claim.Attempt,
						"last_history_sequence": test.ends[0], "history_events": events[:2], "next_history_page_token": "p2"}
					if request.Token == "p2" {
						page["last_history_sequence"], page["history_events"], page["next_history_page_token"] = test.ends[1], events[2:test.ends[1]], nil
					}
					_ = json.NewEncoder(w).Encode(page)
				})
			history, err := worker.refreshCancellationHistory(t.Context(), workflowFixturePath, &claim, workflowHistoryPage{}, "MA==")
			if test.bad != "" {
				if err == nil || !strings.Contains(err.Error(), test.bad) {
					t.Fatalf("error = %v", err)
				}
				return
			}
			if err != nil || len(history.Events) != test.want {
				t.Fatalf("%d events, %v", len(history.Events), err)
			}
		})
	}
}
