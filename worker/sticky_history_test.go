package worker

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/metrics"
	"go.durable-workflow.com/sdk/workflow"
)

// stickyServer plays Native's sticky execution for one run of a workflow
// that sleeps three times. Each completion's start_timer is answered with
// TimerScheduled and TimerFired. A completion's sticky_cache claims the run,
// and the next claim then carries only the events after the claimed
// boundary, as store.rs claims a task for a suffix worker.
type stickyServer struct {
	t         *testing.T
	advertise bool
	// change edits the claim of the given task number, counted from 1.
	change func(task int, claim *workflowClaim, events []historyEvent)
	// failComplete answers this task number's completion with a 500.
	failComplete int

	mu           sync.Mutex
	start        time.Time
	events       []historyEvent
	boundary     int
	affinity     bool
	tasks        int
	suffixWorker bool
	registration map[string]any
	claims       []string
	tokens       []string
	completions  []map[string]json.RawMessage
}

func newStickyServer(t *testing.T, advertise bool) *stickyServer {
	start := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	return &stickyServer{
		t: t, advertise: advertise, start: start,
		events: []historyEvent{{Sequence: 1, Kind: "StartAccepted"}, {Sequence: 2, Kind: "WorkflowStarted"}},
	}
}

func (server *stickyServer) ServeHTTP(w http.ResponseWriter, request *http.Request) {
	body, _ := io.ReadAll(request.Body)
	server.mu.Lock()
	defer server.mu.Unlock()
	switch request.URL.Path {
	case "/api/cluster/info":
		capabilities := `"worker_deregistration_fencing":{"supported":true}`
		if server.advertise {
			capabilities += `,"sticky_execution":{"supported":true,"default_cache_capacity":100},"sticky_history_suffix":{"supported":true,"version":1}`
		}
		_, _ = io.WriteString(w, `{"worker_protocol":{"version":"1.20","server_capabilities":{`+capabilities+`}}}`)
	case "/api/worker/register":
		if err := json.Unmarshal(body, &server.registration); err != nil {
			server.t.Errorf("registration %s: %v", body, err)
		}
		listed, _ := server.registration["capabilities"].([]any)
		server.suffixWorker = slices.Contains(listed, any(stickySuffixCapability))
		reply := map[string]any{
			"registered": true, "worker_id": "owner", "task_queue": "queue", "namespace": "default", "runtime": "go",
			"registration_token": fixtureFence, "capabilities": listed,
		}
		if server.advertise {
			reply["server_capabilities"] = map[string]any{
				"sticky_execution": map[string]any{"supported": true}, "sticky_history_suffix": map[string]any{"supported": true, "version": 1},
			}
		}
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(reply)
	case workflowTaskPath + "/poll":
		server.tasks++
		claim := newWorkflowClaimFixture(server.t)
		claim.WorkflowID = "workflow-1"
		claim.Clock.Start = server.start
		claim.LastSequence = len(server.events)
		claim.Events = slices.Clone(server.events)
		claim.StickyMode = "cold_replay"
		if server.affinity {
			claim.StickyMode = stickyHitExpected
		}
		if server.suffixWorker {
			after, last := 0, len(server.events)
			if claim.StickyMode == stickyHitExpected {
				after = server.boundary
			}
			claim.HistoryAfter, claim.HistoryLast = &after, &last
			claim.Events = slices.Clone(server.events[after:])
		}
		if server.change != nil {
			server.change(server.tasks, &claim, server.events)
		}
		label := "full"
		if claim.HistoryAfter != nil && *claim.HistoryAfter > 0 {
			label = fmt.Sprintf("suffix:%d", *claim.HistoryAfter)
		}
		server.claims = append(server.claims, label)
		writeWorkflowClaimFixture(w, claim)
	case workflowFixturePath + "/history":
		var page struct {
			Token *string `json:"next_history_page_token"`
		}
		_ = json.Unmarshal(body, &page)
		token := "null"
		if page.Token != nil {
			token = *page.Token
		}
		server.tokens = append(server.tokens, token)
		if page.Token != nil {
			server.t.Errorf("history read from cursor %q, not from the first event", token)
		}
		last := len(server.events)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"task_id": "task-1", "workflow_task_attempt": 2, "last_history_sequence": last,
			"history_events": server.events, "next_history_page_token": nil,
		})
	case workflowFixturePath + "/complete":
		var completion map[string]json.RawMessage
		if err := json.Unmarshal(body, &completion); err != nil {
			server.t.Errorf("completion %s: %v", body, err)
		}
		server.completions = append(server.completions, completion)
		if server.tasks == server.failComplete {
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = io.WriteString(w, `{"reason":"test_refusal"}`)
			return
		}
		var commands []workflowCommand
		_ = json.Unmarshal(completion["commands"], &commands)
		status := "waiting"
		for _, command := range commands {
			switch command.Type {
			case "start_timer":
				next := len(server.events) + 1
				id := fmt.Sprintf("timer-%d", command.Sequence)
				scheduled := server.start.Add(time.Duration(command.Sequence-1) * time.Second)
				server.events = append(server.events,
					timerEvent(next, "TimerScheduled", command.Sequence, id, command.DelaySeconds, scheduled),
					timerEvent(next+1, "TimerFired", command.Sequence, id, command.DelaySeconds, scheduled.Add(time.Second)))
			case "complete_workflow":
				status = "completed"
			}
		}
		var sticky struct {
			LastSequence *int `json:"history_last_sequence"`
		}
		server.affinity = len(completion["sticky_cache"]) != 0 && status != "completed"
		if server.affinity && json.Unmarshal(completion["sticky_cache"], &sticky) == nil && sticky.LastSequence != nil {
			server.boundary = *sticky.LastSequence
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"task_id": "task-1", "run_id": "run-1", "run_status": status, "workflow_task_attempt": 2,
			"recorded": true, "outcome": "completed",
		})
	case workflowFixturePath + "/fail":
		_, _ = io.WriteString(w, `{"recorded":true}`)
	case "/api/worker/registrations/owner/deregister":
		_, _ = io.WriteString(w, `{"worker_id":"owner","outcome":"deregistered","registration_token":"`+fixtureFence+`","recovered_workflow_task_count":0}`)
	default:
		server.t.Errorf("unknown test route %s", request.URL.Path)
		w.WriteHeader(http.StatusNotFound)
	}
}

// commands returns each completion's commands as JSON, for comparison.
func (server *stickyServer) commands() []string {
	server.mu.Lock()
	defer server.mu.Unlock()
	var all []string
	for _, completion := range server.completions {
		all = append(all, string(completion["commands"]))
	}
	return all
}

func (server *stickyServer) stickyClaims() []map[string]any {
	server.mu.Lock()
	defer server.mu.Unlock()
	var claims []map[string]any
	for _, completion := range server.completions {
		var claim map[string]any
		_ = json.Unmarshal(completion["sticky_cache"], &claim)
		claims = append(claims, claim)
	}
	return claims
}

// runStickyWorkflow registers a worker and runs workflow tasks until the run
// completes. between runs after each task.
func runStickyWorkflow(t *testing.T, server *stickyServer, config Config, between func(task int, worker *Registration)) *Registration {
	t.Helper()
	endpoint := httptest.NewServer(server)
	t.Cleanup(endpoint.Close)
	var registry Registry
	ref := durableworkflow.Workflow[durableworkflow.Unit, string]("fixture.workflow")
	if err := RegisterWorkflow(&registry, ref, func(ctx workflow.Context, _ durableworkflow.Unit) (string, error) {
		for range 3 {
			if err := workflow.Sleep(ctx, time.Second); err != nil {
				return "", err
			}
		}
		return ctx.Now().Format(time.RFC3339Nano), nil
	}); err != nil {
		t.Fatal(err)
	}
	config.Endpoint, config.WorkerID, config.TaskQueue = endpoint.URL, "owner", "queue"
	if config.Logger == nil {
		config.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	worker, err := Register(t.Context(), &registry, config)
	if err != nil {
		t.Fatal(err)
	}
	for task := 1; task <= 8; task++ {
		_, err := worker.RunOneWorkflow(t.Context())
		if task != server.failComplete && err != nil {
			t.Fatalf("task %d: %v", task, err)
		}
		if between != nil {
			between(task, worker)
		}
		if commands := server.commands(); len(commands) != 0 && strings.Contains(commands[len(commands)-1], "complete_workflow") {
			return worker
		}
	}
	t.Fatal("the run did not complete")
	return nil
}

func coldStickyCommands(t *testing.T) []string {
	t.Helper()
	server := newStickyServer(t, true)
	runStickyWorkflow(t, server, Config{}, nil)
	if _, listed := server.registration["capability_manifest"].(map[string]any)[stickySuffixCapability]; listed || server.suffixWorker {
		t.Fatalf("a worker without StickyExecution registered sticky suffixes: %v", server.registration)
	}
	return server.commands()
}

func TestStickySuffixClaimsReplayExactlyAsColdClaims(t *testing.T) {
	cold := coldStickyCommands(t)
	recorder := &metricRecorder{}
	server := newStickyServer(t, true)
	worker := runStickyWorkflow(t, server, Config{StickyExecution: true, Metrics: recorder}, nil)

	if got := server.commands(); !slices.Equal(got, cold) {
		t.Fatalf("sticky commands differ from cold commands:\nsticky %v\ncold   %v", got, cold)
	}
	if want := []string{"full", "suffix:2", "suffix:4", "suffix:6"}; !slices.Equal(server.claims, want) {
		t.Fatalf("claims = %v, want %v", server.claims, want)
	}
	if len(server.tokens) != 0 {
		t.Fatalf("a sticky hit read history pages: %v", server.tokens)
	}
	listed, _ := server.registration["capabilities"].([]any)
	manifest, _ := server.registration["capability_manifest"].(map[string]any)
	execution, _ := manifest[stickyCapability].(map[string]any)
	suffix, _ := manifest[stickySuffixCapability].(map[string]any)
	if !slices.Contains(listed, any(stickyCapability)) || !slices.Contains(listed, any(stickySuffixCapability)) ||
		execution["supported"] != true || suffix["supported"] != true || suffix["version"] != 1.0 {
		t.Fatalf("registration did not offer sticky execution: %v", server.registration)
	}
	claims := server.stickyClaims()
	for index, last := range []float64{2, 4, 6} {
		claim := claims[index]
		if claim["worker_id"] != "owner" || claim["workflow_id"] != "workflow-1" || claim["run_id"] != "run-1" ||
			claim["build_id"] != sdkVersion() || claim["ttl_seconds"] != 300.0 || claim["history_last_sequence"] != last {
			t.Fatalf("completion %d sticky claim = %v", index+1, claim)
		}
	}
	if metricsClaim := claims[2]["metrics"].(map[string]any); metricsClaim["hit"] != 2.0 || metricsClaim["miss"] != 1.0 ||
		metricsClaim["forced_cold_replay"] != 0.0 {
		t.Fatalf("third completion's cache metrics = %v", metricsClaim)
	}
	if claims[3] != nil {
		t.Fatalf("the closing completion claimed the run: %v", claims[3])
	}
	counts, entries, size := worker.sticky.snapshot()
	if entries != 0 || size != 0 || counts.Hit != 3 || counts.Miss != 1 || counts.Eviction != 1 {
		t.Fatalf("after the run closed: counts=%+v entries=%d bytes=%d", counts, entries, size)
	}
	outcomes := map[string]int{}
	for _, sample := range recorder.samples {
		if sample.name == metrics.WorkerStickyCache {
			outcomes[sample.tags[1].Value]++
		}
	}
	if outcomes[stickyOutcomeHit] != 3 || outcomes[stickyOutcomeMiss] != 1 || outcomes[stickyOutcomeEvicted] != 1 || outcomes[stickyOutcomeForced] != 0 {
		t.Fatalf("sticky metric outcomes = %v", outcomes)
	}
}

func TestStickyClaimFallsBackToTheFullHistory(t *testing.T) {
	cold := coldStickyCommands(t)
	for _, test := range []struct {
		name     string
		change   func(task int, claim *workflowClaim, events []historyEvent)
		between  func(task int, worker *Registration)
		fail     int
		claims   []string
		tokens   int
		forced   int64
		hits     int64
		buildID  string
		wantMode string
	}{
		{
			name:    "evicted entry",
			between: func(task int, worker *Registration) { worker.sticky.clear("test") },
			claims:  []string{"full", "suffix:2", "suffix:4", "suffix:6"}, tokens: 3, forced: 3,
		},
		{
			name: "gap after the cached boundary",
			change: func(task int, claim *workflowClaim, events []historyEvent) {
				if task == 3 {
					claim.Events = claim.Events[1:]
				}
			},
			claims: []string{"full", "suffix:2", "suffix:4", "suffix:6"}, tokens: 1, forced: 1, hits: 2,
		},
		{
			name: "overlap before the cached boundary",
			change: func(task int, claim *workflowClaim, events []historyEvent) {
				if task == 3 {
					after := *claim.HistoryAfter - 1
					claim.HistoryAfter, claim.Events = &after, slices.Clone(events[after:])
				}
			},
			claims: []string{"full", "suffix:2", "suffix:3", "suffix:6"}, tokens: 1, forced: 1, hits: 2,
		},
		{
			name: "first event out of sequence",
			change: func(task int, claim *workflowClaim, events []historyEvent) {
				if task == 2 {
					claim.Events = slices.Clone(claim.Events)
					claim.Events[0].Sequence++
					claim.Events[1].Sequence--
				}
			},
			claims: []string{"full", "suffix:2", "suffix:4", "suffix:6"}, tokens: 1, forced: 1, hits: 2,
		},
		{
			name: "suffix end differs from the claim",
			change: func(task int, claim *workflowClaim, events []historyEvent) {
				if task == 4 {
					last := *claim.HistoryLast + 1
					claim.HistoryLast = &last
				}
			},
			claims: []string{"full", "suffix:2", "suffix:4", "suffix:6"}, tokens: 1, forced: 1, hits: 2,
		},
		{
			name: "cold replay mode with a boundary",
			change: func(task int, claim *workflowClaim, events []historyEvent) {
				if task == 2 {
					claim.StickyMode = "cold_replay"
				}
			},
			claims: []string{"full", "suffix:2", "suffix:4", "suffix:6"}, tokens: 1, forced: 1, hits: 2,
		},
		{
			name: "forced cold replay",
			change: func(task int, claim *workflowClaim, events []historyEvent) {
				if task == 3 {
					zero := 0
					claim.StickyMode, claim.HistoryAfter, claim.Events = stickyForcedCold, &zero, slices.Clone(events)
				}
			},
			claims: []string{"full", "suffix:2", "full", "suffix:6"}, forced: 1, hits: 2,
		},
		{
			name: "failed completion",
			fail: 2,
			// The worker retries task 2 cold after its completion failed.
			claims: []string{"full", "suffix:2", "suffix:2", "suffix:4", "suffix:6"}, tokens: 1, forced: 1, hits: 3,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			server := newStickyServer(t, true)
			server.change, server.failComplete = test.change, test.fail
			worker := runStickyWorkflow(t, server, Config{StickyExecution: true}, test.between)
			got := server.commands()
			if test.fail != 0 {
				// The refused completion is resent by the retry.
				got = slices.Delete(got, test.fail-1, test.fail)
			}
			if !slices.Equal(got, cold) {
				t.Fatalf("commands differ from cold commands:\nsticky %v\ncold   %v", got, cold)
			}
			if !slices.Equal(server.claims, test.claims) || len(server.tokens) != test.tokens {
				t.Fatalf("claims = %v, history reads = %v", server.claims, server.tokens)
			}
			counts, _, _ := worker.sticky.snapshot()
			if counts.ForcedColdReplay != test.forced || counts.Hit != test.hits {
				t.Fatalf("counts = %+v", counts)
			}
		})
	}
}

func TestStickyExecutionNeedsTheServerAndTheReply(t *testing.T) {
	server := newStickyServer(t, false)
	worker := runStickyWorkflow(t, server, Config{StickyExecution: true}, nil)
	listed, _ := server.registration["capabilities"].([]any)
	manifest, _ := server.registration["capability_manifest"].(map[string]any)
	execution, _ := manifest[stickyCapability].(map[string]any)
	if worker.sticky != nil || slices.Contains(listed, any(stickyCapability)) || execution["supported"] != false ||
		manifest[stickySuffixCapability] != nil || slices.ContainsFunc(server.stickyClaims(), func(claim map[string]any) bool { return claim != nil }) {
		t.Fatalf("sticky execution without the Server's support: registration %v", server.registration)
	}
	if _, err := Register(t.Context(), &Registry{}, Config{Endpoint: "http://127.0.0.1:1", WorkerID: "w", TaskQueue: "q", StickyCacheSize: -1}); err == nil ||
		!strings.Contains(err.Error(), "sticky cache size") {
		t.Fatalf("negative sticky cache size: %v", err)
	}
}

func TestStickyBuildIDKeysTheCacheAndClaim(t *testing.T) {
	server := newStickyServer(t, true)
	worker := runStickyWorkflow(t, server, Config{StickyExecution: true, StickyCacheSize: 7, BuildID: "build-7"}, nil)
	if claims := server.stickyClaims(); claims[0]["build_id"] != "build-7" {
		t.Fatalf("sticky claim build = %v", claims[0])
	}
	if worker.sticky.capacity != 7 || worker.stickyBuild != "build-7" {
		t.Fatalf("cache capacity %d, build %q", worker.sticky.capacity, worker.stickyBuild)
	}
}

func TestStickyCacheIsClearedWhenTheWorkerStops(t *testing.T) {
	server := newStickyServer(t, true)
	var worker *Registration
	runStickyWorkflow(t, server, Config{StickyExecution: true}, func(task int, registration *Registration) {
		worker = registration
		if task == 1 {
			if _, entries, _ := registration.sticky.snapshot(); entries != 1 {
				t.Fatalf("entries after the first task = %d", entries)
			}
			// Keep a second run's entry, which the run's own close leaves.
			registration.sticky.remember(stickyKey{"other", "run-2", sdkVersion()}, stickyHistory(2))
		}
	})
	if _, entries, _ := worker.sticky.snapshot(); entries != 1 {
		t.Fatalf("entries before stopping = %d", entries)
	}
	if err := worker.Deregister(t.Context()); err != nil {
		t.Fatal(err)
	}
	if counts, entries, size := worker.sticky.snapshot(); entries != 0 || size != 0 || counts.Eviction != 2 {
		t.Fatalf("after stopping: counts=%+v entries=%d bytes=%d", counts, entries, size)
	}
}

func stickyHistory(length int) []historyEvent {
	events := make([]historyEvent, length)
	for index := range events {
		events[index] = historyEvent{Sequence: index + 1, Kind: "TimerFired", Payload: json.RawMessage(`{"timer_id":"t"}`)}
	}
	events[0].Kind = "WorkflowStarted"
	return events
}

func testStickyCache(capacity int) (*stickyHistoryCache, *[]stickyNote, *time.Time) {
	var notes []stickyNote
	now := time.Date(2026, 12, 17, 0, 0, 0, 0, time.UTC)
	cache := newStickyHistoryCache(capacity, func(note stickyNote) { notes = append(notes, note) })
	cache.now = func() time.Time { return now }
	return cache, &notes, &now
}

func TestStickyCacheEvictsTheLeastRecentlyUsedRun(t *testing.T) {
	cache, notes, _ := testStickyCache(2)
	key := func(run string) stickyKey { return stickyKey{"workflow", run, "build"} }
	for _, run := range []string{"a", "b"} {
		if !cache.remember(key(run), stickyHistory(3)) {
			t.Fatalf("run %s was not kept", run)
		}
	}
	if _, reason := cache.take(key("a"), 3); reason != "" {
		t.Fatalf("take a: %s", reason)
	}
	cache.remember(key("c"), stickyHistory(3))
	if _, reason := cache.take(key("b"), 3); reason != "not_cached" {
		t.Fatalf("least recently used run b survived: %q", reason)
	}
	for _, run := range []string{"a", "c"} {
		if _, reason := cache.take(key(run), 3); reason != "" {
			t.Fatalf("run %s: %s", run, reason)
		}
	}
	if counts, entries, _ := cache.snapshot(); counts.Eviction != 1 || entries != 2 {
		t.Fatalf("counts=%+v entries=%d", counts, entries)
	}
	if len(*notes) != 1 || (*notes)[0].outcome != stickyOutcomeEvicted || (*notes)[0].reason != "capacity" || (*notes)[0].key != key("b") {
		t.Fatalf("notes = %+v", *notes)
	}
	// A newer history for a kept run replaces it without an eviction.
	cache.remember(key("a"), stickyHistory(5))
	if events, reason := cache.take(key("a"), 5); reason != "" || len(events) != 5 {
		t.Fatalf("replaced run a: %d events, %q", len(events), reason)
	}
	if counts, entries, _ := cache.snapshot(); counts.Eviction != 1 || entries != 2 {
		t.Fatalf("after replacement: counts=%+v entries=%d", counts, entries)
	}
}

func TestStickyCacheKeysByWorkflowRunAndBuild(t *testing.T) {
	cache, _, _ := testStickyCache(4)
	key := stickyKey{"workflow", "run", "build"}
	cache.remember(key, stickyHistory(2))
	for _, other := range []stickyKey{{"other", "run", "build"}, {"workflow", "other", "build"}, {"workflow", "run", "other"}} {
		if _, reason := cache.take(other, 2); reason != "not_cached" {
			t.Fatalf("%+v found the entry of %+v: %q", other, key, reason)
		}
	}
	for _, invalid := range []stickyKey{{"", "run", "build"}, {"workflow", "", "build"}, {"workflow", "run", ""}} {
		if cache.remember(invalid, stickyHistory(2)) {
			t.Fatalf("kept history under the incomplete key %+v", invalid)
		}
	}
	if _, reason := cache.take(key, 2); reason != "" {
		t.Fatalf("own key: %q", reason)
	}
}

func TestStickyCacheKeepsOnlyCompleteHistoriesWithinItsBounds(t *testing.T) {
	cache, notes, now := testStickyCache(10)
	key := func(run string) stickyKey { return stickyKey{"workflow", run, "build"} }
	gap := stickyHistory(3)
	gap[2].Sequence = 4
	for name, events := range map[string][]historyEvent{"empty": nil, "gap": gap, "late start": stickyHistory(3)[1:]} {
		if cache.remember(key(name), events) {
			t.Fatalf("kept the %s history", name)
		}
	}
	size, _ := stickyHistorySize(stickyHistory(3))
	cache.maxBytes = 2 * size
	cache.remember(key("a"), stickyHistory(3))
	cache.remember(key("b"), stickyHistory(3))
	cache.remember(key("c"), stickyHistory(3))
	if _, reason := cache.take(key("a"), 3); reason != "not_cached" {
		t.Fatalf("byte bound kept run a: %q", reason)
	}
	if (*notes)[0].reason != "history_bytes" {
		t.Fatalf("notes = %+v", *notes)
	}
	if cache.remember(key("huge"), stickyHistory(7)) {
		t.Fatal("kept a history larger than the byte bound")
	}
	if _, entries, used := cache.snapshot(); entries != 2 || used != 2*size {
		t.Fatalf("entries=%d bytes=%d", entries, used)
	}
	*now = now.Add(stickyCacheTTL)
	if _, reason := cache.take(key("b"), 3); reason != "not_cached" {
		t.Fatalf("expired entry was used: %q", reason)
	}
	if _, entries, used := cache.snapshot(); entries != 0 || used != 0 {
		t.Fatalf("after expiry entries=%d bytes=%d", entries, used)
	}
	if last := (*notes)[len(*notes)-1]; last.reason != "expired" {
		t.Fatalf("expiry note = %+v", last)
	}
}

func TestStickyCacheTakesOnlyAnExactBoundary(t *testing.T) {
	cache, _, _ := testStickyCache(2)
	key := stickyKey{"workflow", "run", "build"}
	cache.remember(key, stickyHistory(4))
	for _, after := range []int{3, 5} {
		cache.remember(key, stickyHistory(4))
		if events, reason := cache.take(key, after); reason != "boundary_mismatch" || events != nil {
			t.Fatalf("after %d: %d events, %q", after, len(events), reason)
		}
		if _, entries, _ := cache.snapshot(); entries != 0 {
			t.Fatalf("a mismatched entry stayed after %d", after)
		}
	}
}

func TestStickyCacheCopiesWhatItKeepsAndReturns(t *testing.T) {
	cache, _, _ := testStickyCache(1)
	key := stickyKey{"workflow", "run", "build"}
	cache.remember(key, cloneHistoryEvents(stickyHistory(2)))
	first, _ := cache.take(key, 2)
	first[1].Payload[2] = 'X'
	first[0].Kind = "changed"
	second, _ := cache.take(key, 2)
	if !bytes.Equal(second[1].Payload, stickyHistory(2)[1].Payload) || second[0].Kind != "WorkflowStarted" {
		t.Fatalf("a replay's copy changed the cache: %+v", second)
	}
}

func TestStickyCacheCountsReplays(t *testing.T) {
	cache, notes, _ := testStickyCache(1)
	key := stickyKey{"workflow", "run", "build"}
	cache.replayed(key, true, false, "")
	cache.replayed(key, false, false, "cold_replay")
	cache.replayed(key, false, true, "boundary_mismatch")
	counts, _, _ := cache.snapshot()
	if counts != (stickyCounts{Hit: 1, Miss: 2, ForcedColdReplay: 1}) {
		t.Fatalf("counts = %+v", counts)
	}
	var outcomes []string
	for _, note := range *notes {
		outcomes = append(outcomes, note.outcome)
	}
	if want := []string{"hit", "miss", "miss", "forced_cold_replay"}; !slices.Equal(outcomes, want) {
		t.Fatalf("outcomes = %v", outcomes)
	}
}

func TestStickyCompletionClaimsOnlyOpenRuns(t *testing.T) {
	for _, commands := range [][]workflowCommand{{{Type: "complete_workflow"}}, {{Type: "fail_workflow"}}, {{Type: "continue_as_new"}}} {
		if !stickyClosesRun(commands) {
			t.Fatalf("%s does not close the run", commands[0].Type)
		}
	}
	if stickyClosesRun([]workflowCommand{{Type: "start_timer"}, {Type: "schedule_activity"}}) {
		t.Fatal("open commands close the run")
	}
	for _, status := range []string{"completed", "failed", "cancelled", "terminated", "continued"} {
		if !stickyRunClosed(status) {
			t.Fatalf("%s is open", status)
		}
	}
	for _, status := range []string{"", "pending", "running", "waiting"} {
		if stickyRunClosed(status) {
			t.Fatalf("%q is closed", status)
		}
	}
}

func TestCancellationRefreshAcceptsALateSignalSequence(t *testing.T) {
	received := func(payload string) historyEvent {
		return historyEvent{ID: "e3", Sequence: 3, Kind: "SignalReceived", Payload: json.RawMessage(payload)}
	}
	before := received(`{"signal_id":"s1","signal_name":"go","arguments":{"codec":"avro","blob":"AA=="}}`)
	later := received(`{"signal_name":"go","workflow_sequence":4,"signal_id":"s1","arguments":{"codec":"avro","blob":"AA=="}}`)
	if !sameCancellationHistoryEvent(before, later, avro.DecodeOptions{}) {
		t.Fatal("a SignalReceived that gained workflow_sequence was treated as replaced")
	}
	for name, after := range map[string]historyEvent{
		"changed member":   received(`{"signal_id":"s2","signal_name":"go","workflow_sequence":4,"arguments":{"codec":"avro","blob":"AA=="}}`),
		"extra member":     received(`{"signal_id":"s1","signal_name":"go","workflow_sequence":4,"other":1,"arguments":{"codec":"avro","blob":"AA=="}}`),
		"missing member":   received(`{"signal_id":"s1","workflow_sequence":4,"arguments":{"codec":"avro","blob":"AA=="}}`),
		"changed sequence": received(`{"signal_id":"s1","signal_name":"go","workflow_sequence":5,"arguments":{"codec":"avro","blob":"AA=="}}`),
	} {
		earlier := before
		if name == "changed sequence" {
			earlier = received(`{"signal_id":"s1","signal_name":"go","workflow_sequence":4,"arguments":{"codec":"avro","blob":"AA=="}}`)
		}
		if sameCancellationHistoryEvent(earlier, after, avro.DecodeOptions{}) {
			t.Fatalf("%s: accepted a replaced SignalReceived", name)
		}
	}
	timer := timerEvent(3, "TimerFired", 1, "t", 1, time.Time{})
	other := timer
	other.Payload = json.RawMessage(`{"timer_id":"t","sequence":1,"delay_seconds":1,"workflow_sequence":4}`)
	if sameCancellationHistoryEvent(timer, other, avro.DecodeOptions{}) {
		t.Fatal("the late sequence was accepted on another event type")
	}
}

func TestStickyFallbackReadsFromTheFirstEventUnderTheClaim(t *testing.T) {
	// Without workflow turns the run can grow after the claim. The fallback
	// keeps the claim's own end.
	claim := newWorkflowClaimFixture(t)
	start := claim.Clock.Start
	events := []historyEvent{claim.Events[0], claim.Events[1],
		timerEvent(3, "TimerScheduled", 1, "timer-1", 1, start), timerEvent(4, "TimerFired", 1, "timer-1", 1, start.Add(time.Second)),
		timerEvent(5, "TimerScheduled", 2, "timer-2", 1, start.Add(time.Second))}
	var reads []string
	taskID, attempt := claim.TaskID, claim.Attempt
	worker := newWorkflowTaskHTTPWorker(t, func(workflow.Context, durableworkflow.Unit) (string, error) { return "", nil },
		func(w http.ResponseWriter, r *http.Request) {
			var request map[string]json.RawMessage
			_ = json.NewDecoder(r.Body).Decode(&request)
			token := string(request["next_history_page_token"])
			reads = append(reads, token)
			page := map[string]any{"task_id": taskID, "workflow_task_attempt": attempt, "history_events": events[:2], "next_history_page_token": "p2"}
			if token == `"p2"` {
				page["history_events"], page["next_history_page_token"] = events[2:], nil
			}
			_ = json.NewEncoder(w).Encode(page)
		})
	claim.LastSequence = 4
	history, err := worker.loadFullWorkflowHistory(t.Context(), workflowFixturePath, &claim)
	if err != nil || len(history.Events) != 4 || history.Events[3].Sequence != 4 {
		t.Fatalf("history = %+v, %v", history.Events, err)
	}
	if !slices.Equal(reads, []string{"null", `"p2"`}) {
		t.Fatalf("history reads = %v", reads)
	}
	claim.Attempt++
	if _, err := worker.loadFullWorkflowHistory(t.Context(), workflowFixturePath, &claim); err == nil ||
		!strings.Contains(err.Error(), "changed the claim snapshot") {
		t.Fatalf("a page of another attempt: %v", err)
	}
}

func TestStickyTurnClaimJoinsEventsAndKeepsTheDeliveredTurns(t *testing.T) {
	// A tracked suffix carries the events after the boundary, but every turn
	// and input application from the first (store.rs HistoryCursor).
	start := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	events := []historyEvent{{Sequence: 1, Kind: "StartAccepted"}, {Sequence: 2, Kind: "WorkflowStarted"},
		timerEvent(3, "TimerScheduled", 1, "timer-1", 1, start), timerEvent(4, "TimerFired", 1, "timer-1", 1, start.Add(time.Second)),
		timerEvent(5, "TimerScheduled", 2, "timer-2", 1, start.Add(time.Second))}
	end := 3
	turns := []workflowTaskTurn{{Sequence: 1, HistoryStart: 2, HistoryEnd: &end}, {Sequence: 2, HistoryStart: 4}}
	inputs := []workflowTaskTurnInput{{HistorySequence: 4, TurnSequence: 2}}
	newClaim := func() workflowClaim {
		claim := newWorkflowClaimFixture(t)
		after, last := 3, 5
		claim.WorkflowID, claim.StickyMode, claim.HistoryAfter, claim.HistoryLast = "workflow-1", stickyHitExpected, &after, &last
		claim.LastSequence, claim.Turn = 5, &turns[1]
		claim.Events, claim.Turns, claim.Inputs = slices.Clone(events[3:]), turns, inputs
		return claim
	}
	var reads []string
	worker := newWorkflowTaskHTTPWorker(t, func(workflow.Context, durableworkflow.Unit) (string, error) { return "", nil },
		func(w http.ResponseWriter, r *http.Request) {
			var request map[string]json.RawMessage
			_ = json.NewDecoder(r.Body).Decode(&request)
			reads = append(reads, string(request["next_history_page_token"]))
			_ = json.NewEncoder(w).Encode(map[string]any{
				"task_id": "task-1", "workflow_task_attempt": 2, "last_history_sequence": 5, "history_events": events,
				"workflow_task_turns": turns, "workflow_task_turn_inputs": inputs, "next_history_page_token": nil,
			})
		}, workflowTurnsProtocol)
	worker.sticky, worker.stickyBuild = newStickyHistoryCache(4, nil), "build"
	key := stickyKey{"workflow-1", "run-1", "build"}

	worker.sticky.remember(key, cloneHistoryEvents(events[:3]))
	claim := newClaim()
	hit, err := worker.loadClaimHistory(t.Context(), workflowFixturePath, &claim)
	if err != nil || len(reads) != 0 {
		t.Fatalf("hit: %v, reads %v", err, reads)
	}
	worker.sticky.evict(key, "test")
	claim = newClaim()
	cold, err := worker.loadClaimHistory(t.Context(), workflowFixturePath, &claim)
	if err != nil || !slices.Equal(reads, []string{"null"}) {
		t.Fatalf("fallback: %v, reads %v", err, reads)
	}
	want, _ := json.Marshal(workflowHistoryPage{workflowTurnProjection: workflowTurnProjection{Turns: turns, Inputs: inputs}, Events: events})
	for name, history := range map[string]workflowHistoryPage{"hit": hit, "fallback": cold} {
		if got, _ := json.Marshal(history); !bytes.Equal(got, want) {
			t.Fatalf("%s history:\n%s\nwant\n%s", name, got, want)
		}
	}
	if counts, _, _ := worker.sticky.snapshot(); counts.Hit != 1 || counts.ForcedColdReplay != 1 {
		t.Fatalf("counts = %+v", counts)
	}
}
