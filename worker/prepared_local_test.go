package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/internal/transport"
	"go.durable-workflow.com/sdk/internal/workflowcontext"
	"go.durable-workflow.com/sdk/workflow"
)

// unusedLocalRunner stands in for a live claim's inline runner.
type unusedLocalRunner struct {
	t    *testing.T
	runs int
}

func (runner *unusedLocalRunner) run(name, arguments string, options workflowcontext.ActivityOptions, index int) (localOutcome, error) {
	runner.runs++
	value, err := avro.DecodeValue(mustAvro(runner.t, "inline"))
	if err != nil {
		runner.t.Fatal(err)
	}
	return localOutcome{
		command: workflowCommand{Type: localActivityCommand, ActivityType: name, Arguments: &avroEnvelope{Codec: "avro", Blob: arguments}},
		result:  value,
	}, nil
}

func mustAvro(t *testing.T, value any) []byte {
	t.Helper()
	encoded, err := avro.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return encoded
}

func preparedReplayOptions(t *testing.T) replayOptions {
	return replayOptions{local: &unusedLocalRunner{t: t}}
}

func TestScopedLocalActivityAsksTheClaimToPrepareIt(t *testing.T) {
	history := append(scopeTestStart(), scopeOpened(t, 3, 1, "scope-1", rootScope, false))
	call := func(policy workflow.ActivityCancellationPolicy) func(ctx workflow.Context, _ *workflow.CancellationScope) error {
		return func(ctx workflow.Context, _ *workflow.CancellationScope) error {
			_, err := workflow.CallLocalActivityWithOptions(ctx, localRef, localInput{Order: "42"}, workflow.LocalActivityOptions{
				StartToCloseTimeout: 5 * time.Second, CancellationPolicy: policy,
				RetryPolicy: &workflow.ActivityRetryPolicy{MaxAttempts: 2},
			})
			return err
		}
	}
	result := runScopeWorkflow(t, history, preparedReplayOptions(t), call(workflow.ActivityCancellationWaitForStop))
	intent := result.preparedIntent
	if result.err != nil || intent == nil || len(intent.checkpoint) != 0 || len(intent.calls) != 1 {
		t.Fatalf("replay = %+v, %v", result, result.err)
	}
	prepared := intent.calls[0]
	descriptor := prepared.descriptor
	if prepared.sequence != 2 || prepared.attempt != 1 || prepared.recover || descriptor.Type != localActivityCommand ||
		descriptor.ActivityType != "fixture.local" || descriptor.MemberScope != "scope-1" ||
		descriptor.CancellationPolicy != "wait_cancellation_completed" || descriptor.StartToClose != 5 || descriptor.Sequence != 0 ||
		descriptor.RetryPolicy == nil || descriptor.RetryPolicy.MaxAttempts != 2 {
		t.Fatalf("prepared call = %+v", prepared)
	}
	wire, err := json.Marshal(descriptor)
	if err != nil {
		t.Fatal(err)
	}
	var fields map[string]any
	if err := json.Unmarshal(wire, &fields); err != nil {
		t.Fatal(err)
	}
	for key := range fields {
		// Native refuses a descriptor with any other key.
		if !slices.Contains([]string{"type", "activity_type", "arguments", "retry_policy", "start_to_close_timeout",
			"cancellation_policy", "cancellation_scope_id"}, key) {
			t.Errorf("descriptor has key %q: %s", key, wire)
		}
	}
}

func TestPreparedLocalActivityFollowsAnInlineLocalActivity(t *testing.T) {
	input, err := avro.Marshal("in")
	if err != nil {
		t.Fatal(err)
	}
	handler := bindHandler(RegistrationSite{}, func(ctx workflow.Context, _ string) (string, error) {
		if _, err := workflow.CallLocalActivity(ctx, localRef, localInput{Order: "root"}); err != nil {
			return "", err
		}
		return "", workflow.WithCancellationScope(ctx, workflow.CancellationScopeOptions{}, func(ctx workflow.Context, _ *workflow.CancellationScope) error {
			_, err := workflow.CallLocalActivity(ctx, localRef, localInput{Order: "scoped"})
			return err
		})
	})
	options := preparedReplayOptions(t)
	options.runID = "run-1"
	result, _ := runWorkflowReplay(t.Context(), scopeTestStart(), time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC), input, handler, options)
	// The scope opens on the same claim, after the outcome of the local activity.
	intent := result.scopeIntent
	if result.err != nil || intent == nil || intent.route != "open" || intent.sequence != 2 ||
		len(intent.checkpoint) != 1 || intent.checkpoint[0].Type != localActivityCommand {
		t.Fatalf("replay = %+v, %v", result, result.err)
	}
}

func TestParallelLocalActivitiesAskTheClaimToAdmitTheGroup(t *testing.T) {
	body := func(ctx workflow.Context) (string, error) {
		results, err := workflow.Parallel(ctx,
			func(ctx workflow.Context) (string, error) {
				return workflow.CallLocalActivity(ctx, localRef, localInput{Order: "local"})
			},
			func(ctx workflow.Context) (string, error) {
				return workflow.CallActivity(ctx, localRef, localInput{Order: "remote"})
			},
		)
		return strings.Join(results, ","), err
	}
	input, err := avro.Marshal(dw.Unit{})
	if err != nil {
		t.Fatal(err)
	}
	handler := bindHandler(RegistrationSite{}, func(ctx workflow.Context, _ dw.Unit) (string, error) { return body(ctx) })
	start := time.Date(2026, 12, 17, 12, 0, 0, 0, time.UTC)
	options := preparedReplayOptions(t)
	result, _ := runWorkflowReplay(t.Context(), scopeTestStart(), start, input, handler, options)
	intent := result.preparedIntent
	if result.err != nil || intent == nil || intent.groupStart != 1 || len(intent.group) != 2 || len(intent.calls) != 0 {
		t.Fatalf("replay = %+v, %v", result, result.err)
	}
	local, remote := intent.group[0], intent.group[1]
	if local.Type != preparedLocalGroupCommand || local.Sequence != 0 || local.Kind != "activity" || len(local.Path) != 1 ||
		local.Base != 1 || local.Size != 2 || *local.Index != 0 ||
		remote.Type != "schedule_activity" || remote.Sequence != 2 || remote.Base != 1 || *remote.Index != 1 {
		t.Fatalf("group commands = %+v", intent.group)
	}
}

func TestLocalActivityOptionsRefuseAbandon(t *testing.T) {
	_, err := workflow.CallLocalActivityWithOptions(workflow.Context{}, localRef, localInput{}, workflow.LocalActivityOptions{
		CancellationPolicy: workflow.ActivityCancellationAbandon,
	})
	if err == nil || !strings.Contains(err.Error(), "try_cancel or wait_cancellation_completed") {
		t.Fatalf("abandon = %v", err)
	}
}

func TestLocalReportKeepsTheFailureTypeAndRetryDecision(t *testing.T) {
	completed := localReport(slog.Default(), mustAvro(t, "done"), nil, avro.DecodeOptions{})
	if completed["outcome"] != "completed" || completed["result"].(avroEnvelope).Codec != "avro" {
		t.Fatalf("completed = %v", completed)
	}
	failed := localReport(slog.Default(), nil, &dw.ApplicationError{Type: "ledger.closed", Message: "closed", NonRetryable: true}, avro.DecodeOptions{})
	if failed["outcome"] != "failed" || failed["exception_type"] != "ledger.closed" || failed["message"] != "closed" || failed["non_retryable"] != true {
		t.Fatalf("failed = %v", failed)
	}
	if plain := localReport(slog.Default(), nil, errors.New("plain"), avro.DecodeOptions{}); plain["outcome"] != "failed" || plain["message"] != "plain" || plain["exception_type"] == "" {
		t.Fatalf("plain error = %v", plain)
	}
}

// The answers to updates commit before the next attempt. Once the history has
// them, the handlers run for their effect, and the claim goes on to the attempt.
func TestUpdatesAreAnsweredBeforeTheNextLocalAttempt(t *testing.T) {
	start := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	history := localHistory(t, start, "ActivityRetryScheduled")
	update := func(id, name string) []historyEvent {
		names := strings.NewReplacer("update-1", id, "command-1", "command-"+id, `"record"`, `"`+name+`"`)
		accepted := updateAdmissionFixture(t, "in")
		accepted.Sequence, accepted.Payload = len(history)+1, json.RawMessage(names.Replace(string(accepted.Payload)))
		return []historyEvent{accepted, {Sequence: len(history) + 2, Kind: "UpdateApplied", Payload: json.RawMessage(`{"update_id":"` + id + `"}`)}}
	}
	history = append(history, update("update-1", "record")...)
	history = append(history, update("update-2", "fail")...)
	handled := 0
	options := preparedReplayOptions(t)
	options.runID = "run-1"
	options.updateHandlers = map[string]registeredHandler[workflow.Context]{
		"record": bindHandler(RegistrationSite{}, func(workflow.Context, string) (string, error) { handled++; return "noted", nil }),
		"fail":   bindHandler(RegistrationSite{}, func(workflow.Context, string) (string, error) { handled++; return "", errors.New("no") }),
	}
	handler := bindHandler(RegistrationSite{}, func(ctx workflow.Context, _ dw.Unit) (string, error) {
		return workflow.CallLocalActivity(ctx, localRef, localInput{Order: "42"})
	})
	input := mustAvro(t, dw.Unit{})
	result, _ := runWorkflowReplay(t.Context(), history, start, input, handler, options)
	intent := result.preparedIntent
	if result.err != nil || intent == nil || handled != 2 || intent.start != 2 || len(intent.checkpoint) != 2 ||
		intent.checkpoint[0].Type != "complete_update" || intent.checkpoint[1].Type != "fail_update" {
		t.Fatalf("replay = %+v, %+v, %v", result, intent, result.err)
	}
	for index, failure := range []string{"", "failure-2"} {
		names := strings.NewReplacer("update-1", intent.checkpoint[index].UpdateID, `"record"`, []string{`"record"`, `"fail"`}[index])
		outcome := updateOutcomeFixture(t, len(history)+1, failure, encodeHistoryValue(t, "noted"))
		outcome.Payload = json.RawMessage(names.Replace(string(outcome.Payload)))
		history = append(history, outcome)
	}
	handled = 0
	result, _ = runWorkflowReplay(t.Context(), history, start, input, handler, options)
	intent = result.preparedIntent
	if result.err != nil || intent == nil || handled != 2 || len(intent.checkpoint) != 0 || len(intent.calls) != 1 || intent.calls[0].attempt != 2 {
		t.Fatalf("replay with the answers = %+v, %+v, %v", result, intent, result.err)
	}
}

// preparedServer fakes Native's prepared attempt routes for one claim.
type preparedServer struct {
	t  *testing.T
	mu sync.Mutex
	// fence answers control for an attempt with a scope cancellation.
	fence    bool
	released bool
	requests []string
	reports  map[string]map[string]any
	acks     []string
	prepared int
	// busy answers this many control and outcome requests each with 503.
	busy map[string]int
	// live refuses this many recoveries while the lost attempt's lease runs.
	live int
	// limit refuses a larger outcome with 413.
	limit int
	// ended is an attempt that history says has ended.
	ended string
	// taken refuses every request but an ended attempt's: another worker has the task.
	taken bool
	// slow is how long the answers to control and outcome requests take.
	slow    time.Duration
	arrived map[string]time.Time
	// admission is how long the answer to a preparation takes, and refused the
	// reason why the second call gets no attempt. With lost, another worker has
	// the task from then on, and with cancelled the attempts are fenced.
	admission       time.Duration
	refused         string
	lost, cancelled bool
	// again runs the calls this many more times.
	again int
}

func (server *preparedServer) ServeHTTP(w http.ResponseWriter, request *http.Request) {
	body, _ := io.ReadAll(request.Body)
	var fields map[string]any
	if err := json.Unmarshal(body, &fields); err != nil {
		server.t.Errorf("%s body %s: %v", request.URL.Path, body, err)
	}
	if fields["lease_owner"] != "owner" || fields["workflow_task_attempt"] != 2.0 {
		server.t.Errorf("%s fence = %v", request.URL.Path, fields)
	}
	path := strings.TrimPrefix(request.URL.Path, workflowFixturePath)
	if strings.HasSuffix(path, "/control") || strings.HasSuffix(path, "/outcome") {
		server.mu.Lock()
		if server.arrived == nil {
			server.arrived = map[string]time.Time{}
		}
		server.arrived[path] = time.Now()
		server.mu.Unlock()
		time.Sleep(server.slow)
	} else if path == "/local-activities/prepare" {
		time.Sleep(server.admission)
	}
	server.mu.Lock()
	defer server.mu.Unlock()
	server.requests = append(server.requests, path)
	lease := time.Now().Add(time.Minute).UTC().Format(time.RFC3339Nano)
	if kind := path[strings.LastIndex(path, "/")+1:]; server.busy[kind] > 0 {
		server.busy[kind]--
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = io.WriteString(w, `{"reason":"backend_unavailable"}`)
		return
	}
	refusal := ""
	if server.taken && path != "/local-activities/prepare" {
		refusal = "workflow_claim_mismatch"
	}
	if server.ended != "" && strings.Contains(path, "/"+server.ended+"/") {
		refusal = attemptAlreadyEnded
	}
	if refusal != "" {
		w.WriteHeader(http.StatusConflict)
		_, _ = fmt.Fprintf(w, `{"reason":%q}`, refusal)
		return
	}
	switch {
	case path == "/local-activities/recover":
		if fields["sequence"] != 2.0 || fields["descriptor"] == nil {
			server.t.Errorf("recover body = %v", fields)
		}
		if server.live > 0 {
			server.live--
			w.WriteHeader(http.StatusConflict)
			_, _ = io.WriteString(w, `{"recovered":false,"reason":"local_activity_previous_attempt_live"}`)
			return
		}
		_, _ = io.WriteString(w, `{"recovered":true,"duplicate":false,"reason":null,"event_type":"ActivityRetryScheduled","claim_released":false}`)
	case path == "/heartbeat":
		_, _ = fmt.Fprintf(w, `{"renewed":true,"lease_expires_at":%q}`, lease)
	case path == "/local-activities/prepare":
		server.prepared++
		sequence := fields["sequence"].(float64)
		if fields["worker_attempt_id"] != localAttemptID("task-1", 2, int(sequence), 1) {
			server.t.Errorf("worker attempt id = %v", fields["worker_attempt_id"])
		}
		if server.refused != "" && sequence == 2 {
			server.taken, server.fence = server.lost, server.cancelled
			w.WriteHeader(http.StatusConflict)
			_, _ = fmt.Fprintf(w, `{"prepared":false,"reason":%q}`, server.refused)
			return
		}
		_, _ = fmt.Fprintf(w, `{"prepared":true,"duplicate":false,"reason":null,"activity_execution_id":"exec-%v",`+
			`"activity_attempt_id":"attempt-%v","attempt_number":1,"workflow_task_id":"task-1","lease_expires_at":%q}`, sequence, sequence, lease)
	case strings.HasSuffix(path, "/control") || strings.HasSuffix(path, "/heartbeat"):
		if server.fence {
			_, _ = io.WriteString(w, `{"active":false,"stop_required":true,"reason":"cancellation_scope_requested","fenced":true,`+
				`"cancellation_scope":{"request_id":"scope-request"},"history_refresh_page_token":"MA=="}`)
			return
		}
		_, _ = fmt.Fprintf(w, `{"active":true,"renewed":true,"reason":null,"workflow_lease_expires_at":%q}`, lease)
	case strings.HasSuffix(path, "/outcome") && server.limit > 0 && len(body) > server.limit:
		w.WriteHeader(http.StatusRequestEntityTooLarge)
		_, _ = io.WriteString(w, `{"reason":"payload_too_large"}`)
	case strings.HasSuffix(path, "/outcome"):
		attempt := strings.Split(path, "/")[2]
		if server.reports == nil {
			server.reports = map[string]map[string]any{}
		}
		report, _ := fields["report"].(map[string]any)
		server.reports[attempt] = report
		// Native releases the claim only when it schedules a retry.
		released := server.released && report["outcome"] != "completed" && report["non_retryable"] != true
		_, _ = fmt.Fprintf(w, `{"recorded":true,"duplicate":false,"reason":null,"event_type":"ActivityCompleted","claim_released":%t}`, released)
	case strings.HasSuffix(path, "/acknowledge-cancellation"):
		server.acks = append(server.acks, fmt.Sprint(fields["request_id"]))
		_, _ = io.WriteString(w, `{"acknowledged":true,"duplicate":false,"reason":null,"history_event_id":"ack-1"}`)
	case path == "/history":
		_, _ = io.WriteString(w, `{"task_id":"task-1","workflow_task_attempt":2,"last_history_sequence":2,`+
			`"history_events":[{"sequence":1,"event_type":"StartAccepted"},{"sequence":2,"event_type":"WorkflowStarted"}]}`)
	default:
		server.t.Errorf("unknown test route %s", request.URL.Path)
		w.WriteHeader(http.StatusNotFound)
	}
}

func (server *preparedServer) calls(suffix string) int {
	server.mu.Lock()
	defer server.mu.Unlock()
	count := 0
	for _, path := range server.requests {
		if strings.HasSuffix(path, suffix) {
			count++
		}
	}
	return count
}

func runPreparedAttempts(t *testing.T, server *preparedServer, activity func(context.Context, localInput) (string, error),
	calls ...preparedCall,
) error {
	t.Helper()
	server.t = t
	previous := localLeaseRenewal
	localLeaseRenewal = 20 * time.Millisecond
	t.Cleanup(func() { localLeaseRenewal = previous })
	http := httptest.NewServer(server)
	t.Cleanup(http.Close)
	client, err := transport.New(transport.Config{Endpoint: http.URL})
	if err != nil {
		t.Fatal(err)
	}
	r := &Registration{
		http: client, workerID: "owner", taskQueue: "queue", token: fixtureFence,
		logger:     slog.New(slog.NewTextHandler(io.Discard, nil)),
		activities: map[string]registeredHandler[context.Context]{"fixture.local": bindHandler(RegistrationSite{}, activity)},
	}
	claim := newWorkflowClaimFixture(t)
	ctx, lease, cancel := newWorkflowLease(t.Context(), claim.LeaseExpires, time.Now())
	defer cancel()
	local := &localActivities{registration: r, ctx: ctx, lease: lease, claim: &claim, path: workflowFixturePath}
	history := workflowHistoryPage{Events: claim.Events}
	for range 1 + server.again {
		if _, err := r.runPrepared(ctx, workflowFixturePath, &claim, history, &preparedIntent{calls: calls}, local); err != nil {
			return err
		}
	}
	return nil
}

func preparedTestCall(t *testing.T, sequence int, order, policy string) preparedCall {
	descriptor := localDescriptor("fixture.local", encodeHistoryValue(t, []any{localInput{Order: order}}), workflowcontext.ActivityOptions{
		CancellationPolicy: policy,
	}, rootScope)
	return preparedCall{sequence: sequence, descriptor: descriptor, attempt: 1}
}

// retried lets the call's first failure schedule a retry.
func retried(call preparedCall) preparedCall {
	call.descriptor.RetryPolicy = &workflowcontext.ActivityRetryPolicy{MaxAttempts: 2}
	return call
}

// Each local activity is shorter than the time between two renewals. Together
// they can take longer than the lease.
func TestShortPreparedLocalActivitiesInARowRenewTheLease(t *testing.T) {
	server := &preparedServer{again: 30}
	if err := runPreparedAttempts(t, server, func(context.Context, localInput) (string, error) {
		time.Sleep(5 * time.Millisecond)
		return "ok", nil
	}, preparedTestCall(t, 1, "ok", "")); err != nil {
		t.Fatal(err)
	}
	if renewals := server.calls("/heartbeat"); renewals < 5 || renewals > 20 {
		t.Errorf("%d renewals in 31 local activities", renewals)
	}
}

// Workflow code can still renew the lease after the worker gave the task up. The
// Server's clock can be any time away from the worker's.
func TestALateRenewalDoesNotBringATaskBack(t *testing.T) {
	for _, ahead := range []time.Duration{0, time.Hour, -time.Hour} {
		began := time.Now()
		server := began.Add(ahead)
		ends := server.Add(200 * time.Millisecond)
		task, lease, cancel := newWorkflowLease(t.Context(), ends, server)
		defer cancel()
		if !lease.extend(ends.Add(200 * time.Millisecond)) {
			t.Fatalf("%s: a renewal in time didn't count", ahead)
		}
		<-task.Done()
		if held := time.Since(began); held < 350*time.Millisecond || held > 5*time.Second {
			t.Errorf("%s: the worker held the task for %s", ahead, held)
		}
		if end := lease.end(); lease.extend(ends.Add(time.Minute)) || !lease.end().Equal(end) {
			t.Errorf("%s: the lease went on until %v", ahead, lease.end())
		}
	}
}

// The time limit of an attempt runs until the Server has its outcome. So a final
// outcome goes out as soon as the callback has returned, whatever still runs or
// waits for an answer.
func TestPreparedLocalOutcomesWaitForNoOtherRequest(t *testing.T) {
	server := &preparedServer{slow: 600 * time.Millisecond}
	began := time.Now()
	err := runPreparedAttempts(t, server, func(_ context.Context, in localInput) (string, error) {
		switch in.Order {
		case "long":
			time.Sleep(time.Second)
		case "fail":
			time.Sleep(100 * time.Millisecond)
			return "", &dw.ApplicationError{Type: "declined", Message: "declined", NonRetryable: true}
		default:
			time.Sleep(100 * time.Millisecond)
		}
		return "ok", nil
	}, preparedTestCall(t, 1, "ok", ""), preparedTestCall(t, 2, "ok", ""), preparedTestCall(t, 3, "fail", ""),
		retried(preparedTestCall(t, 4, "fail", "")), preparedTestCall(t, 5, "long", ""))
	if err != nil {
		t.Fatal(err)
	}
	for number := range 4 {
		path := fmt.Sprintf("/local-activities/attempt-%d/outcome", number+1)
		if after := server.arrived[path].Sub(began); after < 0 || after > 400*time.Millisecond {
			t.Errorf("%s arrived after %v", path, after)
		}
	}
}

func TestPreparedLocalAttemptRecordsHeartbeatsAndItsOutcome(t *testing.T) {
	server := &preparedServer{}
	err := runPreparedAttempts(t, server, func(ctx context.Context, in localInput) (string, error) {
		if err := RecordActivityHeartbeat(ctx, ActivityProgress{Message: "working"}); err != nil {
			return "", err
		}
		info, _ := ActivityInfoFromContext(ctx)
		if info.AttemptID != "attempt-3" || info.ExecutionID != "exec-3" || info.AttemptNumber != 1 {
			return "", fmt.Errorf("activity info = %+v", info)
		}
		time.Sleep(60 * time.Millisecond)
		return "done " + in.Order, nil
	}, preparedTestCall(t, 3, "42", ""))
	if err != nil {
		t.Fatal(err)
	}
	report := server.reports["attempt-3"]
	if report["outcome"] != "completed" || server.calls("/attempt-3/heartbeat") != 1 || server.calls("/control") == 0 || server.calls("/history") != 1 {
		t.Fatalf("report = %v, requests = %v", report, server.requests)
	}
	result, _ := report["result"].(map[string]any)
	if result["codec"] != "avro" || result["blob"] != encodeHistoryValue(t, "done 42") || len(result) != 2 {
		t.Fatalf("result envelope = %v", result)
	}
}

// An attempt outlives a Server that can't answer for a while, and its outcome is
// sent again. Otherwise it would count as interrupted and run a second time.
func TestPreparedLocalAttemptOutlivesABusyServer(t *testing.T) {
	server := &preparedServer{busy: map[string]int{"control": 9, "outcome": 9}}
	runs := 0
	err := runPreparedAttempts(t, server, func(ctx context.Context, _ localInput) (string, error) {
		runs++
		select {
		case <-ctx.Done():
			return "", context.Cause(ctx)
		case <-time.After(400 * time.Millisecond):
			return "done", nil
		}
	}, preparedTestCall(t, 3, "42", ""))
	if report := server.reports["attempt-3"]; err != nil || runs != 1 || report["outcome"] != "completed" {
		t.Fatalf("error = %v, runs = %d, report = %v, requests = %v", err, runs, report, server.requests)
	}
}

// The time limit of an attempt runs from its admission. So its callback starts
// then, and a final outcome goes out while others still wait for theirs.
func TestPreparedLocalCallbacksStartWithTheirAdmission(t *testing.T) {
	server := &preparedServer{admission: 200 * time.Millisecond, busy: map[string]int{"prepare": 1}}
	var runs atomic.Int32
	err := runPreparedAttempts(t, server, func(_ context.Context, in localInput) (string, error) {
		runs.Add(1)
		if in.Order == "fail" {
			return "", &dw.ApplicationError{Type: "declined", Message: "declined", NonRetryable: true}
		}
		return "ok", nil
	}, preparedTestCall(t, 1, "ok", ""), preparedTestCall(t, 2, "fail", ""), preparedTestCall(t, 3, "ok", ""))
	var order []string
	for _, path := range server.requests {
		if !strings.HasSuffix(path, "/control") && path != "/heartbeat" {
			order = append(order, strings.TrimPrefix(path, "/local-activities/"))
		}
	}
	want := []string{"prepare", "prepare", "attempt-1/outcome", "prepare", "attempt-2/outcome", "prepare", "attempt-3/outcome", "/history"}
	if err != nil || runs.Load() != 3 || !slices.Equal(order, want) {
		t.Fatalf("error = %v, runs = %d, requests = %v", err, runs.Load(), order)
	}
}

// The second of three calls gets no attempt while the first one's callback runs.
func TestPreparedLocalAdmissionRefusedBesideARunningCallback(t *testing.T) {
	for name, test := range map[string]struct {
		server   *preparedServer
		err      error
		prepared int
		reports  []string
		acks     []string
		stopped  bool
	}{
		"the task is lost": {
			server: &preparedServer{refused: "workflow_claim_mismatch", lost: true}, err: errLocalClaimLost, prepared: 2, stopped: true,
		},
		"its retry isn't due": {
			server: &preparedServer{refused: "local_activity_retry_not_due"}, err: errPreparedWaiting, prepared: 3,
			reports: []string{"attempt-1", "attempt-3"},
		},
		"the run or the scope is cancelled": {
			server: &preparedServer{refused: "cancellation_requested", cancelled: true}, prepared: 2,
			acks: []string{"scope-request"}, stopped: true,
		},
		"for another reason": {
			server: &preparedServer{refused: "local_activity_deadline_expired"}, prepared: 2, reports: []string{"attempt-1"},
		},
	} {
		t.Run(name, func(t *testing.T) {
			var stopped atomic.Bool
			err := runPreparedAttempts(t, test.server, func(ctx context.Context, _ localInput) (string, error) {
				select {
				case <-ctx.Done():
					stopped.Store(true)
					return "", ctx.Err()
				case <-time.After(300 * time.Millisecond):
					return "ok", nil
				}
			}, preparedTestCall(t, 1, "a", "wait_cancellation_completed"), preparedTestCall(t, 2, "b", "wait_cancellation_completed"),
				preparedTestCall(t, 3, "c", "wait_cancellation_completed"))
			time.Sleep(50 * time.Millisecond) // A lost callback ends beside the task.
			test.server.mu.Lock()
			defer test.server.mu.Unlock()
			reports := slices.Sorted(maps.Keys(test.server.reports))
			if !errors.Is(err, test.err) || test.server.prepared != test.prepared || !slices.Equal(reports, test.reports) ||
				!slices.Equal(test.server.acks, test.acks) || stopped.Load() != test.stopped {
				t.Fatalf("error = %v, %d admissions, reports = %v, acknowledged = %v, stopped = %v\n%v",
					err, test.server.prepared, reports, test.server.acks, stopped.Load(), test.server.requests)
			}
		})
	}
}

func TestPreparedLocalGroupRecordsARetryAfterItsCompletions(t *testing.T) {
	server := &preparedServer{released: true}
	release := make(chan struct{})
	err := runPreparedAttempts(t, server, func(_ context.Context, in localInput) (string, error) {
		if in.Order == "fail" {
			close(release)
			return "", &dw.ApplicationError{Type: "busy", Message: "busy"}
		}
		<-release
		time.Sleep(50 * time.Millisecond)
		return "ok", nil
	}, retried(preparedTestCall(t, 1, "fail", "")), preparedTestCall(t, 2, "ok", ""))
	server.mu.Lock()
	defer server.mu.Unlock()
	if !errors.Is(err, errPreparedReleased) {
		t.Fatalf("err = %v", err)
	}
	var outcomes []string
	for _, path := range server.requests {
		if strings.HasSuffix(path, "/outcome") {
			outcomes = append(outcomes, strings.Split(path, "/")[2])
		}
	}
	// The failure releases the claim, so the completion goes first.
	if !slices.Equal(outcomes, []string{"attempt-2", "attempt-1"}) || server.reports["attempt-1"]["exception_type"] != "busy" {
		t.Fatalf("outcomes = %v, reports = %v", outcomes, server.reports)
	}
}

func TestPreparedLocalGroupRecordsNonRetryableFailuresBeforeRetries(t *testing.T) {
	server := &preparedServer{released: true}
	var returned sync.WaitGroup
	returned.Add(2)
	err := runPreparedAttempts(t, server, func(_ context.Context, in localInput) (string, error) {
		returned.Done()
		returned.Wait()
		if in.Order == "final" {
			return "", &dw.ApplicationError{Type: "ledger.closed", Message: "closed", NonRetryable: true}
		}
		return "", &dw.ApplicationError{Type: "busy", Message: "busy"}
	}, retried(preparedTestCall(t, 1, "retry", "")), preparedTestCall(t, 2, "final", ""))
	server.mu.Lock()
	defer server.mu.Unlock()
	if !errors.Is(err, errPreparedReleased) {
		t.Fatalf("err = %v", err)
	}
	var outcomes []string
	for _, path := range server.requests {
		if strings.HasSuffix(path, "/outcome") {
			outcomes = append(outcomes, strings.Split(path, "/")[2])
		}
	}
	// The retry releases the claim, so the non-retryable failure goes first
	// even though it is the second member.
	if !slices.Equal(outcomes, []string{"attempt-2", "attempt-1"}) || server.reports["attempt-2"]["non_retryable"] != true {
		t.Fatalf("outcomes = %v, reports = %v", outcomes, server.reports)
	}
}

// The Server can end an attempt at its time limit before the worker asks.
func TestPreparedLocalAttemptEndedByTheServerLeavesTheOthers(t *testing.T) {
	for name, returns := range map[string]bool{"while it runs": false, "before its outcome arrives": true} {
		for _, taken := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, task taken %t", name, taken), func(t *testing.T) {
				server := &preparedServer{ended: "attempt-1", taken: taken}
				err := runPreparedAttempts(t, server, func(ctx context.Context, in localInput) (string, error) {
					if in.Order == "limited" && returns {
						return "late", nil
					}
					if in.Order == "limited" {
						<-ctx.Done()
						return "", ctx.Err()
					}
					select {
					case <-ctx.Done():
						return "", ctx.Err()
					case <-time.After(100 * time.Millisecond):
						return "done", nil
					}
				}, preparedTestCall(t, 1, "limited", ""), preparedTestCall(t, 2, "other", ""))
				if taken != errors.Is(err, errLocalClaimLost) || !taken && err != nil {
					t.Fatalf("err = %v", err)
				}
				if report := server.reports["attempt-2"]; !taken && (report["outcome"] != "completed" || server.calls("/history") != 1) {
					t.Fatalf("the other one reported %v, requests = %v", report, server.requests)
				}
			})
		}
	}
	t.Run("and its function goes on", func(t *testing.T) {
		server := &preparedServer{ended: "attempt-1"}
		var refused atomic.Int32
		beside, after, returned := make(chan struct{}), make(chan struct{}), make(chan struct{})
		err := runPreparedAttempts(t, server, func(ctx context.Context, in localInput) (string, error) {
			if in.Order == "other" {
				<-beside
				time.Sleep(60 * time.Millisecond)
				return "done", ctx.Err()
			}
			defer close(returned)
			<-ctx.Done()
			beat := func() {
				for range 20 {
					if RecordActivityHeartbeat(context.WithoutCancel(ctx), ActivityProgress{Message: "still here"}) != nil {
						refused.Add(1)
					}
				}
			}
			beat()
			close(beside)
			<-after
			beat()
			return "too late", nil
		}, preparedTestCall(t, 1, "limited", ""), preparedTestCall(t, 2, "other", ""))
		close(after)
		if err != nil {
			t.Fatal(err)
		}
		select {
		case <-returned:
		case <-time.After(5 * time.Second):
			t.Fatal("the function hangs in a heartbeat after the group has ended")
		}
		if refused.Load() != 40 || server.calls("/attempt-1/heartbeat") != 40 {
			t.Fatalf("%d of %d heartbeats were refused", refused.Load(), server.calls("/attempt-1/heartbeat"))
		}
		if server.reports["attempt-2"]["outcome"] != "completed" || server.calls("/attempt-1/outcome") != 0 {
			t.Fatalf("reports = %v, requests = %v", server.reports, server.requests)
		}
	})
	t.Run("alone, task taken", func(t *testing.T) {
		server := &preparedServer{ended: "attempt-1", taken: true}
		err := runPreparedAttempts(t, server, func(ctx context.Context, _ localInput) (string, error) {
			<-ctx.Done()
			return "", ctx.Err()
		}, preparedTestCall(t, 1, "limited", ""))
		if !errors.Is(err, errLocalClaimLost) {
			t.Fatalf("err = %v", err)
		}
	})
}

func TestPreparedLocalRecoveryWaitsForTheLostAttemptsLease(t *testing.T) {
	server := &preparedServer{live: 2}
	call := preparedTestCall(t, 2, "42", "")
	call.recover = true
	err := runPreparedAttempts(t, server, func(context.Context, localInput) (string, error) {
		return "", errors.New("recovery ran the activity")
	}, call)
	if err != nil {
		t.Fatal(err)
	}
	if server.calls("/local-activities/recover") != 3 || server.calls("/history") != 1 || server.prepared != 0 {
		t.Fatalf("requests = %v", server.requests)
	}
}

func TestPreparedLocalScopeCancellationFollowsItsPolicy(t *testing.T) {
	for _, policy := range []string{"try_cancel", "wait_cancellation_completed"} {
		t.Run(policy, func(t *testing.T) {
			server := &preparedServer{fence: true}
			returned := make(chan error, 1)
			err := runPreparedAttempts(t, server, func(ctx context.Context, _ localInput) (string, error) {
				<-ctx.Done()
				time.Sleep(30 * time.Millisecond)
				returned <- context.Cause(ctx)
				return "", context.Cause(ctx)
			}, preparedTestCall(t, 2, "42", policy))
			if err != nil {
				t.Fatal(err)
			}
			if len(server.reports) != 0 {
				t.Errorf("a cancelled attempt reported an outcome: %v", server.reports)
			}
			if policy == "try_cancel" {
				if len(server.acks) != 0 {
					t.Errorf("try_cancel acknowledged its stop: %v", server.acks)
				}
				return
			}
			select {
			case cause := <-returned:
				if !errors.Is(cause, ErrActivityCancelled) {
					t.Errorf("callback cause = %v", cause)
				}
			default:
				t.Fatal("the stop was acknowledged before the callback returned")
			}
			if !slices.Equal(server.acks, []string{"scope-request"}) {
				t.Errorf("acknowledgements = %v", server.acks)
			}
		})
	}
}

// A checkpoint can hold the outcome of a local activity that has run. If it is
// lost, the next claim runs that activity again.
func TestCheckpointsOutlastABusyServer(t *testing.T) {
	t.Parallel()
	const reached = "history_reached"
	for route, checkpoint := range map[string]func(*Registration, *workflowClaim, []workflowCommand) error{
		"/task/cancellation-scopes/checkpoint": func(r *Registration, claim *workflowClaim, commands []workflowCommand) error {
			_, err := r.checkpointScopePrefix(t.Context(), "/task", claim, workflowHistoryPage{}, &scopeIntent{route: "open", checkpoint: commands, start: 1})
			return err
		},
		"/task/local-activities/checkpoint-group": func(r *Registration, claim *workflowClaim, commands []workflowCommand) error {
			_, err := r.admitLocalGroup(t.Context(), "/task", claim, workflowHistoryPage{}, 1, commands)
			return err
		},
	} {
		t.Run(route, func(t *testing.T) {
			t.Parallel()
			var sent []string
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
				body, _ := io.ReadAll(request.Body)
				switch {
				case request.URL.Path != route:
					w.WriteHeader(http.StatusConflict)
					_, _ = fmt.Fprintf(w, `{"reason":%q}`, reached)
				case len(sent) < 2:
					sent = append(sent, string(body))
					w.WriteHeader(http.StatusServiceUnavailable)
					_, _ = fmt.Fprint(w, `{"reason":"a_reason_of_a_later_server"}`)
				default:
					sent = append(sent, string(body))
					_, _ = fmt.Fprint(w, `{"checkpointed":true,"task_id":"task","start_sequence":1}`)
				}
			}))
			defer server.Close()
			client, err := transport.New(transport.Config{Endpoint: server.URL})
			if err != nil {
				t.Fatal(err)
			}
			claim := &workflowClaim{TaskID: "task", RunID: "run", workflowFence: workflowFence{LeaseOwner: "worker", Attempt: 1}}
			err = checkpoint(&Registration{http: client}, claim, []workflowCommand{{Type: "start_timer"}})
			var refused *transport.Error
			if !errors.As(err, &refused) || refused.Code != reached {
				t.Errorf("the claim did not go on after the checkpoint: %v", err)
			}
			if len(sent) != 3 || sent[0] != sent[1] || sent[0] != sent[2] {
				t.Errorf("the checkpoint was sent as %q, want the same request three times", sent)
			}
			// The next one can start at the same step, after the answer to an update.
			_ = checkpoint(&Registration{http: client}, claim, []workflowCommand{{Type: "record_side_effect"}})
			var first, next struct {
				ID string `json:"checkpoint_id"`
			}
			if err := errors.Join(json.Unmarshal([]byte(sent[0]), &first), json.Unmarshal([]byte(sent[len(sent)-1]), &next)); err != nil {
				t.Fatal(err)
			}
			if first.ID == "" || next.ID == first.ID {
				t.Errorf("two checkpoints have the IDs %q and %q", first.ID, next.ID)
			}
		})
	}
}
