package worker

import (
	"context"
	"encoding/json"
	"errors"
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

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/internal/transport"
	"go.durable-workflow.com/sdk/internal/workflowcontext"
	"go.durable-workflow.com/sdk/workflow"
)

func TestPreparedLocalOfferNeedsLocalActivitiesAndTheServer(t *testing.T) {
	if preparedLocalOffer(false, true, true, nil) != nil || preparedLocalOffer(true, false, true, nil) != nil {
		t.Fatal("prepared local activities offered without eligibility or advertisement")
	}
	offer := preparedLocalOffer(true, true, true, []string{"wait_cancellation_completed", "abandon", "try_cancel", "try_cancel"})
	if offer == nil || !offer.groups || !slices.Equal(offer.policies, []string{"wait_cancellation_completed", "try_cancel"}) {
		t.Fatalf("offer = %+v", offer)
	}
	if offer := preparedLocalOffer(true, true, false, nil); offer == nil || offer.groups || len(offer.policies) != 0 {
		t.Fatalf("offer without groups or policies = %+v", offer)
	}
}

// preparedScopeCapability lists local activities as scope members, as
// Native 3.62.0 does.
func preparedScopeCapability() *cancellationScopeCapability {
	capability := scopeCapability()
	capability.MemberKinds = append(capability.MemberKinds, localActivityKind)
	return capability
}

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

func preparedReplayOptions(t *testing.T, support *preparedLocalSupport) replayOptions {
	return replayOptions{
		cooperativeCancellation: true, cancellationScopes: preparedScopeCapability(), scopeDelivery: true,
		prepared: support, local: &unusedLocalRunner{t: t},
	}
}

func TestScopedLocalActivityAsksTheClaimToPrepareIt(t *testing.T) {
	history := append(scopeTestStart(), scopeOpened(t, 3, 1, "scope-1", rootScope, false))
	support := &preparedLocalSupport{groups: true, policies: []string{"try_cancel", "wait_cancellation_completed"}}
	call := func(policy workflow.ActivityCancellationPolicy) func(ctx workflow.Context, _ *workflow.CancellationScope) error {
		return func(ctx workflow.Context, _ *workflow.CancellationScope) error {
			_, err := workflow.CallLocalActivityWithOptions(ctx, localRef, localInput{Order: "42"}, workflow.LocalActivityOptions{
				StartToCloseTimeout: 5 * time.Second, CancellationPolicy: policy,
				RetryPolicy: &workflow.ActivityRetryPolicy{MaxAttempts: 2},
			})
			return err
		}
	}
	result := runScopeWorkflow(t, history, preparedReplayOptions(t, support), call(workflow.ActivityCancellationWaitForStop))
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

	unlisted := runScopeWorkflow(t, history, preparedReplayOptions(t, &preparedLocalSupport{}), call(workflow.ActivityCancellationWaitForStop))
	var refused *workflow.CancellationScopeError
	if !errors.As(unlisted.err, &refused) || refused.Reason != workflow.CancellationScopePolicyNotSupported {
		t.Fatalf("unlisted policy = %v", unlisted.err)
	}
	without := runScopeWorkflow(t, history, preparedReplayOptions(t, nil), call(""))
	if !errors.As(without.err, &refused) || refused.Reason != workflow.CancellationScopeMemberNotSupported {
		t.Fatalf("without prepared local activities = %v", without.err)
	}
}

func TestPreparedLocalActivityCannotFollowAnInlineLocalActivity(t *testing.T) {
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
	options := preparedReplayOptions(t, &preparedLocalSupport{})
	options.runID = "run-1"
	result, _ := runWorkflowReplay(t.Context(), scopeTestStart(), time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC), input, handler, options)
	if result.err == nil || !strings.Contains(result.err.Error(), "cannot follow a local activity outside every scope") {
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
	options := preparedReplayOptions(t, &preparedLocalSupport{groups: true})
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

	options = preparedReplayOptions(t, &preparedLocalSupport{})
	refused, _ := runWorkflowReplay(t.Context(), scopeTestStart(), start, input, handler, options)
	if refused.err == nil || !strings.Contains(refused.err.Error(), "local activities cannot run inside parallel workflow branches") {
		t.Fatalf("without groups = %+v, %v", refused, refused.err)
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
	completed := localReport(mustAvro(t, "done"), nil, avro.DecodeOptions{})
	if completed["outcome"] != "completed" || completed["result"].(avroEnvelope).Codec != "avro" {
		t.Fatalf("completed = %v", completed)
	}
	failed := localReport(nil, &dw.ApplicationError{Type: "ledger.closed", Message: "closed", NonRetryable: true}, avro.DecodeOptions{})
	if failed["outcome"] != "failed" || failed["exception_type"] != "ledger.closed" || failed["message"] != "closed" || failed["non_retryable"] != true {
		t.Fatalf("failed = %v", failed)
	}
	if plain := localReport(nil, errors.New("plain"), avro.DecodeOptions{}); plain["outcome"] != "failed" || plain["message"] != "plain" || plain["exception_type"] == "" {
		t.Fatalf("plain error = %v", plain)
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
	// live refuses this many recoveries while the lost attempt's lease runs.
	live int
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
	server.mu.Lock()
	defer server.mu.Unlock()
	server.requests = append(server.requests, path)
	lease := time.Now().Add(time.Minute).UTC().Format(time.RFC3339Nano)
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
		_, _ = fmt.Fprintf(w, `{"prepared":true,"duplicate":false,"reason":null,"activity_execution_id":"exec-%v",`+
			`"activity_attempt_id":"attempt-%v","attempt_number":1,"workflow_task_id":"task-1","lease_expires_at":%q}`, sequence, sequence, lease)
	case strings.HasSuffix(path, "/control") || strings.HasSuffix(path, "/heartbeat"):
		if server.fence {
			_, _ = io.WriteString(w, `{"active":false,"stop_required":true,"reason":"cancellation_scope_requested","fenced":true,`+
				`"cancellation_scope":{"request_id":"scope-request"},"history_refresh_page_token":"MA=="}`)
			return
		}
		_, _ = fmt.Fprintf(w, `{"active":true,"renewed":true,"reason":null,"workflow_lease_expires_at":%q}`, lease)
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
		logger:        slog.New(slog.NewTextHandler(io.Discard, nil)),
		activities:    map[string]registeredHandler[context.Context]{"fixture.local": bindHandler(RegistrationSite{}, activity)},
		preparedLocal: &preparedLocalSupport{groups: true, policies: []string{"try_cancel", "wait_cancellation_completed"}},
	}
	claim := newWorkflowClaimFixture(t)
	ctx, lease, cancel := newWorkflowLease(t.Context(), claim.LeaseExpires)
	defer cancel()
	local := &localActivities{registration: r, ctx: ctx, lease: lease, claim: &claim, path: workflowFixturePath}
	history := workflowHistoryPage{Events: claim.Events}
	_, err = r.runPrepared(ctx, workflowFixturePath, &claim, history, &preparedIntent{calls: calls}, local)
	return err
}

func preparedTestCall(t *testing.T, sequence int, order, policy string) preparedCall {
	descriptor := localDescriptor("fixture.local", encodeHistoryValue(t, []any{localInput{Order: order}}), workflowcontext.ActivityOptions{
		CancellationPolicy: policy,
	}, rootScope)
	return preparedCall{sequence: sequence, descriptor: descriptor, attempt: 1}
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
	if report["outcome"] != "completed" || server.calls("/heartbeat") != 1 || server.calls("/control") == 0 || server.calls("/history") != 1 {
		t.Fatalf("report = %v, requests = %v", report, server.requests)
	}
	result, _ := report["result"].(map[string]any)
	if result["codec"] != "avro" || result["blob"] != encodeHistoryValue(t, "done 42") || len(result) != 2 {
		t.Fatalf("result envelope = %v", result)
	}
}

func TestPreparedLocalGroupRecordsFailuresAfterItsCompletions(t *testing.T) {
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
	}, preparedTestCall(t, 1, "fail", ""), preparedTestCall(t, 2, "ok", ""))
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
	}, preparedTestCall(t, 1, "retry", ""), preparedTestCall(t, 2, "final", ""))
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
