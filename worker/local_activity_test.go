package worker

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/workflow"
)

type localInput struct {
	Order string `json:"order"`
}

// localServer serves one workflow claim and records the worker's requests.
type localServer struct {
	t     *testing.T
	claim workflowClaim
	// storage is the namespace's external payload storage, if it has one.
	storage      *storageServer
	refuseRenew  atomic.Bool
	gone         atomic.Bool  // refuses the completion, because the task is somebody else's
	busy         atomic.Bool  // answers renewals with 503
	overdue      atomic.Bool  // answers renewals with a lease that is over
	slow         atomic.Int64 // the nanoseconds that a renewal's answer takes while an activity runs
	renewals     atomic.Int32
	mu           sync.Mutex
	registration map[string]any
	completion   map[string]any
	// checkpoints are the commands of each checkpoint. The history with them
	// can't be read, so the task then fails.
	checkpoints [][]any
	// refuseCheckpoints answers them with 409.
	refuseCheckpoints bool
	failure           map[string]any
	log               bytes.Buffer // what the worker logs
}

func (server *localServer) namespace() string {
	if server.storage == nil {
		return ""
	}
	return `,"namespace":` + strings.Replace(server.storage.discovery(), "fixture", "default", 1)
}

func (server *localServer) ServeHTTP(w http.ResponseWriter, request *http.Request) {
	body, _ := io.ReadAll(request.Body)
	decode := func() map[string]any {
		var fields map[string]any
		if err := json.Unmarshal(body, &fields); err != nil {
			server.t.Errorf("%s body %s: %v", request.URL.Path, body, err)
		}
		return fields
	}
	switch request.URL.Path {
	case "/api/cluster/info":
		_, _ = io.WriteString(w, strings.TrimSuffix(clusterInfo, "}")+
			`,"limits":{"max_payload_bytes":2097152,"max_workflow_task_completion_bytes":33554432}`+server.namespace()+`}`)
	case "/api/external-payloads/v1":
		request.Body = io.NopCloser(bytes.NewReader(body))
		server.storage.ServeHTTP(w, request)
	case "/api/worker/register":
		server.mu.Lock()
		server.registration = decode()
		server.mu.Unlock()
		_, _ = io.WriteString(w, `{"registered":true,"worker_id":"owner","task_queue":"queue","namespace":"default","runtime":"go","registration_token":"`+fixtureFence+`"}`)
	case workflowTaskPath + "/poll":
		writeWorkflowClaimFixture(w, server.claim)
	case workflowFixturePath + "/cancellation-scopes/checkpoint":
		checkpoint := decode()
		server.mu.Lock()
		server.checkpoints = append(server.checkpoints, checkpoint["commands"].([]any))
		server.mu.Unlock()
		if server.refuseCheckpoints {
			w.WriteHeader(http.StatusConflict)
			_, _ = io.WriteString(w, `{"reason":"refused"}`)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"checkpointed": true, "task_id": server.claim.TaskID, "start_sequence": checkpoint["start_sequence"]})
	case workflowFixturePath + "/history":
		w.WriteHeader(http.StatusNotFound)
	case workflowFixturePath + "/heartbeat":
		server.renewals.Add(1)
		if got := request.Header.Get(protocolHeader); got != protocolVersion {
			// Native accepts no other version for a task's heartbeat.
			server.t.Errorf("heartbeat protocol = %q", got)
		}
		fence := decode()
		if fence["lease_owner"] != "owner" || fence["workflow_task_attempt"] != 2.0 {
			server.t.Errorf("heartbeat fence = %v", fence)
		}
		time.Sleep(time.Duration(server.slow.Load()))
		if server.busy.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = io.WriteString(w, `{"reason":"backend_unavailable"}`)
			return
		}
		if server.refuseRenew.Load() {
			w.WriteHeader(http.StatusConflict)
			_, _ = io.WriteString(w, `{"reason":"task_not_leased"}`)
			return
		}
		lease := time.Minute
		if server.overdue.Load() {
			lease = -time.Second
		}
		_, _ = io.WriteString(w, `{"task_id":"task-1","workflow_task_attempt":2,"lease_owner":"owner","renewed":true,`+
			`"lease_expires_at":"`+time.Now().Add(lease).UTC().Format(time.RFC3339Nano)+`","run_status":"running","task_status":"leased"}`)
	case workflowFixturePath + "/complete":
		server.mu.Lock()
		server.completion = decode()
		server.mu.Unlock()
		if server.gone.Load() {
			w.WriteHeader(http.StatusConflict)
			_, _ = io.WriteString(w, `{"reason":"task_not_leased"}`)
			return
		}
		_, _ = io.WriteString(w, `{"task_id":"task-1","run_id":"run-1","workflow_task_attempt":2,"recorded":true,"outcome":"completed"}`)
	case workflowFixturePath + "/fail":
		server.mu.Lock()
		server.failure = decode()
		server.mu.Unlock()
		_, _ = io.WriteString(w, `{"task_id":"task-1","run_id":"run-1","workflow_task_attempt":2,"recorded":true,"outcome":"failed"}`)
	default:
		server.t.Errorf("unknown test route %s", request.URL.Path)
		w.WriteHeader(http.StatusNotFound)
	}
}

// runLocalWorkflow registers body as the claim's workflow and activity as
// fixture.local, and runs one workflow task.
func runLocalWorkflow(t *testing.T, server *localServer,
	body func(workflow.Context) (string, error), activity func(context.Context, localInput) (string, error),
) (*localServer, error) {
	t.Helper()
	server.t = t
	server.claim = newWorkflowClaimFixture(t)
	http := httptest.NewServer(server)
	t.Cleanup(http.Close)
	var registry Registry
	ref := durableworkflow.Workflow[durableworkflow.Unit, string](server.claim.Type)
	if err := RegisterWorkflow(&registry, ref, func(ctx workflow.Context, _ durableworkflow.Unit) (string, error) {
		return body(ctx)
	}); err != nil {
		t.Fatal(err)
	}
	if activity != nil {
		if err := RegisterActivity(&registry, durableworkflow.Activity[localInput, string]("fixture.local"), activity); err != nil {
			t.Fatal(err)
		}
	}
	worker, err := Register(t.Context(), &registry, Config{
		Endpoint: http.URL, WorkerID: "owner", TaskQueue: "queue",
		Logger: slog.New(slog.NewTextHandler(&server.log, &slog.HandlerOptions{Level: slog.LevelWarn})),
	})
	if err != nil {
		return server, err
	}
	_, err = worker.RunOneWorkflow(t.Context())
	return server, err
}

var localRef = durableworkflow.Activity[localInput, string]("fixture.local")

func localCommands(t *testing.T, completion map[string]any) []map[string]any {
	t.Helper()
	raw, _ := json.Marshal(completion["commands"])
	var commands []map[string]any
	if err := json.Unmarshal(raw, &commands); err != nil {
		t.Fatal(err)
	}
	return commands
}

// Many short local activities cost about one renewal a second, not two each.
func TestShortLocalActivitiesShareARenewal(t *testing.T) {
	start := time.Now()
	server, err := runLocalWorkflow(t, &localServer{}, func(ctx workflow.Context) (string, error) {
		for range 100 {
			if _, err := workflow.CallLocalActivity(ctx, localRef, localInput{}); err != nil {
				return "", err
			}
		}
		return "done", nil
	}, func(context.Context, localInput) (string, error) { return "done", nil })
	if err != nil {
		t.Fatal(err)
	}
	if renewals, most := server.renewals.Load(), 1+int32(time.Since(start)/localLeaseRenewal); renewals < 1 || renewals > most {
		t.Errorf("renewals = %d, want 1 to %d", renewals, most)
	}
	if commands := localCommands(t, server.completion); len(commands) != 101 {
		t.Errorf("the task has %d commands, want 101", len(commands))
	}
}

// After a long local activity the worker asks again, also if the last renewal
// during the activity was only a moment ago. So no other one starts on a lost claim.
func TestNoLocalActivityStartsOnAClaimThatALongOneLost(t *testing.T) {
	previous := localLeaseRenewal
	localLeaseRenewal = 40 * time.Millisecond
	t.Cleanup(func() { localLeaseRenewal = previous })
	var calls atomic.Int32
	server := &localServer{}
	_, _ = runLocalWorkflow(t, server, func(ctx workflow.Context) (string, error) {
		for range 2 {
			if _, err := workflow.CallLocalActivity(ctx, localRef, localInput{}); err != nil {
				return "", err
			}
		}
		return "done", nil
	}, func(context.Context, localInput) (string, error) {
		calls.Add(1)
		for renewals := server.renewals.Load(); server.renewals.Load() < renewals+2; {
			time.Sleep(time.Millisecond)
		}
		server.refuseRenew.Store(true)
		return "done", nil
	})
	if calls.Load() != 1 || server.completion != nil {
		t.Errorf("%d activities ran, completion = %v", calls.Load(), server.completion)
	}
}

func TestLocalActivityRunsInlineRetriesAndRecordsItsAttempts(t *testing.T) {
	previous := localLeaseRenewal
	localLeaseRenewal = 10 * time.Millisecond
	t.Cleanup(func() { localLeaseRenewal = previous })
	var calls atomic.Int32
	server, err := runLocalWorkflow(t, &localServer{}, func(ctx workflow.Context) (string, error) {
		before := ctx.Now()
		out, err := workflow.CallLocalActivityWithOptions(ctx, localRef, localInput{Order: "42"}, workflow.LocalActivityOptions{
			RetryPolicy: &workflow.ActivityRetryPolicy{MaxAttempts: 3, Backoff: []time.Duration{0}},
		})
		if err != nil {
			return "", err
		}
		if !ctx.Now().Equal(before) {
			return "", errors.New("a local activity advanced the workflow clock")
		}
		return "workflow:" + out, nil
	}, func(ctx context.Context, in localInput) (string, error) {
		info, ok := ActivityInfoFromContext(ctx)
		if !ok || info.TaskID != "task-1" || info.AttemptNumber != int(calls.Load())+1 || len(info.AttemptID) != 64 ||
			info.WorkflowID != "workflow-1" || info.RunID != "run-1" {
			return "", errors.New("local activity info is wrong")
		}
		if err := RecordActivityHeartbeat(ctx, ActivityProgress{Message: "halfway"}); err != nil {
			return "", err
		}
		if calls.Add(1) == 1 {
			return "", &durableworkflow.ApplicationError{Type: "ledger.busy", Message: "try again"}
		}
		time.Sleep(30 * time.Millisecond)
		return "order " + in.Order, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	registration := server.registration
	if capabilities, _ := json.Marshal(registration["capabilities"]); !strings.Contains(string(capabilities), `"local_activities"`) {
		t.Errorf("registration capabilities = %s", capabilities)
	}
	if manifest, _ := registration["capability_manifest"].(map[string]any)["local_activities"].(map[string]any); manifest["supported"] != true ||
		manifest["minimum_protocol_version"] != "1.18" {
		t.Errorf("registration manifest = %v", registration["capability_manifest"])
	}
	if server.renewals.Load() < 3 {
		t.Errorf("renewed the lease %d times, want one before each attempt and while running", server.renewals.Load())
	}
	commands := localCommands(t, server.completion)
	if len(commands) != 2 || commands[1]["type"] != "complete_workflow" {
		t.Fatalf("commands = %v", commands)
	}
	local := commands[0]
	if local["type"] != "record_local_activity" || local["activity_type"] != "fixture.local" || local["outcome"] != "completed" ||
		local["start_to_close_timeout"] != 3600.0 || local["sequence"] != nil {
		t.Errorf("local command = %v", local)
	}
	if policy, _ := json.Marshal(local["retry_policy"]); string(policy) != `{"backoff_seconds":[0],"max_attempts":3}` {
		t.Errorf("retry policy = %s", policy)
	}
	result, _ := local["result"].(map[string]any)
	value, err := avro.DecodeBlob(result["blob"].(string))
	if err != nil || !value.Equal(avro.String("order 42")) {
		t.Errorf("local result = %v, %v", result, err)
	}
	attempts, _ := local["attempts"].([]any)
	if len(attempts) != 2 {
		t.Fatalf("attempts = %v", attempts)
	}
	first, second := attempts[0].(map[string]any), attempts[1].(map[string]any)
	if first["attempt_number"] != 1.0 || first["outcome"] != "failed" || first["exception_type"] != "ledger.busy" ||
		first["message"] != "try again" || first["non_retryable"] != false || first["retry_reason"] != "failure" ||
		first["backoff_seconds"] != 0.0 || len(first["attempt_id"].(string)) != 64 {
		t.Errorf("first attempt = %v", first)
	}
	if second["attempt_number"] != 2.0 || second["outcome"] != "completed" || second["duration_ms"].(float64) < 30 ||
		second["attempt_id"] == first["attempt_id"] {
		t.Errorf("second attempt = %v", second)
	}
	beats, _ := second["heartbeats"].([]any)
	if len(beats) != 1 || beats[0].(map[string]any)["details"].(map[string]any)["message"] != "halfway" {
		t.Errorf("second attempt heartbeats = %v", second["heartbeats"])
	}
	output, _ := commands[1]["result"].(map[string]any)
	if value, err := avro.DecodeBlob(output["blob"].(string)); err != nil || !value.Equal(avro.String("workflow:order 42")) {
		t.Errorf("workflow result = %v, %v", output, err)
	}
}

func TestLocalActivityRecordsATerminalFailureWithDetails(t *testing.T) {
	server, err := runLocalWorkflow(t, &localServer{}, func(ctx workflow.Context) (string, error) {
		_, err := workflow.CallLocalActivity(ctx, localRef, localInput{Order: "7"})
		var activity *durableworkflow.ActivityError
		var application *durableworkflow.ApplicationError
		if !errors.As(err, &activity) || !errors.As(err, &application) || activity.ActivityType != "fixture.local" ||
			application.Type != "ledger.closed" || !application.NonRetryable || application.Details != int64(9) {
			return "", errors.New("the local failure differs from what the activity returned")
		}
		return "caught", nil
	}, func(context.Context, localInput) (string, error) {
		return "", &durableworkflow.ApplicationError{Type: "ledger.closed", Message: "closed", NonRetryable: true, Details: 9}
	})
	if err != nil {
		t.Fatal(err)
	}
	local := localCommands(t, server.completion)[0]
	details, _ := local["failure_details"].(map[string]any)
	value, err := avro.DecodeBlob(details["blob"].(string))
	if local["outcome"] != "failed" || local["exception_type"] != "ledger.closed" || local["message"] != "closed" ||
		local["non_retryable"] != true || details["codec"] != "avro" || err != nil || !value.Equal(avro.Long(9)) {
		t.Errorf("local command = %v", local)
	}
	if attempts := local["attempts"].([]any); len(attempts) != 1 || attempts[0].(map[string]any)["retry_reason"] != nil {
		t.Errorf("attempts = %v", attempts)
	}
}

func TestLocalActivityTimesOutItsAttempt(t *testing.T) {
	server, err := runLocalWorkflow(t, &localServer{}, func(ctx workflow.Context) (string, error) {
		_, err := workflow.CallLocalActivityWithOptions(ctx, localRef, localInput{}, workflow.LocalActivityOptions{
			StartToCloseTimeout: time.Second,
		})
		var activity *durableworkflow.ActivityError
		if !errors.As(err, &activity) || activity.TimeoutKind != "start_to_close" || activity.Cause != nil {
			return "", errors.New("the local timeout differs from the deadline")
		}
		return "timed out", nil
	}, func(ctx context.Context, _ localInput) (string, error) {
		<-ctx.Done()
		return "", ctx.Err()
	})
	if err != nil {
		t.Fatal(err)
	}
	local := localCommands(t, server.completion)[0]
	if local["outcome"] != "timed_out" || local["timeout_kind"] != "start_to_close" || local["start_to_close_timeout"] != 1.0 {
		t.Errorf("local command = %v", local)
	}
}

// The answer to a renewal comes after the activity has ended and after its limit.
// An activity that ended in time counts, and the other one timed out.
func TestALateRenewalDoesNotDecideWhetherALocalActivityEndedInTime(t *testing.T) {
	previous := localLeaseRenewal
	localLeaseRenewal = 10 * time.Millisecond
	t.Cleanup(func() { localLeaseRenewal = previous })
	for name, form := range map[string]struct {
		takes   time.Duration
		outcome string
		runs    int32
	}{
		"in time":  {300 * time.Millisecond, "completed", 1},
		"too late": {1200 * time.Millisecond, "timed_out", 2},
	} {
		// A wrong order was a matter of chance before.
		for range 6 {
			t.Run(name, func(t *testing.T) {
				t.Parallel()
				var runs atomic.Int32
				server := &localServer{}
				server, err := runLocalWorkflow(t, server, func(ctx workflow.Context) (string, error) {
					_, err := workflow.CallLocalActivityWithOptions(ctx, localRef, localInput{}, workflow.LocalActivityOptions{
						StartToCloseTimeout: time.Second, RetryPolicy: &workflow.ActivityRetryPolicy{MaxAttempts: 2},
					})
					var activity *durableworkflow.ActivityError
					if err != nil && !errors.As(err, &activity) {
						return "", err
					}
					return "done", nil
				}, func(context.Context, localInput) (string, error) {
					runs.Add(1)
					server.slow.Store(int64(1500 * time.Millisecond))
					defer server.slow.Store(0)
					time.Sleep(form.takes)
					return "done", nil
				})
				if err != nil {
					t.Fatal(err)
				}
				if local := localCommands(t, server.completion)[0]; local["outcome"] != form.outcome || runs.Load() != form.runs {
					t.Errorf("%d runs, command = %v", runs.Load(), local)
				}
			})
		}
	}
}

// A local activity ends while a renewal waits for its answer. The outcome goes
// out at once, and the Server alone decides whether it counts. That the renewal
// is refused later changes nothing.
func TestALocalActivityIsReportedBesideARenewal(t *testing.T) {
	previous := localLeaseRenewal
	localLeaseRenewal = 10 * time.Millisecond
	t.Cleanup(func() { localLeaseRenewal = previous })
	for name, gone := range map[string]bool{"and counts": false, "on a task that is gone": true} {
		t.Run(name, func(t *testing.T) {
			server := &localServer{}
			server.gone.Store(gone)
			runs := 0
			var ended time.Time
			server, err := runLocalWorkflow(t, server, func(ctx workflow.Context) (string, error) {
				return workflow.CallLocalActivity(ctx, localRef, localInput{})
			}, func(context.Context, localInput) (string, error) {
				runs++
				server.refuseRenew.Store(true)
				server.slow.Store(int64(600 * time.Millisecond))
				time.Sleep(100 * time.Millisecond)
				ended = time.Now()
				return "done", nil
			})
			took := time.Since(ended)
			if (err != nil) != gone || runs != 1 || server.completion == nil || server.failure != nil || took > 300*time.Millisecond {
				t.Errorf("error = %v after %d runs and %v, completion = %v, failure = %v", err, runs, took, server.completion, server.failure)
			}
			if server.log.Len() != 0 {
				t.Errorf("log = %s", &server.log)
			}
		})
	}
}

// A worker without any option runs local activities, and says so when it
// registers.
func TestLocalActivityNeedsNoWorkerOption(t *testing.T) {
	server, err := runLocalWorkflow(t, &localServer{}, func(ctx workflow.Context) (string, error) {
		return workflow.CallLocalActivity(ctx, localRef, localInput{})
	}, func(context.Context, localInput) (string, error) { return "done", nil })
	if err != nil || server.failure != nil || server.completion == nil {
		t.Fatalf("error = %v, failure = %v, completion = %v", err, server.failure, server.completion)
	}
	for _, ability := range []string{"local_activities", "worker_sessions"} {
		if manifest, _ := server.registration["capability_manifest"].(map[string]any)[ability].(map[string]any); manifest["supported"] != true {
			t.Errorf("registration manifest = %v", server.registration["capability_manifest"])
		}
		if capabilities, _ := json.Marshal(server.registration["capabilities"]); !strings.Contains(string(capabilities), `"`+ability+`"`) {
			t.Errorf("registration capabilities = %s", capabilities)
		}
	}
	if server.registration["max_concurrent_worker_sessions"] != float64(defaultWorkerSessions) {
		t.Errorf("registration sessions = %v", server.registration["max_concurrent_worker_sessions"])
	}
}

func TestLocalActivityReportsNothingWhenItsClaimEnds(t *testing.T) {
	server := &localServer{}
	server.refuseRenew.Store(true)
	reportsNothing(t, server)
}

// A worker that stands still after the answer to a renewal finds its lease over.
func TestLocalActivityDoesNotStartAfterItsLease(t *testing.T) {
	server := &localServer{}
	server.overdue.Store(true)
	reportsNothing(t, server)
}

func reportsNothing(t *testing.T, server *localServer) {
	t.Helper()
	server, err := runLocalWorkflow(t, server, func(ctx workflow.Context) (string, error) {
		return workflow.CallLocalActivity(ctx, localRef, localInput{})
	}, func(context.Context, localInput) (string, error) {
		t.Error("ran a local activity after its claim ended")
		return "", nil
	})
	if err == nil || server.completion != nil || server.failure != nil {
		t.Fatalf("error = %v, completion = %v, failure = %v", err, server.completion, server.failure)
	}
}

// The lease still runs when the Server can't take a renewal, so the activity
// goes on and its outcome counts. Otherwise it would run a second time.
func TestLocalActivityGoesOnWhenItsLeaseCannotBeRenewed(t *testing.T) {
	previous := localLeaseRenewal
	localLeaseRenewal = 10 * time.Millisecond
	t.Cleanup(func() { localLeaseRenewal = previous })
	server := &localServer{}
	server.busy.Store(true)
	runs := 0
	server, err := runLocalWorkflow(t, server, func(ctx workflow.Context) (string, error) {
		return workflow.CallLocalActivity(ctx, localRef, localInput{})
	}, func(ctx context.Context, _ localInput) (string, error) {
		runs++
		select {
		case <-ctx.Done():
			return "", context.Cause(ctx)
		case <-time.After(200 * time.Millisecond):
			return "done", nil
		}
	})
	if err != nil || runs != 1 || server.renewals.Load() < 2 {
		t.Fatalf("error = %v after %d runs and %d renewals", err, runs, server.renewals.Load())
	}
	if commands := localCommands(t, server.completion); commands[0]["outcome"] != "completed" {
		t.Fatalf("commands = %v", commands)
	}
}

// localHistory is the history Native writes for a completed or failed local
// activity in one workflow task.
func localHistory(t *testing.T, start time.Time, terminal string) []historyEvent {
	t.Helper()
	arguments := encodeHistoryValue(t, []any{localInput{Order: "42"}})
	marker := `"execution_mode":"local","local_activity":true,`
	events := []historyEvent{
		{Sequence: 1, Kind: "StartAccepted"}, {Sequence: 2, Kind: "WorkflowStarted"},
		historyActivity(3, "ActivityScheduled", start, `{`+marker+`"activity":{"execution_mode":"local","retry_policy":{"max_attempts":2},"arguments":{"codec":"avro","blob":"`+arguments+`"}}}`),
		historyActivity(4, "ActivityStarted", start, `{`+marker+`"activity_attempt_id":"ATTEMPT-1"}`),
	}
	events = append(events, historyActivity(5, terminal, start.Add(time.Minute), `{`+marker+`"activity_attempt_id":"ATTEMPT-1",`+
		`"result":{"codec":"avro","blob":"`+encodeHistoryValue(t, "order 42")+`"},`+
		`"failure_id":"failure-1","exception_type":"ledger.closed","message":"closed","non_retryable":true}`))
	for i := range events[2:] {
		event := &events[2+i]
		event.Payload = json.RawMessage(strings.Replace(string(event.Payload), `"activity_type":"echo"`, `"activity_type":"fixture.local"`, 1))
	}
	return events
}

func replayLocal(t *testing.T, history []historyEvent, start time.Time, body func(workflow.Context) (string, error)) replayResult {
	t.Helper()
	input, err := avro.Marshal(durableworkflow.Unit{})
	if err != nil {
		t.Fatal(err)
	}
	handler := bindHandler(RegistrationSite{}, func(ctx workflow.Context, _ durableworkflow.Unit) (string, error) {
		return body(ctx)
	})
	result, _ := runWorkflowReplay(t.Context(), history, start, input, handler, replayOptions{runID: "run-1"})
	return result
}

func TestLocalActivityReplaysItsRecordedOutcomeWithoutRunningOrAdvancingTheClock(t *testing.T) {
	start := time.Date(2026, 12, 17, 12, 0, 0, 0, time.UTC)
	call := func(ctx workflow.Context) (string, error) {
		out, err := workflow.CallLocalActivityWithOptions(ctx, localRef, localInput{Order: "42"}, workflow.LocalActivityOptions{
			RetryPolicy: &workflow.ActivityRetryPolicy{MaxAttempts: 2},
		})
		var application *durableworkflow.ApplicationError
		if errors.As(err, &application) {
			out = "failed:" + application.Type
		} else if err != nil {
			return "", err
		}
		return out + "@" + ctx.Now().Format(time.RFC3339), nil
	}
	for terminal, want := range map[string]string{
		"ActivityCompleted": "order 42@2026-12-17T12:00:00Z",
		"ActivityFailed":    "failed:ledger.closed@2026-12-17T12:00:00Z",
	} {
		result := replayLocal(t, localHistory(t, start, terminal), start, call)
		if result.err != nil || result.command == nil || result.command.Type != "complete_workflow" || len(result.prefix) != 0 {
			t.Fatalf("%s: replay = %+v, prefix %v, %v", terminal, result.command, result.prefix, result.err)
		}
		value, err := avro.DecodeBlob(result.command.Result.Blob)
		if err != nil || !value.Equal(avro.String(want)) {
			t.Errorf("%s: result = %v, %v; want %q", terminal, value, err, want)
		}
	}
}

func TestLocalAndRemoteActivityHistoriesDoNotReplayAsEachOther(t *testing.T) {
	start := time.Date(2026, 12, 17, 12, 0, 0, 0, time.UTC)
	remote := replayLocal(t, localHistory(t, start, "ActivityCompleted"), start, func(ctx workflow.Context) (string, error) {
		return workflow.CallActivity(ctx, localRef, localInput{Order: "42"})
	})
	var mismatch *ShapeMismatch
	if !errors.As(remote.err, &mismatch) || mismatch.Recorded != "local activity" {
		t.Errorf("remote call on local history = %v", remote.err)
	}
	history := localHistory(t, start, "ActivityCompleted")
	for i := range history[2:] {
		event := &history[2+i]
		event.Payload = json.RawMessage(strings.ReplaceAll(strings.ReplaceAll(string(event.Payload),
			`"execution_mode":"local","local_activity":true,`, ``), `"execution_mode":"local",`, ``))
	}
	local := replayLocal(t, history, start, func(ctx workflow.Context) (string, error) {
		return workflow.CallLocalActivity(ctx, localRef, localInput{Order: "42"})
	})
	if !errors.As(local.err, &mismatch) || mismatch.Recorded != "activity" {
		t.Errorf("local call on remote history = %v", local.err)
	}
	changed := replayLocal(t, localHistory(t, start, "ActivityCompleted"), start, func(ctx workflow.Context) (string, error) {
		return workflow.CallLocalActivity(ctx, localRef, localInput{Order: "43"})
	})
	if !errors.As(changed.err, &mismatch) || mismatch.Reason != "activity_identity_mismatch" {
		t.Errorf("changed arguments = %v", changed.err)
	}
}

func TestLocalActivityIsRefusedInsideAScopeAndParallel(t *testing.T) {
	start := time.Date(2026, 12, 17, 12, 0, 0, 0, time.UTC)
	result := replayLocal(t, []historyEvent{{Sequence: 1, Kind: "StartAccepted"}, {Sequence: 2, Kind: "WorkflowStarted"}}, start,
		func(ctx workflow.Context) (string, error) {
			_, err := workflow.Parallel(ctx, func(ctx workflow.Context) (string, error) {
				return workflow.CallLocalActivity(ctx, localRef, localInput{})
			})
			return "went on", err
		})
	if result.err == nil || !strings.Contains(result.err.Error(), "parallel") || result.workflowReturnedError || result.command != nil {
		t.Fatalf("parallel replay = %+v, %v", result.command, result.err)
	}
	if err := (&workflowReplay{}).scopeMember("scope-1", "local activity"); err == nil {
		t.Error("a cancellation scope admitted a local activity")
	}
}

func TestLocalActivityOptionsDefaultAndBoundTheirDeadlines(t *testing.T) {
	for name, test := range map[string]struct {
		options workflow.LocalActivityOptions
		valid   bool
	}{
		"default":           {valid: true},
		"explicit timeout":  {options: workflow.LocalActivityOptions{HeartbeatTimeout: 2 * time.Second}, valid: true},
		"101 attempts":      {options: workflow.LocalActivityOptions{RetryPolicy: &workflow.ActivityRetryPolicy{MaxAttempts: 101}}},
		"fractional second": {options: workflow.LocalActivityOptions{StartToCloseTimeout: 1500 * time.Millisecond}},
	} {
		result := replayLocal(t, []historyEvent{{Sequence: 1, Kind: "StartAccepted"}, {Sequence: 2, Kind: "WorkflowStarted"}},
			time.Date(2026, 12, 17, 12, 0, 0, 0, time.UTC), func(ctx workflow.Context) (string, error) {
				_, err := workflow.CallLocalActivityWithOptions(ctx, localRef, localInput{}, test.options)
				return "", err
			})
		// Valid options reach the frontier, where this replay has no runner.
		atFrontier := result.err != nil && strings.Contains(result.err.Error(), "beyond its recorded history")
		if atFrontier != test.valid {
			t.Errorf("%s: replay error = %v", name, result.err)
		}
	}
}
