package worker

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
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
	"go.durable-workflow.com/sdk/internal/tracewire"
	"go.durable-workflow.com/sdk/internal/transport"
	"go.durable-workflow.com/sdk/workflow"
)

func TestActivityLoggerIncludesTheClaimIdentity(t *testing.T) {
	var logs bytes.Buffer
	handler := bindHandler(RegistrationSite{}, func(ctx context.Context, in input) (string, error) {
		ActivityLogger(ctx).InfoContext(ctx, "Finished collecting records")
		return in.Value, nil
	})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		switch req.URL.Path {
		case "/api/worker/activity-tasks/poll":
			claim := activityClaimFixture(t, time.Now().Add(time.Minute))
			claim["run_id"] = "fixture-run"
			claim["workflow_type"] = "fixture.workflow"
			_ = json.NewEncoder(w).Encode(map[string]any{"task": claim})
		case "/api/worker/activity-tasks/task-1/complete":
			_, _ = io.WriteString(w, `{"task_id":"task-1","activity_attempt_id":"attempt-1","outcome":"completed","recorded":true}`)
		case "/api/worker/activity-tasks/task-1/status":
			continueActivity(w, "task-1", "attempt-1")
		default:
			t.Errorf("unexpected activity request %s", req.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()
	registration := activityTestRegistration(t, server, handler)
	registration.logger = slog.New(slog.NewJSONHandler(&logs, nil))
	if worked, err := registration.RunOneActivity(t.Context()); !worked || err != nil {
		t.Fatalf("activity worked=%t, err=%v", worked, err)
	}
	var event map[string]any
	if err := json.NewDecoder(&logs).Decode(&event); err != nil {
		t.Fatal(err)
	}
	if event["workflow_run_id"] != "fixture-run" || event["workflow_type"] != "fixture.workflow" ||
		event["activity_type"] != "example.echo" || event["activity_task_id"] != "task-1" ||
		event["activity_attempt_id"] != "attempt-1" {
		t.Errorf("activity logger lost its identity: %v", event)
	}
}

func TestActivityLoggerUsesNegotiatedOrigin(t *testing.T) {
	activityProfile := strings.Replace(testTraceProfile, `"claim_types":["workflow"]`, `"claim_types":["workflow","activity"]`, 1)
	for _, test := range []struct {
		name, profile, namespace, parent string
		wantOptIn, wantTrace             bool
	}{
		{"activity claim", activityProfile, "default", testRunParent, true, true},
		{"workflow only", testTraceProfile, "default", testRunParent, false, false},
		{"invalid parent", activityProfile, "default", "invalid", true, false},
		{"different namespace", activityProfile, "other", testRunParent, true, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			claim := activityClaimFixture(t, time.Now().Add(time.Minute))
			claim["namespace"], claim["workflow_id"], claim["run_id"] = test.namespace, "fixture-workflow", "fixture-run"
			claim["activity_execution_id"], claim["attempt_number"] = "execution-1", 2
			claim["observability_context"] = traceEnvelope(test.parent)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				switch req.URL.Path {
				case "/api/cluster/info":
					fmt.Fprintf(w, `{"version":"3.84.0","worker_protocol":{"version":"1.20","server_capabilities":{
						"observability_context":%s}}}`, test.profile)
				case "/api/worker/register":
					fmt.Fprintf(w, `{"registered":true,"worker_id":"owner","task_queue":"queue","namespace":"default","runtime":"go","registration_token":%q}`, fixtureFence)
				case "/api/worker/activity-tasks/poll":
					var poll struct {
						RegistrationToken string `json:"registration_token"`
					}
					if err := json.NewDecoder(req.Body).Decode(&poll); err != nil {
						t.Errorf("decode activity poll: %v", err)
					}
					header := req.Header.Get(tracewire.PollHeader)
					if poll.RegistrationToken != fixtureFence {
						t.Errorf("activity poll token = %q, want %q", poll.RegistrationToken, fixtureFence)
					}
					if test.wantOptIn && header != tracewire.PollValue {
						t.Error("activity trace did not send the trace poll header")
					} else if !test.wantOptIn && header != "" {
						t.Error("activity poll opted into an unavailable trace profile")
					}
					_ = json.NewEncoder(w).Encode(map[string]any{"task": claim})
				case "/api/worker/activity-tasks/task-1/complete":
					var completion map[string]json.RawMessage
					if err := json.NewDecoder(req.Body).Decode(&completion); err != nil || completion["observability_context"] != nil {
						t.Errorf("completion carries trace metadata or malformed JSON: %v", err)
					}
					_, _ = io.WriteString(w, `{"task_id":"task-1","activity_attempt_id":"attempt-1","outcome":"completed","recorded":true}`)
				case "/api/worker/activity-tasks/task-1/status":
					continueActivity(w, "task-1", "attempt-1")
				default:
					t.Errorf("unexpected activity request %s", req.URL.Path)
					w.WriteHeader(http.StatusNotFound)
				}
			}))
			defer server.Close()

			var logs bytes.Buffer
			registry := &Registry{}
			if err := RegisterActivity(registry, durableworkflow.Activity[input, string]("example.echo"), func(ctx context.Context, in input) (string, error) {
				info, ok := ActivityInfoFromContext(ctx)
				want := ActivityInfo{
					TaskID: "task-1", ExecutionID: "execution-1", AttemptID: "attempt-1",
					AttemptNumber: 2, WorkflowID: "fixture-workflow", RunID: "fixture-run", WorkerID: "owner",
				}
				if !ok || info != want {
					t.Errorf("activity info = %+v, present=%t, want %+v", info, ok, want)
				}
				ActivityLogger(ctx).InfoContext(ctx, "fixture activity")
				return in.Value, nil
			}); err != nil {
				t.Fatal(err)
			}
			registration, err := Register(t.Context(), registry, Config{
				Endpoint: server.URL, WorkerID: "owner", TaskQueue: "queue", Logger: slog.New(slog.NewJSONHandler(&logs, nil)),
			})
			if err != nil {
				t.Fatal(err)
			}
			if worked, err := registration.RunOneActivity(t.Context()); !worked || err != nil {
				t.Fatalf("activity worked=%t, err=%v", worked, err)
			}
			var event map[string]any
			if err := json.NewDecoder(&logs).Decode(&event); err != nil {
				t.Fatal(err)
			}
			if test.wantTrace {
				if event["trace_id"] != testRunParent[3:35] || event["trace_parent_span_id"] != testRunParent[36:52] {
					t.Fatal("activity log is missing the negotiated trace identifiers")
				}
			} else if event["trace_id"] != nil || event["trace_parent_span_id"] != nil {
				t.Fatal("activity log included an unavailable trace origin")
			}
			if event["workflow_run_id"] != "fixture-run" || event["activity_attempt_id"] != "attempt-1" {
				t.Fatal("activity log lost its claim identity")
			}
		})
	}
}

func TestActivityLogsAnAcknowledgedFailure(t *testing.T) {
	const marker = "fixture application failure text"
	for _, test := range []struct {
		name         string
		nonRetryable bool
		recorded     bool
		next         string
		wantLog      string
	}{
		{name: "acknowledged retryable", recorded: true, next: `,"max_attempts":5,"next_attempt_at":"2026-12-23T10:00:01Z"`, wantLog: "Go activity failed and runs again"},
		{name: "last attempt", recorded: true, next: `,"next_attempt_at":null`, wantLog: "Go activity failed and isn't retried"},
		{name: "acknowledged terminal", nonRetryable: true, recorded: true, wantLog: "Go activity failed and isn't retried"},
		{name: "unacknowledged failure"},
	} {
		t.Run(test.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				switch req.URL.Path {
				case "/api/worker/activity-tasks/poll":
					claim := activityClaimFixture(t, time.Now().Add(time.Minute))
					claim["run_id"], claim["attempt_number"] = "fixture-run", 1
					_ = json.NewEncoder(w).Encode(map[string]any{"task": claim})
				case "/api/worker/activity-tasks/task-1/fail":
					_, _ = fmt.Fprintf(w, `{"task_id":"task-1","activity_attempt_id":"attempt-1","outcome":"failed","recorded":%t%s}`, test.recorded, test.next)
				case "/api/worker/activity-tasks/task-1/status":
					continueActivity(w, "task-1", "attempt-1")
				default:
					t.Errorf("unexpected activity request %s", req.URL.Path)
					w.WriteHeader(http.StatusNotFound)
				}
			}))
			defer server.Close()
			handler := bindHandler(RegistrationSite{}, func(context.Context, input) (string, error) {
				return "", &durableworkflow.ApplicationError{
					Type: "fixture.retry", Message: marker, NonRetryable: test.nonRetryable,
				}
			})
			registration := activityTestRegistration(t, server, handler)
			var logs capturedRecords
			registration.logger = slog.New(captureHandler{store: &logs})
			if worked, err := registration.RunOneActivity(t.Context()); !worked || (err == nil) != test.recorded {
				t.Fatalf("activity worked=%t, err=%v", worked, err)
			}
			if test.wantLog == "" {
				if len(logs.records) != 0 {
					t.Fatalf("unexpected failure record: %v", logs.records)
				}
				return
			}
			if len(logs.records) != 1 {
				t.Fatalf("want one failure record, got %v", logs.records)
			}
			expectLogFields(t, logs.records[0], map[string]string{
				"level": "WARN", "msg": test.wantLog, "worker_id": "owner", "attempt": "1",
				"task_kind": "activity", "activity_type": "example.echo", "activity_task_id": "task-1",
				"activity_attempt_id": "attempt-1", "workflow_run_id": "fixture-run", "failure_reason": "fixture.retry",
			})
			if next := logs.records[0]["next_attempt_at"]; (next != "") != strings.Contains(test.wantLog, "again") {
				t.Errorf("the failure record says that the next attempt is at %q", next)
			}
			if !strings.Contains(logs.records[0]["error"], marker) {
				t.Errorf("the failure record leaves out the activity's error: %v", logs.records[0])
			}
		})
	}
}

// capturedRecords keeps every record, at every level, with its attributes
// rendered as text so tests can search them for payload values.
type capturedRecords struct {
	mu      sync.Mutex
	records []map[string]string
}

type captureHandler struct {
	store *capturedRecords
	attrs []slog.Attr
}

func (h captureHandler) Enabled(context.Context, slog.Level) bool { return true }

func (h captureHandler) Handle(_ context.Context, record slog.Record) error {
	fields := map[string]string{"msg": record.Message, "level": record.Level.String()}
	for _, attr := range h.attrs {
		fields[attr.Key] = attr.Value.Resolve().String()
	}
	record.Attrs(func(attr slog.Attr) bool {
		fields[attr.Key] = attr.Value.Resolve().String()
		return true
	})
	h.store.mu.Lock()
	defer h.store.mu.Unlock()
	h.store.records = append(h.store.records, fields)
	return nil
}

func (h captureHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return captureHandler{store: h.store, attrs: append(append([]slog.Attr{}, h.attrs...), attrs...)}
}

func (h captureHandler) WithGroup(string) slog.Handler { return h }

// taskFailure returns the poll loop's task-failure record after checking
// that no record quotes marker.
func (store *capturedRecords) taskFailure(t *testing.T, marker string) map[string]string {
	t.Helper()
	store.mu.Lock()
	defer store.mu.Unlock()
	var failure map[string]string
	for _, record := range store.records {
		for key, value := range record {
			if strings.Contains(value, marker) {
				t.Errorf("log record %q quotes the payload marker in %s", record["msg"], key)
			}
		}
		if record["msg"] == "Go worker task failed" {
			failure = record
		}
	}
	if failure == nil {
		t.Fatalf("no task-failure record in %v", store.records)
	}
	return failure
}

func expectLogFields(t *testing.T, record map[string]string, want map[string]string) {
	t.Helper()
	for key, value := range want {
		if record[key] != value {
			t.Errorf("%s = %q, want %q in %v", key, record[key], value, record)
		}
	}
}

func TestPollLogsAFailedActivityWithoutItsInput(t *testing.T) {
	const marker = "card-4111-marker"
	handler := bindHandler(RegistrationSite{}, func(ctx context.Context, in input) (string, error) {
		<-ctx.Done()
		if in.Value != marker {
			return "", errors.New("the activity got another input")
		}
		return "", errors.New("charge refused")
	})
	pollContext, stop := context.WithTimeout(t.Context(), 5*time.Second)
	defer stop()
	var polls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		switch req.URL.Path {
		case "/api/worker/activity-tasks/poll":
			if polls.Add(1) > 1 {
				stop()
				_, _ = io.WriteString(w, `{"task":null}`)
				return
			}
			claim := activityClaimFixture(t, time.Now().Add(150*time.Millisecond))
			claim["arguments"] = avroEnvelope{Codec: "avro", Blob: encodeHistoryValue(t, []any{input{Value: marker}})}
			claim["run_id"] = "fixture-run"
			claim["workflow_type"] = "fixture.workflow"
			_ = json.NewEncoder(w).Encode(map[string]any{"task": claim})
		case "/api/worker/activity-tasks/task-1/status":
			continueActivity(w, "task-1", "attempt-1")
		case "/api/worker/activity-tasks/task-1/renew-lease":
			w.WriteHeader(http.StatusConflict)
			_, _ = io.WriteString(w, `{"reason":"stale_attempt"}`)
		default:
			t.Errorf("unexpected activity request %s", req.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()
	registration := activityTestRegistration(t, server, handler)
	var logs capturedRecords
	registration.logger = slog.New(captureHandler{store: &logs})
	runActivity := func(pollContext, taskContext context.Context, task *claimedTask) (bool, error) {
		return registration.runOneActivity(pollContext, taskContext, nil, task)
	}
	if err := registration.poll(pollContext, t.Context(), &tokenGate{}, runActivity); err != nil {
		t.Fatal(err)
	}
	expectLogFields(t, logs.taskFailure(t, marker), map[string]string{
		"level": "WARN", "worker_id": "owner", "task_kind": "activity",
		"activity_type": "example.echo", "activity_task_id": "task-1", "activity_attempt_id": "attempt-1",
		"workflow_run_id": "fixture-run", "workflow_type": "fixture.workflow",
		"failure_code": "activity_worker_lost",
	})
}

func TestPollLogsAFailedDecodeWithoutPayloadValues(t *testing.T) {
	const marker = "7341029386"
	type narrow struct{ Count int8 }
	type wide struct{ Count int64 }
	claim := newWorkflowClaimFixture(t)
	claim.Arguments = json.RawMessage(`"` + encodeHistoryValue(t, []any{wide{Count: 7341029386}}) + `"`)
	pollContext, stop := context.WithTimeout(t.Context(), 5*time.Second)
	defer stop()
	var polls, failures atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		switch req.URL.Path {
		case workflowTaskPath + "/poll":
			if polls.Add(1) > 1 {
				stop()
				_, _ = io.WriteString(w, `{"task":null}`)
				return
			}
			writeWorkflowClaimFixture(w, claim)
		case workflowTaskPath + "/task-1/fail":
			failures.Add(1)
			_, _ = io.WriteString(w, `{}`)
		default:
			t.Errorf("unexpected workflow request %s", req.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()
	client, err := transport.New(transport.Config{Endpoint: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	var logs capturedRecords
	registration := &Registration{
		http: client, workerID: "owner", taskQueue: "queue", token: fixtureFence,
		activitySlot: make(chan struct{}, 1), workflowSlot: make(chan struct{}, 1), activityPoll: make(chan struct{}, 1), workflowPoll: make(chan struct{}, 1),
		logger: slog.New(captureHandler{store: &logs}),
		workflows: map[string]registeredHandler[workflow.Context]{"fixture.workflow": bindHandler(RegistrationSite{},
			func(workflow.Context, narrow) (string, error) { return "unreachable", nil })},
	}
	if err := registration.poll(pollContext, t.Context(), &tokenGate{}, registration.runOneWorkflow); err != nil {
		t.Fatal(err)
	}
	if failures.Load() != 1 {
		t.Fatalf("workflow task failures reported = %d", failures.Load())
	}
	expectLogFields(t, logs.taskFailure(t, marker), map[string]string{
		"level": "ERROR", "worker_id": "owner", "task_kind": "workflow",
		"workflow_type": "fixture.workflow", "workflow_task_id": "task-1", "workflow_task_attempt": "2",
		"workflow_run_id": "run-1", "failure_code": "decode_failure", "failure_reason": "integer_overflow",
		"error": "the input doesn't fit the handler's Go type",
	})
}

func TestPollSaysThatAWorkflowEndedWithItsOwnError(t *testing.T) {
	claim := newWorkflowClaimFixture(t)
	pollContext, stop := context.WithTimeout(t.Context(), 5*time.Second)
	defer stop()
	var polls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		switch req.URL.Path {
		case workflowTaskPath + "/poll":
			if polls.Add(1) > 1 {
				stop()
				_, _ = io.WriteString(w, `{"task":null}`)
				return
			}
			writeWorkflowClaimFixture(w, claim)
		case workflowTaskPath + "/task-1/complete":
			_, _ = io.WriteString(w, `{"task_id":"task-1","workflow_task_attempt":2,"outcome":"completed","recorded":true,"run_id":"run-1","run_status":"failed"}`)
		default:
			t.Errorf("unexpected workflow request %s", req.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()
	client, err := transport.New(transport.Config{Endpoint: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	var logs capturedRecords
	registration := &Registration{
		http: client, workerID: "owner", taskQueue: "queue", token: fixtureFence,
		activitySlot: make(chan struct{}, 1), workflowSlot: make(chan struct{}, 1), activityPoll: make(chan struct{}, 1), workflowPoll: make(chan struct{}, 1),
		logger: slog.New(captureHandler{store: &logs}),
		workflows: map[string]registeredHandler[workflow.Context]{"fixture.workflow": bindHandler(RegistrationSite{},
			func(workflow.Context, input) (string, error) { return "", errors.New("out of stock") })},
	}
	if err := registration.poll(pollContext, t.Context(), &tokenGate{}, registration.runOneWorkflow); err != nil {
		t.Fatal(err)
	}
	if len(logs.records) != 1 {
		t.Fatalf("log records: %v", logs.records)
	}
	expectLogFields(t, logs.records[0], map[string]string{
		"msg": "Go workflow ended with an error", "level": "WARN", "workflow_run_id": "run-1", "error": "out of stock", "what_happens_now": "",
	})
}

func TestFailureTextLeavesOutWhatADecoderQuotes(t *testing.T) {
	const marker = "secret-marker"
	for _, tc := range []struct {
		err    error
		code   string
		reason string
		text   string
	}{
		{errors.New("own text"), "*errors.errorString", "", "own text"},
		{&durableworkflow.ApplicationError{Type: "PaymentDeclined", Message: "card declined"}, "application_error", "PaymentDeclined", "card declined"},
		{&ShapeMismatch{Reason: "timer_delay_mismatch", Expected: "timer 5s"}, "shape_mismatch", "timer_delay_mismatch", "workflow.GetVersion"},
		{&workflowHistoryDecodeError{event: "SignalReceived", sequence: 7, value: signalValue("approve", new(input)), reason: "payload_type_mismatch", cause: errors.New(marker)},
			"decode_failure", "payload_type_mismatch", `SignalReceived at history sequence 7: signal "approve" as struct { Value string } can't be read`},
		{&handlerInputError{cause: errors.New(marker)}, "decode_failure", "", "handler's Go type"},
		{&workflowPanicError{value: "index out of range"}, "workflow_panic", "", "index out of range"},
		{&avro.Error{Code: avro.CodeInvalidPayloadFraming, Message: marker}, "codec_error", "invalid_payload_framing", ""},
		{&ActivityTimeoutError{Kind: "start_to_close"}, "activity_timeout", "start_to_close", ""},
		{&transport.Error{Operation: "fail activity", Code: "lease_expired", StatusCode: http.StatusConflict}, "transport_error", "lease_expired", "HTTP 409 (lease_expired)"},
	} {
		attrs := failureAttrs(tc.err)
		rendered := fmt.Sprint(attrs...)
		if strings.Contains(rendered, marker) {
			t.Errorf("failure attributes for %T quote the decoder: %v", tc.err, attrs)
		}
		if !strings.Contains(rendered, tc.text) {
			t.Errorf("failure attributes for %T leave out %q: %v", tc.err, tc.text, attrs)
		}
		code, reason, _ := classifyFailure(tc.err)
		if code != tc.code || reason != tc.reason {
			t.Errorf("classifyFailure(%T) = %q, %q, want %q, %q", tc.err, code, reason, tc.code, tc.reason)
		}
	}
}

func TestRunOneWorkflowLogsOnlyNewWorkAcrossWorkerReplacement(t *testing.T) {
	claim := newWorkflowClaimFixture(t)
	var logs capturedRecords
	callback := func(ctx workflow.Context, _ durableworkflow.Unit) (string, error) {
		logger := ctx.Logger().With("step_kind", "test").WithGroup("trace")
		logger.Info("workflow started")
		defer logger.Info("workflow returned")
		if err := workflow.Sleep(ctx, time.Second); err != nil {
			return "", err
		}
		logger.Info("workflow resumed")
		return "done", nil
	}
	runClaim := func(claim workflowClaim, wantCommand string) {
		t.Helper()
		var received atomic.Int32
		worker := newWorkflowTaskHTTPWorker(t, callback, func(w http.ResponseWriter, request *http.Request) {
			switch request.URL.Path {
			case workflowTaskPath + "/poll":
				writeWorkflowClaimFixture(w, claim)
			case workflowTaskPath + "/" + claim.TaskID + "/complete":
				received.Add(1)
				var completion struct {
					Commands []workflowCommand
				}
				if err := json.NewDecoder(request.Body).Decode(&completion); err != nil ||
					len(completion.Commands) != 1 || completion.Commands[0].Type != wantCommand {
					t.Errorf("completion = %+v, %v; want a single %s", completion, err, wantCommand)
				}
				_ = json.NewEncoder(w).Encode(map[string]any{
					"task_id": claim.TaskID, "run_id": claim.RunID, "workflow_task_attempt": claim.Attempt,
					"recorded": true, "outcome": "completed",
				})
			default:
				t.Errorf("unexpected workflow request %s", request.URL.Path)
				w.WriteHeader(http.StatusNotFound)
			}
		})
		worker.logger = slog.New(captureHandler{store: &logs})
		if worked, err := worker.RunOneWorkflow(t.Context()); !worked || err != nil || received.Load() != 1 {
			t.Fatalf("workflow worked=%t, completions=%d, err=%v", worked, received.Load(), err)
		}
	}

	runClaim(claim, "start_timer")
	claim.TaskID = "task-2"
	claim.LastSequence = 4
	claim.Events = append(claim.Events,
		timerEvent(3, "TimerScheduled", 1, "timer-1", 1, claim.Clock.Start),
		timerEvent(4, "TimerFired", 1, "timer-1", 1, claim.Clock.Start.Add(time.Second)),
	)
	runClaim(claim, "complete_workflow")

	frame, err := avro.Marshal(durableworkflow.Unit{})
	if err != nil {
		t.Fatal(err)
	}
	offline, abandoned := runWorkflowReplay(t.Context(), claim.Events, claim.Clock.Start, frame,
		bindHandler(RegistrationSite{}, callback),
		replayOptions{offline: true, logger: slog.New(captureHandler{store: &logs})})
	if abandoned || offline.err != nil || offline.command == nil || offline.command.Type != "complete_workflow" {
		t.Fatalf("offline replay = %+v, abandoned=%t", offline, abandoned)
	}
	want := []struct{ message, task string }{
		{"workflow started", "task-1"}, {"workflow resumed", "task-2"}, {"workflow returned", "task-2"},
	}
	if len(logs.records) != len(want) {
		t.Fatalf("workflow logs = %v, want %v", logs.records, want)
	}
	for i, expected := range want {
		expectLogFields(t, logs.records[i], map[string]string{
			"msg": expected.message, "step_kind": "test", "workflow_run_id": claim.RunID,
			"workflow_type": claim.Type, "workflow_task_id": expected.task,
		})
	}
}
