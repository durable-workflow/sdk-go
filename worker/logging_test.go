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

	"github.com/durable-workflow/sdk-go"
	"github.com/durable-workflow/sdk-go/avro"
	"github.com/durable-workflow/sdk-go/internal/transport"
	"github.com/durable-workflow/sdk-go/workflow"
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
	for _, key := range []string{"cause", "error", "err"} {
		if _, found := record[key]; found {
			t.Errorf("task-failure record carries %s: %v", key, record)
		}
	}
}

func TestPollLogsAFailedActivityWithoutCallbackText(t *testing.T) {
	const marker = "card-4111-marker"
	handler := bindHandler(RegistrationSite{}, func(ctx context.Context, in input) (string, error) {
		<-ctx.Done()
		return "", fmt.Errorf("charge refused for %s", in.Value)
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
	if err := registration.poll(pollContext, t.Context(), runActivity); err != nil {
		t.Fatal(err)
	}
	expectLogFields(t, logs.taskFailure(t, marker), map[string]string{
		"level": "WARN", "worker_id": "owner", "task_kind": "activity",
		"activity_type": "example.echo", "activity_task_id": "task-1", "activity_attempt_id": "attempt-1",
		"workflow_run_id": "fixture-run", "workflow_type": "fixture.workflow",
		"failure_code": "activity_lease_expired_before_report",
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
		activitySlot: make(chan struct{}, 1), workflowSlot: make(chan struct{}, 1),
		logger: slog.New(captureHandler{store: &logs}),
		workflows: map[string]registeredHandler[workflow.Context]{"fixture.workflow": bindHandler(RegistrationSite{},
			func(workflow.Context, narrow) (string, error) { return "unreachable", nil })},
	}
	if err := registration.poll(pollContext, t.Context(), registration.runOneWorkflow); err != nil {
		t.Fatal(err)
	}
	if failures.Load() != 1 {
		t.Fatalf("workflow task failures reported = %d", failures.Load())
	}
	expectLogFields(t, logs.taskFailure(t, marker), map[string]string{
		"level": "WARN", "worker_id": "owner", "task_kind": "workflow",
		"workflow_type": "fixture.workflow", "workflow_task_id": "task-1", "workflow_task_attempt": "2",
		"workflow_run_id": "run-1", "failure_code": "decode_failure", "failure_reason": "integer_overflow",
	})
}

func TestFailureCodesNeverReadTheErrorText(t *testing.T) {
	const marker = "secret-marker"
	for _, tc := range []struct {
		err    error
		code   string
		reason string
	}{
		{errors.New(marker), "*errors.errorString", ""},
		{errors.Join(fmt.Errorf("wrapped %s: %w", marker, errors.New(marker))), "*errors.errorString", ""},
		{&durableworkflow.ApplicationError{Type: "PaymentDeclined", Message: marker}, "application_error", "PaymentDeclined"},
		{&ShapeMismatch{Reason: "timer_delay_mismatch", Expected: marker, detail: marker}, "shape_mismatch", "timer_delay_mismatch"},
		{&workflowHistoryDecodeError{reason: "payload_type_mismatch", cause: errors.New(marker)}, "decode_failure", "payload_type_mismatch"},
		{&workflowPanicError{value: marker}, "workflow_panic", ""},
		{&avro.Error{Code: avro.CodeInvalidPayloadFraming, Message: marker}, "codec_error", "invalid_payload_framing"},
		{&ActivityTimeoutError{Kind: "start_to_close"}, "activity_timeout", "start_to_close"},
		{&transport.Error{Operation: "fail activity", Code: "lease_expired", StatusCode: http.StatusConflict}, "transport_error", "lease_expired"},
		{errors.Join(context.Canceled, errors.New(marker)), "canceled", ""},
	} {
		attrs := failureAttrs(tc.err)
		rendered := fmt.Sprint(attrs...)
		if strings.Contains(rendered, marker) {
			t.Errorf("failure attributes for %T quote the error text: %v", tc.err, attrs)
		}
		code, reason, _ := classifyFailure(tc.err)
		if code != tc.code || reason != tc.reason {
			t.Errorf("classifyFailure(%T) = %q, %q, want %q, %q", tc.err, code, reason, tc.code, tc.reason)
		}
	}
}
