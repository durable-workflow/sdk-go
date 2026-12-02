package worker

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/durable-workflow/sdk-go"
	"github.com/durable-workflow/sdk-go/avro"
	"github.com/durable-workflow/sdk-go/internal/transport"
)

func TestActivityCompletionRetriesItsReportWithoutRepeatingTheCallback(t *testing.T) {
	t.Parallel()

	type receiptRequest struct {
		AttemptID  string       `json:"activity_attempt_id"`
		LeaseOwner string       `json:"lease_owner"`
		Result     avroEnvelope `json:"result"`
	}
	var reports atomic.Int32
	expiry := time.Now().Add(time.Minute).Round(time.Second)
	argument, err := avro.EncodeBlob(avro.Array(avro.Map(map[string]avro.Value{"Value": avro.String("sent")})))
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/worker/activity-tasks/poll":
			if r.Header.Get(protocolHeader) != protocolVersion {
				t.Error("poll did not use worker protocol 1.20")
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"task": map[string]any{
				"task_id": "task-1", "activity_attempt_id": "attempt-1", "lease_owner": "owner",
				"lease_expires_at": expiry, "activity_type": "example.echo", "payload_codec": "avro",
				"arguments": avroEnvelope{Codec: "avro", Blob: argument},
			}})
		case "/api/worker/activity-tasks/task-1/complete":
			var outcome receiptRequest
			if err := json.NewDecoder(r.Body).Decode(&outcome); err != nil {
				t.Errorf("invalid completion request: %v", err)
			}
			value, err := avro.DecodeBlob(outcome.Result.Blob)
			if outcome.AttemptID != "attempt-1" || outcome.LeaseOwner != "owner" ||
				outcome.Result.Codec != "avro" || err != nil || !value.Equal(avro.String("received sent")) {
				t.Error("wrong committed completion payload")
			}
			if reports.Add(1) == 1 {
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = io.WriteString(w, `{"reason":"backend_unavailable"}`)
				return
			}
			_, _ = io.WriteString(w, `{"task_id":"task-1","activity_attempt_id":"attempt-1","recorded":true,"outcome":"completed"}`)
		default:
			t.Errorf("unexpected worker request %s", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	callbacks := 0
	handler := bindHandler(RegistrationSite{}, func(ctx context.Context, in input) (string, error) {
		callbacks++
		if deadline, ok := ctx.Deadline(); !ok || !deadline.Equal(expiry) {
			t.Errorf("callback deadline = %s, want %s", deadline, expiry)
		}
		cancel()
		return "received " + in.Value, nil
	})
	registration := activityTestRegistration(t, server, handler)
	worked, err := registration.RunOneActivity(ctx)
	if !worked || err != nil || callbacks != 1 || reports.Load() != 2 {
		t.Fatalf("worked=%v err=%v callbacks=%d reports=%d", worked, err, callbacks, reports.Load())
	}
}

func TestActivityFailureUsesTheTypedPortableReport(t *testing.T) {
	t.Parallel()

	argument, err := avro.EncodeBlob(avro.Array(avro.Map(nil)))
	if err != nil {
		t.Fatal(err)
	}
	reported := make(chan struct{}, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/worker/activity-tasks/poll":
			_ = json.NewEncoder(w).Encode(map[string]any{"task": map[string]any{
				"task_id": "task-1", "activity_attempt_id": "attempt-1", "lease_owner": "owner",
				"lease_expires_at": time.Now().Add(time.Minute), "activity_type": "example.echo",
				"payload_codec": "avro", "arguments": argument,
			}})
		case "/api/worker/activity-tasks/task-1/fail":
			var report struct {
				AttemptID  string `json:"activity_attempt_id"`
				LeaseOwner string `json:"lease_owner"`
				Failure    struct {
					Type         string `json:"type"`
					Message      string `json:"message"`
					NonRetryable bool   `json:"non_retryable"`
				} `json:"failure"`
			}
			err := json.NewDecoder(r.Body).Decode(&report)
			got := []string{report.AttemptID, report.LeaseOwner, report.Failure.Type, report.Failure.Message}
			if err != nil || !report.Failure.NonRetryable ||
				!slices.Equal(got, []string{"attempt-1", "owner", "ledger.period_closed", "closed"}) {
				t.Errorf("unexpected application failure report: %v, %v", got, err)
			}
			reported <- struct{}{}
			_, _ = io.WriteString(w, `{"task_id":"task-1","activity_attempt_id":"attempt-1","recorded":true,"outcome":"failed"}`)
		default:
			t.Errorf("unexpected worker request %s", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()

	handler := bindHandler(RegistrationSite{}, func(context.Context, input) (string, error) {
		return "", &durableworkflow.ApplicationError{Type: "ledger.period_closed", Message: "closed", NonRetryable: true}
	})
	registration := activityTestRegistration(t, server, handler)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if worked, err := registration.RunOneActivity(ctx); !worked || err != nil || len(reported) != 1 {
		t.Fatalf("worked=%v err=%v reported=%d", worked, err, len(reported))
	}
}

func TestDeregisterWaitsForTheActivityReport(t *testing.T) {
	t.Parallel()

	argument, err := avro.EncodeBlob(avro.Array(avro.Map(nil)))
	if err != nil {
		t.Fatal(err)
	}
	var polls, reports, deregistrations atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/worker/activity-tasks/poll":
			polls.Add(1)
			_ = json.NewEncoder(w).Encode(map[string]any{"task": map[string]any{
				"task_id": "task-1", "activity_attempt_id": "attempt-1", "lease_owner": "owner",
				"lease_expires_at": time.Now().Add(time.Minute), "activity_type": "example.echo",
				"payload_codec": "avro", "arguments": argument,
			}})
		case "/api/worker/activity-tasks/task-1/complete":
			reports.Add(1)
			_, _ = io.WriteString(w, `{"task_id":"task-1","activity_attempt_id":"attempt-1","recorded":true,"outcome":"completed"}`)
		case "/api/worker/registrations/owner/deregister":
			deregistrations.Add(1)
			if reports.Load() != 1 {
				t.Error("deregistration reached the server before activity completion")
			}
			_, _ = io.WriteString(w, `{"outcome":"deregistered","worker_id":"owner","registration_token":"`+fixtureFence+`","recovered_workflow_task_count":0}`)
		default:
			t.Errorf("unexpected worker request %s", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	entered := make(chan struct{})
	release := make(chan struct{})
	handler := bindHandler(RegistrationSite{}, func(ctx context.Context, _ input) (string, error) {
		close(entered)
		select {
		case <-release:
			return "finished", nil
		case <-ctx.Done():
			return "", ctx.Err()
		}
	})
	registration := activityTestRegistration(t, server, handler)
	registration.token = fixtureFence
	type activityResult struct {
		worked bool
		err    error
	}
	result := make(chan activityResult, 1)
	go func() {
		worked, err := registration.RunOneActivity(ctx)
		result <- activityResult{worked: worked, err: err}
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("activity did not start")
	}
	waitContext, stopWaiting := context.WithTimeout(ctx, 25*time.Millisecond)
	err = registration.Deregister(waitContext)
	stopWaiting()
	if !errors.Is(err, context.DeadlineExceeded) || deregistrations.Load() != 0 {
		t.Fatalf("waiting for deregistration returned %v after %d requests", err, deregistrations.Load())
	}
	close(release)
	select {
	case done := <-result:
		if !done.worked || done.err != nil || reports.Load() != 1 {
			t.Fatalf("activity result = %+v, completion requests = %d", done, reports.Load())
		}
	case <-ctx.Done():
		t.Fatal("activity did not report completion")
	}
	if err := registration.Deregister(ctx); err != nil || deregistrations.Load() != 1 {
		t.Fatalf("deregistration returned %v after %d requests", err, deregistrations.Load())
	}
	if worked, err := registration.RunOneActivity(ctx); worked || err == nil || polls.Load() != 1 {
		t.Fatalf("activity after deregistration: worked=%v err=%v polls=%d", worked, err, polls.Load())
	}
}

func activityTestRegistration(t *testing.T, server *httptest.Server, handler registeredHandler[context.Context]) *Registration {
	t.Helper()
	client, err := transport.New(transport.Config{Endpoint: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	return &Registration{
		http: client, workerID: "owner", taskQueue: "queue", operation: make(chan struct{}, 1),
		activities: map[string]registeredHandler[context.Context]{"example.echo": handler},
	}
}
