package worker

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

func TestActivityCancellationAcknowledgesOnlyAfterTheCallbackReturns(t *testing.T) {
	var returned atomic.Bool
	var acknowledgements atomic.Int32
	started := make(chan struct{})
	handler := bindHandler(RegistrationSite{}, func(ctx context.Context, _ input) (string, error) {
		close(started)
		<-ctx.Done()
		if !errors.Is(context.Cause(ctx), ErrActivityCancelled) {
			t.Errorf("callback cause = %v", context.Cause(ctx))
		}
		returned.Store(true)
		return "no longer publishable", nil
	})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		switch req.URL.Path {
		case "/api/worker/activity-tasks/poll":
			writeObservableActivityClaim(t, w)
		case "/api/worker/activity-tasks/task-1/status":
			select {
			case <-started:
			case <-req.Context().Done():
				return
			}
			var request activityFence
			if err := json.NewDecoder(req.Body).Decode(&request); err != nil ||
				request != (activityFence{AttemptID: "attempt-1", LeaseOwner: "owner"}) {
				t.Error("activity status did not preserve the original fence")
			}
			_, _ = io.WriteString(w, `{"task_id":"task-1","activity_attempt_id":"attempt-1","lease_owner":"owner",
				"can_continue":false,"cancel_requested":true,"heartbeat_recorded":false,"reason":"attempt_closed",
				"cancellation_acknowledgement":{"request_id":"request-1","cancellation_history_event_id":"event-1","callback_state":"unknown"}}`)
		case "/api/worker/activity-tasks/task-1/acknowledge-cancellation":
			acknowledgements.Add(1)
			var request struct {
				activityFence
				RequestID string `json:"request_id"`
			}
			if err := json.NewDecoder(req.Body).Decode(&request); err != nil ||
				request.activityFence != (activityFence{AttemptID: "attempt-1", LeaseOwner: "owner"}) ||
				request.RequestID != "request-1" || !returned.Load() {
				t.Error("acknowledgement must use the original fence after the callback stops")
			}
			_, _ = io.WriteString(w, `{"task_id":"task-1","activity_attempt_id":"attempt-1","lease_owner":"owner",
				"request_id":"request-1","acknowledged":true,"history_event_id":"event-2","heartbeat_recorded":false}`)
		default:
			t.Errorf("unexpected request %s", req.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()
	registration := activityTestRegistration(t, server, handler)
	registration.observeActivity = true
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	if worked, err := registration.RunOneActivity(ctx); !worked || err != nil || acknowledgements.Load() != 1 {
		t.Fatalf("worked=%t, err=%v, acknowledgements=%d", worked, err, acknowledgements.Load())
	}
}

func TestActivityObservationPreservesServerHeartbeatTimeout(t *testing.T) {
	handler := bindHandler(RegistrationSite{}, func(ctx context.Context, _ input) (string, error) {
		<-ctx.Done()
		var timeout *ActivityTimeoutError
		if cause := context.Cause(ctx); !errors.As(cause, &timeout) || timeout.Kind != "heartbeat" {
			t.Errorf("callback cause = %v", cause)
		}
		return "", ctx.Err()
	})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		switch req.URL.Path {
		case "/api/worker/activity-tasks/poll":
			writeObservableActivityClaim(t, w)
		case "/api/worker/activity-tasks/task-1/status":
			_, _ = io.WriteString(w, `{"task_id":"task-1","activity_attempt_id":"attempt-1","lease_owner":"owner",
				"can_continue":false,"cancel_requested":false,"heartbeat_recorded":false,"reason":"heartbeat_timeout"}`)
		default:
			t.Errorf("unexpected request %s", req.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()
	registration := activityTestRegistration(t, server, handler)
	registration.observeActivity = true
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	worked, err := registration.RunOneActivity(ctx)
	if !worked || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("worked=%t, err=%v", worked, err)
	}
}

func writeObservableActivityClaim(t *testing.T, w http.ResponseWriter) {
	t.Helper()
	_ = json.NewEncoder(w).Encode(map[string]any{
		"task": activityClaimFixture(t, time.Now().Add(time.Minute)),
	})
}

func activityClaimFixture(t *testing.T, expires time.Time) map[string]any {
	t.Helper()
	argument := encodeHistoryValue(t, []any{input{Value: "sample"}})
	return map[string]any{
		"task_id": "task-1", "activity_attempt_id": "attempt-1", "lease_owner": "owner",
		"lease_expires_at": expires, "activity_type": "example.echo",
		"payload_codec": "avro", "arguments": avroEnvelope{Codec: "avro", Blob: argument},
	}
}
