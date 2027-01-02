package worker

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

func TestActivityCancellationAcknowledgesOnlyAfterTheCallbackReturns(t *testing.T) {
	t.Run("stopped callback", func(t *testing.T) { testActivityCancellationAcknowledgement(t, false) })
	t.Run("retired callback", func(t *testing.T) { testActivityCancellationAcknowledgement(t, true) })
}

func testActivityCancellationAcknowledgement(t *testing.T, retire bool) {
	t.Helper()
	var returned atomic.Bool
	var acknowledgements atomic.Int32
	started := make(chan struct{})
	cancelled := make(chan struct{})
	release := make(chan struct{})
	exited := make(chan struct{})
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
	}()
	handler := bindHandler(RegistrationSite{}, func(ctx context.Context, _ input) (string, error) {
		defer close(exited)
		close(started)
		<-ctx.Done()
		if !errors.Is(context.Cause(ctx), ErrActivityCancelled) {
			t.Errorf("callback cause = %v", context.Cause(ctx))
		}
		close(cancelled)
		if retire {
			<-release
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
	recorder := &metricRecorder{}
	registration.metrics = recorder
	registration.logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	if retire {
		abandon := make(chan struct{})
		finished := make(chan error, 1)
		go func() {
			worked, err := registration.runOneActivity(ctx, ctx, abandon, nil)
			if !worked {
				t.Error("activity was never claimed")
			}
			finished <- err
		}()
		select {
		case <-cancelled:
			close(abandon)
		case <-ctx.Done():
			t.Fatal("the callback did not observe canonical cancellation")
		}
		select {
		case err := <-finished:
			if !errors.Is(err, errActivitySlotRetired) || returned.Load() || acknowledgements.Load() != 0 {
				t.Fatalf("retirement = %v, returned=%t, acknowledgements=%d", err, returned.Load(), acknowledgements.Load())
			}
		case <-ctx.Done():
			t.Fatal("the cancelled callback did not retire")
		}
		select {
		case <-exited:
			t.Fatal("callback exited before fixture release")
		default:
		}
		close(release)
		select {
		case <-exited:
		case <-ctx.Done():
			t.Fatal("the retired callback did not exit after release")
		}
		return
	}
	if worked, err := registration.RunOneActivity(ctx); !worked || err != nil || acknowledgements.Load() != 1 {
		t.Fatalf("worked=%t, err=%v, acknowledgements=%d", worked, err, acknowledgements.Load())
	}
	assertTaskMetric(t, recorder, "activity", "cancelled")
}

func TestActivityObservationPreservesServerHeartbeatTimeout(t *testing.T) {
	for _, row := range []struct {
		name   string
		reason string
		kind   string
		want   error
	}{
		{name: "live deadline", reason: "heartbeat_timeout", want: context.DeadlineExceeded},
		{name: "recorded deadline", reason: "attempt_closed", kind: "heartbeat", want: context.DeadlineExceeded},
		{name: "legacy closed receipt", reason: "attempt_closed", want: ErrActivityWorkerLost},
		{name: "unrecognized deadline", reason: "attempt_closed", kind: "unknown", want: ErrActivityWorkerLost},
		{name: "ordinary lease loss", reason: "lease_expired", kind: "heartbeat", want: ErrActivityWorkerLost},
	} {
		t.Run(row.name, func(t *testing.T) {
			handler := bindHandler(RegistrationSite{}, func(ctx context.Context, _ input) (string, error) {
				<-ctx.Done()
				cause := context.Cause(ctx)
				if !errors.Is(cause, row.want) {
					t.Errorf("callback cause = %v, want %v", cause, row.want)
				}
				if row.want == context.DeadlineExceeded {
					var timeout *ActivityTimeoutError
					if !errors.As(cause, &timeout) || timeout.Kind != "heartbeat" {
						t.Errorf("callback cause = %v, want heartbeat timeout", cause)
					}
				}
				return "", ctx.Err()
			})
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				switch req.URL.Path {
				case "/api/worker/activity-tasks/poll":
					writeObservableActivityClaim(t, w)
				case "/api/worker/activity-tasks/task-1/status":
					status := map[string]any{
						"task_id": "task-1", "activity_attempt_id": "attempt-1", "lease_owner": "owner",
						"can_continue": false, "cancel_requested": false, "heartbeat_recorded": false,
						"reason": row.reason,
					}
					if row.kind != "" {
						status["timeout_kind"] = row.kind
					}
					_ = json.NewEncoder(w).Encode(status)
				default:
					t.Errorf("unexpected request %s", req.URL.Path)
					w.WriteHeader(http.StatusNotFound)
				}
			}))
			defer server.Close()
			registration := activityTestRegistration(t, server, handler)
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			worked, err := registration.RunOneActivity(ctx)
			if !worked || !errors.Is(err, row.want) {
				t.Fatalf("worked=%t, err=%v, want %v", worked, err, row.want)
			}
		})
	}
}

// The Server's clock is an hour behind, and the cleanup time has 30 seconds left.
func TestTheCleanupTimeOfAStopIsOnTheWorkersClock(t *testing.T) {
	ends := time.Now().Add(30 * time.Second).Round(0)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, `{"task_id":"task-1","activity_attempt_id":"attempt-1","lease_owner":"owner",
			"can_continue":false,"cancel_requested":true,"heartbeat_recorded":false,"reason":"attempt_closed",
			"cancellation_acknowledgement":{"request_id":"request-1","cancellation_history_event_id":"event-1",
				"callback_state":"unknown","cleanup_deadline_at":"`+ends.Add(-time.Hour).Format(time.RFC3339Nano)+`"}}`)
	}))
	defer server.Close()
	registration := activityTestRegistration(t, server, bindHandler(RegistrationSite{}, func(context.Context, input) (string, error) { return "", nil }))
	claim := &activityClaim{TaskID: "task-1", AttemptID: "attempt-1", LeaseOwner: "owner", clockAhead: time.Hour}
	if stop := registration.observeActivityOnce(t.Context(), claim); !stop.cleanupEnds.Equal(ends) {
		t.Fatalf("the cleanup time ends at %s; want %s (%v)", stop.cleanupEnds, ends, stop.cause)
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

// continueActivity answers a status request: the attempt may go on.
func continueActivity(w http.ResponseWriter, task, attempt string) {
	_ = json.NewEncoder(w).Encode(map[string]any{
		"task_id": task, "activity_attempt_id": attempt, "lease_owner": "owner",
		"can_continue": true, "cancel_requested": false, "heartbeat_recorded": false,
	})
}
