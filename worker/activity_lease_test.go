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

func TestActivityRenewalExtendsTheLeaseWithoutMovingTheAttemptDeadline(t *testing.T) {
	original := time.Now().Add(600 * time.Millisecond)
	extended := original.Add(2 * time.Second)
	hardDeadline := original.Add(time.Second).Round(time.Microsecond)
	var renewals, completions atomic.Int32
	handler := bindHandler(RegistrationSite{}, func(ctx context.Context, in input) (string, error) {
		if deadline, ok := ctx.Deadline(); !ok || !deadline.Equal(hardDeadline) {
			t.Errorf("attempt deadline = %v, want %v", deadline, hardDeadline)
		}
		timer := time.NewTimer(time.Until(original.Add(25 * time.Millisecond)))
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return "", context.Cause(ctx)
		case <-timer.C:
			return in.Value, nil
		}
	})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		switch request.URL.Path {
		case "/api/worker/activity-tasks/poll":
			claim := activityClaimFixture(t, original)
			claim["deadlines"] = map[string]time.Time{
				"start_to_close": hardDeadline, "schedule_to_close": extended,
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"task": claim})
		case "/api/worker/activity-tasks/task-1/renew-lease":
			renewals.Add(1)
			var fence activityFence
			if err := json.NewDecoder(request.Body).Decode(&fence); err != nil ||
				fence != (activityFence{AttemptID: "attempt-1", LeaseOwner: "owner"}) {
				t.Error("renewal changed the original attempt fence")
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"task_id": "task-1", "activity_attempt_id": "attempt-1", "lease_owner": "owner",
				"server_time": time.Now(), "lease_expires_at": extended,
				"can_continue": true, "lease_renewed": true, "heartbeat_recorded": false,
			})
		case "/api/worker/activity-tasks/task-1/complete":
			completions.Add(1)
			if !time.Now().After(original) {
				t.Error("expected completion after the original lease expired")
			}
			_, _ = io.WriteString(w, `{"task_id":"task-1","activity_attempt_id":"attempt-1","recorded":true,"outcome":"completed"}`)
		case "/api/worker/activity-tasks/task-1/status":
			continueActivity(w, "task-1", "attempt-1")
		default:
			t.Errorf("unexpected activity request %s", request.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()
	registration := activityTestRegistration(t, server, handler)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	worked, err := registration.RunOneActivity(ctx)
	if !worked || err != nil || renewals.Load() != 1 || completions.Load() != 1 {
		t.Fatalf("worked=%t, err=%v, renewals=%d, completions=%d", worked, err, renewals.Load(), completions.Load())
	}
}

func TestRefusedActivityRenewalStopsTheCallbackWithoutAnOutcome(t *testing.T) {
	handler := bindHandler(RegistrationSite{}, func(ctx context.Context, _ input) (string, error) {
		<-ctx.Done()
		if cause := context.Cause(ctx); !errors.Is(cause, ErrActivityWorkerLost) {
			t.Errorf("callback cause = %v", cause)
		}
		return "fenced result", nil
	})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		switch request.URL.Path {
		case "/api/worker/activity-tasks/poll":
			claim := activityClaimFixture(t, time.Now().Add(600*time.Millisecond))
			_ = json.NewEncoder(w).Encode(map[string]any{"task": claim})
		case "/api/worker/activity-tasks/task-1/renew-lease":
			w.WriteHeader(http.StatusConflict)
			_, _ = io.WriteString(w, `{"reason":"stale_attempt"}`)
		case "/api/worker/activity-tasks/task-1/status":
			continueActivity(w, "task-1", "attempt-1")
		default:
			t.Errorf("unexpected activity request %s", request.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()
	registration := activityTestRegistration(t, server, handler)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	worked, err := registration.RunOneActivity(ctx)
	if !worked || !errors.Is(err, ErrActivityWorkerLost) {
		t.Fatalf("worked=%t, err=%v", worked, err)
	}
}
