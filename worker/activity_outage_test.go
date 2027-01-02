package worker

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	durableworkflow "go.durable-workflow.com/sdk"
)

// outageServer hands out one activity. answer says how the heartbeat with this
// message and number is answered: 0 records it.
func outageServer(t *testing.T, lease time.Duration, answer func(message string, number int) int, down func() bool) (*httptest.Server, func() (recorded []string, reports []string)) {
	var mu sync.Mutex
	var beats int
	var recorded, reports []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		route, _ := strings.CutPrefix(request.URL.Path, "/api/worker/activity-tasks/task-1/")
		if down() {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		switch route {
		case "/api/cluster/info":
			_, _ = io.WriteString(w, `{"version":"`+minimumServerVersion+`","worker_protocol":{"version":"1.20","server_capabilities":{}}}`)
		case "/api/worker/register":
			w.WriteHeader(http.StatusCreated)
			_, _ = io.WriteString(w, `{"registered":true,"worker_id":"owner","task_queue":"queue","namespace":"default",
				"runtime":"go","registration_token":"`+fixtureFence+`"}`)
		case "/api/worker/activity-tasks/poll":
			_ = json.NewEncoder(w).Encode(map[string]any{"task": activityClaimFixture(t, time.Now().Add(lease))})
		case "heartbeat":
			var body ActivityProgress
			_ = json.NewDecoder(request.Body).Decode(&body)
			mu.Lock()
			defer mu.Unlock()
			beats++
			if status := answer(body.Message, beats); status != 0 {
				w.WriteHeader(status)
				_, _ = io.WriteString(w, `{"reason":"attempt_closed"}`)
				return
			}
			recorded = append(recorded, body.Message)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"task_id": "task-1", "activity_attempt_id": "attempt-1", "lease_owner": "owner", "can_continue": true,
				"heartbeat_recorded": true, "lease_expires_at": time.Now().Add(lease), "last_heartbeat_at": time.Now(),
			})
		case "complete", "fail":
			mu.Lock()
			defer mu.Unlock()
			reports = append(reports, route)
			_, _ = io.WriteString(w, `{"task_id":"task-1","activity_attempt_id":"attempt-1","recorded":true,"outcome":"`+
				map[string]string{"complete": "completed", "fail": "failed"}[route]+`"}`)
		case "status":
			continueActivity(w, "task-1", "attempt-1")
		default:
			t.Errorf("unexpected request %s", request.URL.Path)
		}
	}))
	t.Cleanup(server.Close)
	return server, func() ([]string, []string) {
		mu.Lock()
		defer mu.Unlock()
		return slices.Clone(recorded), slices.Clone(reports)
	}
}

func runOutage(t *testing.T, server *httptest.Server, activity func(context.Context) error) {
	t.Helper()
	var registry Registry
	if err := RegisterActivity(&registry, durableworkflow.Activity[input, string]("example.echo"), func(ctx context.Context, _ input) (string, error) {
		return "done", activity(ctx)
	}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	registration, err := Register(ctx, &registry, Config{Endpoint: server.URL, WorkerID: "owner", TaskQueue: "queue"})
	if err != nil {
		t.Fatal(err)
	}
	_, _ = registration.RunOneActivity(ctx)
}

func beat(ctx context.Context, message string) error {
	return RecordActivityHeartbeat(ctx, ActivityProgress{Message: message})
}

// The worker repeats only the newest heartbeat until the Server answers, and
// the activity waits for none of them.
func TestActivityGoesOnWithoutAnAnswerToItsHeartbeat(t *testing.T) {
	for _, status := range []int{http.StatusServiceUnavailable, http.StatusInternalServerError, http.StatusTooManyRequests} {
		server, seen := outageServer(t, time.Minute, func(_ string, number int) int {
			if number <= 2 {
				return status
			}
			return 0
		}, func() bool { return false })
		runOutage(t, server, func(ctx context.Context) error {
			for _, message := range []string{"first", "second", "third"} {
				if err := beat(ctx, message); err != nil {
					t.Errorf("%d: the heartbeat %q returned %v", status, message, err)
				}
			}
			wait := func(beats int) {
				for began := time.Now(); time.Since(began) < 3*time.Second; time.Sleep(10 * time.Millisecond) {
					if recorded, _ := seen(); len(recorded) >= beats {
						break
					}
				}
			}
			wait(1)
			err := beat(ctx, "fourth")
			// It doesn't wait either if the worker hasn't read the answer to
			// the third yet.
			wait(2)
			return err
		})
		if recorded, reports := seen(); !slices.Equal(recorded, []string{"third", "fourth"}) || !slices.Equal(reports, []string{"complete"}) {
			t.Errorf("%d: recorded %q, reports %q", status, recorded, reports)
		}
	}
}

// A Server that takes the request and doesn't answer holds the activity up
// once for about a second, however many heartbeats it sends.
func TestActivityWaitsOnceForAServerThatDoesNotAnswer(t *testing.T) {
	var gone sync.WaitGroup
	back := make(chan struct{})
	server, seen := outageServer(t, time.Minute, func(string, int) int { return 0 }, func() bool { return false })
	slow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		if strings.HasSuffix(request.URL.Path, "/heartbeat") || strings.HasSuffix(request.URL.Path, "/status") {
			gone.Add(1)
			defer gone.Done()
			_, _ = io.Copy(io.Discard, request.Body)
			select {
			case <-back:
			case <-request.Context().Done():
				return
			}
		}
		server.Config.Handler.ServeHTTP(w, request)
	}))
	defer slow.Close()
	runOutage(t, slow, func(ctx context.Context) error {
		began := time.Now()
		for range 100 {
			if err := beat(ctx, "many"); err != nil {
				t.Error(err)
			}
		}
		if waited := time.Since(began); waited > 2*heartbeatWait+500*time.Millisecond {
			t.Errorf("100 heartbeats took %s", waited)
		}
		close(back)
		return nil
	})
	gone.Wait()
	if _, reports := seen(); !slices.Equal(reports, []string{"complete"}) {
		t.Errorf("reports %q", reports)
	}
}

func TestActivityEndsWhenTheServerStaysAwayLongerThanItsLease(t *testing.T) {
	var mu sync.Mutex
	var away bool
	server, _ := outageServer(t, time.Second, func(string, int) int { return 0 }, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return away
	})
	runOutage(t, server, func(ctx context.Context) error {
		began := time.Now()
		mu.Lock()
		away = true
		mu.Unlock()
		if err := beat(ctx, "lost"); err != nil {
			t.Errorf("the heartbeat returned %v while the lease lasted", err)
		}
		select {
		case <-ctx.Done():
		case <-time.After(5 * time.Second):
			t.Error("the attempt went on without a lease")
		}
		if lasted := time.Since(began); lasted < 500*time.Millisecond || lasted > 2*time.Second {
			t.Errorf("the attempt ended after %s", lasted)
		}
		if err := beat(ctx, "late"); !errors.Is(err, ErrActivityWorkerLost) {
			t.Errorf("a heartbeat after the lease returned %v", err)
		}
		return context.Cause(ctx)
	})
}

// A refusal ends the attempt, also if it answers a repeated heartbeat.
func TestActivityEndsWhenItsRepeatedHeartbeatIsRefused(t *testing.T) {
	server, _ := outageServer(t, time.Minute, func(_ string, number int) int {
		if number == 1 {
			return http.StatusServiceUnavailable
		}
		return http.StatusConflict
	}, func() bool { return false })
	runOutage(t, server, func(ctx context.Context) error {
		if err := beat(ctx, "first"); err != nil {
			t.Error(err)
		}
		select {
		case <-ctx.Done():
		case <-time.After(5 * time.Second):
			t.Error("the refused attempt went on")
		}
		if err := beat(ctx, "second"); err == nil {
			t.Error("a heartbeat after the refusal returned no error")
		}
		return context.Cause(ctx)
	})
}
