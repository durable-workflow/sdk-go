package worker

import (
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
	"testing/synctest"
	"time"

	"go.durable-workflow.com/sdk"
)

// stoppingServer offers one activity to a worker and answers its reports in
// turn. The last answer repeats.
func stoppingServer(t *testing.T, answers ...reportAnswer) (server *httptest.Server, requests func() []string) {
	t.Helper()
	argument := encodeHistoryValue(t, []any{durableworkflow.Unit{}})
	var delivered atomic.Bool
	var mu sync.Mutex
	var seen []string
	count := func(name string) int {
		mu.Lock()
		defer mu.Unlock()
		seen = append(seen, name)
		return len(seen)
	}
	server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		switch r.URL.Path {
		case "/api/cluster/info":
			_, _ = io.WriteString(w, `{"worker_protocol":{"version":"1.20","server_capabilities":{"worker_deregistration_fencing":{"supported":true}}}}`)
		case "/api/worker/register":
			_, _ = io.WriteString(w, `{"registered":true,"worker_id":"owner","task_queue":"queue","namespace":"default","runtime":"go","registration_token":"`+fixtureFence+`"}`)
		case "/api/worker/activity-tasks/poll":
			if !delivered.CompareAndSwap(false, true) {
				<-r.Context().Done()
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"task": map[string]any{
				"task_id": "task-1", "activity_attempt_id": "attempt-1", "attempt_number": 2, "lease_owner": "owner",
				"lease_expires_at": time.Now().Add(time.Minute), "activity_type": "charge.card", "workflow_id": "order-7",
				"payload_codec": "avro", "arguments": argument,
			}})
		case "/api/worker/activity-tasks/task-1/complete":
			answers[min(count("complete"), len(answers))-1](w)
		case "/api/worker/registrations/owner/deregister":
			count("deregister")
			_, _ = io.WriteString(w, `{"worker_id":"owner","outcome":"deregistered","registration_token":"`+fixtureFence+`","recovered_workflow_task_count":0}`)
		default:
			t.Errorf("unexpected worker request %s", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(server.Close)
	return server, func() []string {
		mu.Lock()
		defer mu.Unlock()
		return append([]string(nil), seen...)
	}
}

// durable-workflow/.github#933: a stopping worker delivers the results of
// finished activities, or says that it couldn't.
func TestAStoppingWorkerDeliversAFinishedResultOrNamesIt(t *testing.T) {
	t.Parallel()
	pressure := answerReport(503, `{"reason":"storage_pressure","storage_state":"draining","retryable":true,"retry_after_seconds":1,"request_admitted":false}`)
	away := answerReport(503, `{"reason":"backend_unavailable"}`)
	for name, test := range map[string]struct {
		answers []reportAnswer
		lost    bool
	}{
		"storage pressure":     {answers: []reportAnswer{pressure, answerReport(200, recordedCompletion)}},
		"a short outage":       {answers: []reportAnswer{away, loseAnswer, answerReport(200, recordedCompletion)}},
		"a closed attempt":     {answers: []reportAnswer{answerReport(409, `{"reason":"attempt_closed","recorded":false}`)}},
		"an outage that stays": {answers: []reportAnswer{away}, lost: true},
		"lost connections":     {answers: []reportAnswer{loseAnswer}, lost: true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			server, requests := stoppingServer(t, test.answers...)
			called := make(chan struct{})
			var registry Registry
			if err := RegisterActivity(&registry, durableworkflow.Activity[durableworkflow.Unit, string]("charge.card"),
				func(context.Context, durableworkflow.Unit) (string, error) {
					close(called)
					time.Sleep(50 * time.Millisecond)
					return "done", nil
				}); err != nil {
				t.Fatal(err)
			}
			w := New(&registry, Config{
				Endpoint: server.URL, WorkerID: "owner", TaskQueue: "queue",
				ShutdownTimeout: 100 * time.Millisecond, Logger: slog.New(slog.DiscardHandler),
			})
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			done := make(chan error, 1)
			go func() { done <- w.Run(ctx) }()
			<-called
			cancel()
			err := <-done
			stopped := w.Stop(t.Context())
			seen := requests()
			if seen[len(seen)-1] != "deregister" {
				t.Fatalf("the worker must leave last: %v", seen)
			}
			if !test.lost {
				if stopped != nil || !errors.Is(err, context.Canceled) || len(seen) != len(test.answers)+1 {
					t.Fatalf("Run = %v, Stop = %v, requests = %v", err, stopped, seen)
				}
				return
			}
			if stopped == nil || errors.Is(err, context.Canceled) || len(seen) < 3 {
				t.Fatalf("a lost result is no ordinary stop: Run = %v, Stop = %v, requests = %v", err, stopped, seen)
			}
			for _, part := range []string{"activity charge.card (workflow order-7, attempt 2, task task-1)", "runs again if its retry policy allows it"} {
				if !strings.Contains(err.Error(), part) || !strings.Contains(stopped.Error(), part) {
					t.Errorf("%q is missing in Run = %v, Stop = %v", part, err, stopped)
				}
			}
		})
	}
}

func TestAReportWithoutAnAnswerIsRepeatedSoonerWhileTheWorkerStops(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		stopping, stop := context.WithCancel(t.Context())
		r := &Registration{stopping: stopping}
		start := time.Now()
		request, cancel := r.reportRequest(t.Context())
		defer cancel()
		time.Sleep(3 * time.Second)
		stop()
		<-request.Done()
		if waited := time.Since(start); waited != 3*time.Second+stoppingRequestBudget {
			t.Fatalf("the request ended after %v", waited)
		}
	})
}
