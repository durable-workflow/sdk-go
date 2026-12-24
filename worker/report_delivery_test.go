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
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/internal/transport"
)

const (
	recordedCompletion = `{"task_id":"task-1","activity_attempt_id":"attempt-1","recorded":true,"outcome":"completed"}`
	recordedFailure    = `{"task_id":"task-1","activity_attempt_id":"attempt-1","recorded":true,"outcome":"failed"}`
	staleCompletion    = `{"task_id":"task-1","activity_attempt_id":"attempt-1","lease_owner":"owner","outcome":"completed","recorded":false,
		"reason":"stale_attempt","activity_status":"completed","attempt_status":"completed","task_status":"completed"}`
	// Native doesn't say how the attempt ended when it refuses a failure.
	staleFailure = `{"task_id":"task-1","activity_attempt_id":"attempt-1","outcome":"failed","recorded":false,"reason":"stale_attempt"}`
)

// reportAnswer writes one answer to a report.
type reportAnswer func(http.ResponseWriter)

func answerReport(status int, body string) reportAnswer {
	return func(w http.ResponseWriter) {
		w.WriteHeader(status)
		_, _ = io.WriteString(w, body)
	}
}

// loseAnswer closes the connection, as when the Server records a report and
// its answer gets lost.
func loseAnswer(w http.ResponseWriter) {
	conn, _, err := http.NewResponseController(w).Hijack()
	if err == nil {
		_ = conn.Close()
	}
}

// reportServer offers one activity and answers its reports in turn. The last
// answer repeats.
type reportServer struct {
	*httptest.Server
	mu      sync.Mutex
	reports [][]byte
	sent    []time.Time
}

func newReportServer(t *testing.T, lease time.Duration, answers ...reportAnswer) *reportServer {
	t.Helper()
	argument, err := avro.EncodeBlob(avro.Array(avro.Map(map[string]avro.Value{"Value": avro.String("sent")})))
	if err != nil {
		t.Fatal(err)
	}
	server := &reportServer{}
	server.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/worker/activity-tasks/poll":
			_ = json.NewEncoder(w).Encode(map[string]any{"task": map[string]any{
				"task_id": "task-1", "activity_attempt_id": "attempt-1", "lease_owner": "owner",
				"lease_expires_at": time.Now().Add(lease), "activity_type": "example.echo", "payload_codec": "avro",
				"arguments": avroEnvelope{Codec: "avro", Blob: argument},
			}})
		case "/api/worker/activity-tasks/task-1/complete", "/api/worker/activity-tasks/task-1/fail":
			body, err := io.ReadAll(r.Body)
			if err != nil {
				t.Error(err)
			}
			server.mu.Lock()
			server.reports, server.sent = append(server.reports, body), append(server.sent, time.Now())
			answer := answers[min(len(server.reports), len(answers))-1]
			server.mu.Unlock()
			answer(w)
		case "/api/worker/activity-tasks/task-1/status":
			continueActivity(w, "task-1", "attempt-1")
		default:
			t.Errorf("unexpected worker request %s", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(server.Close)
	return server
}

func (server *reportServer) received() [][]byte {
	server.mu.Lock()
	defer server.mu.Unlock()
	return slices.Clone(server.reports)
}

func runReportedActivity(ctx context.Context, t *testing.T, server *reportServer, failed error) (logs string, err error) {
	t.Helper()
	callbacks := 0
	r := activityTestRegistration(t, server.Server, bindHandler(RegistrationSite{}, func(context.Context, input) (string, error) {
		callbacks++
		return "done", failed
	}))
	var written bytes.Buffer
	r.logger = slog.New(slog.NewTextHandler(&written, nil))
	worked, err := r.RunOneActivity(ctx)
	if !worked || callbacks != 1 {
		t.Fatalf("worked=%v callbacks=%d err=%v", worked, callbacks, err)
	}
	return written.String(), err
}

func TestActivityOutcomeIsSentAgainUntilTheServerAnswers(t *testing.T) {
	t.Parallel()
	for name, answers := range map[string][]reportAnswer{
		"lost connections":            {loseAnswer, loseAnswer, loseAnswer, answerReport(200, recordedCompletion)},
		"a proxy's 502 and 504":       {answerReport(502, "<html>"), answerReport(504, ""), answerReport(200, recordedCompletion)},
		"a Server error":              {answerReport(500, `{"reason":"server_error"}`), answerReport(200, recordedCompletion)},
		"a 429 that says retryable":   {answerReport(429, `{"reason":"busy","retryable":true}`), answerReport(200, recordedCompletion)},
		"the first copy was recorded": {loseAnswer, answerReport(409, staleCompletion)},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			server := newReportServer(t, time.Minute, answers...)
			logs, err := runReportedActivity(t.Context(), t, server, nil)
			reports := server.received()
			if err != nil || len(reports) != len(answers) {
				t.Fatalf("reports=%d err=%v", len(reports), err)
			}
			for _, report := range reports[1:] {
				if !bytes.Equal(report, reports[0]) {
					t.Fatal("a repeated report changed")
				}
			}
			if strings.Count(logs, "level=WARN") != 1 || strings.Contains(logs, "level=ERROR") || strings.Contains(logs, "done") {
				t.Fatalf("want one warning without payload values, got %s", logs)
			}
		})
	}
}

func TestActivityFailureIsSentAgain(t *testing.T) {
	t.Parallel()
	failed := &durableworkflow.ApplicationError{Type: "Declined", Message: "no"}
	server := newReportServer(t, time.Minute, loseAnswer, answerReport(503, ""), answerReport(200, recordedFailure))
	if _, err := runReportedActivity(t.Context(), t, server, failed); err != nil || len(server.received()) != 3 {
		t.Fatalf("reports=%d err=%v", len(server.received()), err)
	}

	// The Server closed the attempt, but doesn't say with which outcome.
	server = newReportServer(t, time.Minute, loseAnswer, answerReport(409, staleFailure))
	_, err := runReportedActivity(t.Context(), t, server, failed)
	var refused *transport.Error
	if !errors.As(err, &refused) || refused.Code != "stale_attempt" || len(server.received()) != 2 {
		t.Fatalf("reports=%d err=%v", len(server.received()), err)
	}
}

func TestARefusedActivityOutcomeIsNotTakenForDelivered(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		answers []reportAnswer
		code    string
	}{
		"a first report":       {[]reportAnswer{answerReport(409, staleCompletion)}, "stale_attempt"},
		"another task":         {[]reportAnswer{loseAnswer, answerReport(409, strings.Replace(staleCompletion, "task-1", "task-2", 1))}, "stale_attempt"},
		"another attempt":      {[]reportAnswer{loseAnswer, answerReport(409, strings.Replace(staleCompletion, "attempt-1", "attempt-2", 1))}, "stale_attempt"},
		"another lease owner":  {[]reportAnswer{loseAnswer, answerReport(409, strings.Replace(staleCompletion, `"owner"`, `"other"`, 1))}, "stale_attempt"},
		"an expired attempt":   {[]reportAnswer{loseAnswer, answerReport(409, strings.Replace(staleCompletion, `"attempt_status":"completed"`, `"attempt_status":"expired"`, 1))}, "stale_attempt"},
		"an unfinished one":    {[]reportAnswer{loseAnswer, answerReport(409, strings.Replace(staleCompletion, `"activity_status":"completed"`, `"activity_status":"pending"`, 1))}, "stale_attempt"},
		"another reason":       {[]reportAnswer{loseAnswer, answerReport(409, strings.Replace(staleCompletion, "stale_attempt", "run_cancelled", 1))}, "run_cancelled"},
		"a final 503":          {[]reportAnswer{answerReport(503, `{"reason":"closed","retryable":false}`)}, "closed"},
		"a typed Server error": {[]reportAnswer{answerReport(500, `{"reason":"corrupt_history"}`)}, "corrupt_history"},
		"a refused request":    {[]reportAnswer{answerReport(422, `{"reason":"invalid","retryable":true}`)}, "invalid"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			server := newReportServer(t, time.Minute, tc.answers...)
			_, err := runReportedActivity(t.Context(), t, server, nil)
			var refused *transport.Error
			if !errors.As(err, &refused) || refused.Code != tc.code || len(server.received()) != len(tc.answers) {
				t.Fatalf("reports=%d err=%v", len(server.received()), err)
			}
		})
	}
}

func TestActivityReportStopsWithTheLease(t *testing.T) {
	t.Parallel()
	server := newReportServer(t, 2*time.Second, loseAnswer)
	started := time.Now()
	logs, err := runReportedActivity(t.Context(), t, server, nil)
	if err == nil || len(server.received()) < 2 || time.Since(started) > 3*time.Second || strings.Count(logs, "level=ERROR") != 1 {
		t.Fatalf("reports=%d after %s, err=%v: %s", len(server.received()), time.Since(started), err, logs)
	}
}

func TestReportContextEndsAfterShutdownRunsOut(t *testing.T) {
	t.Parallel()
	task, stopTask := context.WithCancel(t.Context())
	started := time.Now()
	report, stop := reportContext(task, started.Add(time.Minute))
	defer stop()
	stopTask()
	if report.Err() != nil {
		t.Fatal("a report must have time for a request after the shutdown time runs out")
	}
	select {
	case <-report.Done():
		if waited := time.Since(started); waited < reportGrace-time.Second {
			t.Fatalf("the report ended after %s", waited)
		}
	case <-time.After(reportGrace + 5*time.Second):
		t.Fatal("the report outlived its grace")
	}
}

func TestWorkflowFailureIsSentAgain(t *testing.T) {
	t.Parallel()
	var reports int
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if reports++; reports < 3 {
			loseAnswer(w)
			return
		}
		_, _ = fmt.Fprint(w, `{"recorded":true}`)
	}))
	defer server.Close()
	client, err := transport.New(transport.Config{Endpoint: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	r := Registration{http: client}
	claim := workflowClaim{TaskID: "task", RunID: "run", workflowFence: workflowFence{LeaseOwner: "worker", Attempt: 2}}
	if err := r.failWorkflowTask(t.Context(), "/task", &claim, errors.New("broken")); err != nil || reports != 3 {
		t.Fatalf("reports=%d err=%v", reports, err)
	}
}
