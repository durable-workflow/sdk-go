package client

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

const waitingWorkflow = `{"status":"pending","workflow_type":"greter","task_queue":"hello","wait_kind":"workflow-task","wait_reason":"Workflow task ready"}`
const waitingActivity = `{"status":"waiting","workflow_type":"greter","task_queue":"hello","wait_kind":"activity","wait_reason":"Waiting for activity gret"}`

func waitingQueue(kind, name, reason, workflows, activities string) string {
	return `{"name":"hello","pollers":[{"status":"stale","supported_workflow_types":["gone"],"supported_activity_types":["gone"]},` +
		`{"status":"active","supported_workflow_types":[` + workflows + `],"supported_activity_types":[` + activities + `]}],` +
		`"stats":{"type_coverage":{"by_type":[{"task_kind":"` + kind + `","type":"` + name + `","reason":"` + reason + `"}]}}}`
}

func TestMissingWorkerTextsThatAllSDKsShare(t *testing.T) {
	t.Parallel()
	for name, row := range map[string]struct{ run, queue, want string }{
		"workflow type": {waitingWorkflow, waitingQueue("workflow", "greter", "unsupported_type", `"greeter"`, ""),
			`no worker on the task queue "hello" runs the workflow type "greter" yet; its workers run "greeter"`},
		"activity type": {waitingActivity, waitingQueue("activity", "gret", "unsupported_type", "", `"wave","greet"`),
			`no worker on the task queue "hello" runs the activity type "gret" yet; its workers run "greet", "wave"`},
		"no activities": {waitingActivity, waitingQueue("activity", "gret", "unsupported_type", "", ""),
			`no worker on the task queue "hello" runs the activity type "gret" yet; its workers run no activities`},
		"no worker": {waitingWorkflow, waitingQueue("workflow", "greter", "no_active_pollers", "", ""),
			`no worker polls the task queue "hello" yet`},
		"many types": {waitingWorkflow, waitingQueue("workflow", "greter", "unsupported_type", `"a","b","c","d","e","f","g","h","i","j","k","l"`, ""),
			`no worker on the task queue "hello" runs the workflow type "greter" yet; its workers run "a", "b", "c", "d", "e", "f", "g", "h", "i", "j" and 2 more`},
		"another run's workflow": {waitingWorkflow, waitingQueue("workflow", "other", "unsupported_type", "", ""), ""},
		"another run's activity": {waitingWorkflow, waitingQueue("activity", "greter", "unsupported_type", "", ""), ""},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			var run waitingRunDescription
			var queue waitingQueueDescription
			if err := json.Unmarshal([]byte(row.run), &run); err != nil {
				t.Fatal(err)
			}
			if err := json.Unmarshal([]byte(row.queue), &queue); err != nil {
				t.Fatal(err)
			}
			if got := describeMissingWorker(run, queue); got != row.want {
				t.Fatalf("got  %s\nwant %s", got, row.want)
			}
		})
	}
}

func waitingHandle(t *testing.T, logs io.Writer, queueStatus int, questions *atomic.Int32) *Handle[string] {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if strings.HasPrefix(request.URL.Path, "/api/task-queues/") {
			questions.Add(1)
			w.WriteHeader(queueStatus)
			_, _ = io.WriteString(w, waitingQueue("workflow", "greter", "no_active_pollers", "", ""))
			return
		}
		_, _ = io.WriteString(w, waitingWorkflow)
	}))
	t.Cleanup(server.Close)
	c, err := New(Config{Endpoint: server.URL, Logger: slog.New(slog.NewTextHandler(logs, nil))})
	if err != nil {
		t.Fatal(err)
	}
	return &Handle[string]{WorkflowID: "order", RunID: "run", client: c}
}

func TestResultSaysAtItsDeadlineThatNoWorkerPolls(t *testing.T) {
	t.Parallel()
	for status, want := range map[int]bool{http.StatusOK: true, http.StatusForbidden: false} {
		var logs bytes.Buffer
		var questions atomic.Int32
		handle := waitingHandle(t, &logs, status, &questions)
		ctx, cancel := context.WithTimeout(t.Context(), 400*time.Millisecond)
		_, err := handle.Result(ctx)
		cancel()
		if err == nil || strings.Contains(err.Error(), `no worker polls the task queue "hello" yet`) != want {
			t.Errorf("queue status %d: %v", status, err)
		}
		if questions.Load() != 1 || logs.Len() != 0 {
			t.Errorf("queue status %d: %d questions, logs %q; want one question and no log line", status, questions.Load(), logs.String())
		}
	}
}

func TestAWaitingRunIsExplainedTwice(t *testing.T) {
	t.Parallel()
	var logs bytes.Buffer
	var questions atomic.Int32
	handle := waitingHandle(t, &logs, http.StatusOK, &questions)
	run := newWaitingRun(t.Context(), handle.client, "order", "/api/workflows/order/runs/run")
	for _, after := range []time.Duration{0, 4, 6, 7, 31, 90} {
		run.started = time.Now().Add(-after * time.Second)
		run.check(t.Context())
	}
	line := `msg="workflow \"order\" waits: no worker polls the task queue \"hello\" yet"`
	if got := strings.Count(logs.String(), line); got != 2 || questions.Load() != 2 {
		t.Fatalf("%d warnings and %d questions, want 2 of each:\n%s", got, questions.Load(), logs.String())
	}
}

func TestResultPollsFastAtFirst(t *testing.T) {
	t.Parallel()
	var total, delay time.Duration
	for range 4 {
		delay = resultPollDelay(delay)
		total += delay
	}
	if total > 450*time.Millisecond || resultPollDelay(time.Second) != longestResultPoll {
		t.Fatalf("four delays take %s", total)
	}
}
