package worker

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	durableworkflow "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/workflow"
)

// A stopping worker answers the task that the Server had already sent, if it
// is still busy, and closes its polls and signs off as soon as nothing runs
// (sdk-go#596).
func TestAStoppingWorkerAnswersItsOpenPolls(t *testing.T) {
	arguments := encodeHistoryValue(t, []any{durableworkflow.Unit{}})
	workflowTask := func(w http.ResponseWriter) { writeWorkflowClaimFixture(w, newWorkflowClaimFixture(t)) }
	activityTask := func(id string, admission bool) func(http.ResponseWriter) {
		return func(w http.ResponseWriter) {
			_ = json.NewEncoder(w).Encode(map[string]any{"task": map[string]any{
				"task_id": id, "activity_attempt_id": deliveryAttempt, "lease_owner": "owner", "attempt_number": 1,
				"lease_expires_at": time.Now().Add(time.Minute), "activity_type": "fixture.activity", "payload_codec": "avro",
				"admission_required": admission, "arguments": map[string]string{"codec": "avro", "blob": arguments},
			}})
		}
	}
	for name, test := range map[string]struct {
		busy bool
		// poll is the poll that the Server answers after the stop.
		poll  string
		task  func(http.ResponseWriter)
		wants string
	}{
		"a workflow task is done":       {busy: true, poll: "workflow", task: workflowTask, wants: workflowFixturePath + "/complete"},
		"an activity is given back":     {busy: true, poll: "activity", task: activityTask("task-2", true), wants: "/api/worker/activity-tasks/task-2/release"},
		"nothing arrives":               {busy: true},
		"nothing runs and it signs off": {},
	} {
		t.Run(name, func(t *testing.T) {
			requests := make(chan string, 100)
			answer, release, started, polling := make(chan struct{}), make(chan struct{}), make(chan struct{}), make(chan string, 10)
			activities := make(chan func(http.ResponseWriter), 1)
			if test.busy {
				activities <- activityTask("task-1", false)
			}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.Copy(io.Discard, r.Body)
				poll, isPoll := strings.CutSuffix(strings.TrimPrefix(r.URL.Path, "/api/worker/"), "-tasks/poll")
				if isPoll {
					if poll == "activity" {
						select {
						case task := <-activities:
							task(w)
							return
						default:
						}
					}
					polling <- poll
					if poll == test.poll {
						select {
						case <-answer:
							test.task(w)
							return
						case <-r.Context().Done():
						}
					}
					<-r.Context().Done()
					requests <- "closed " + poll
					return
				}
				requests <- r.URL.Path
				switch path := r.URL.Path; {
				case path == "/api/cluster/info":
					_, _ = io.WriteString(w, clusterInfo)
				case path == "/api/worker/register":
					receipt := workerReceipt()
					receipt["worker_id"] = "owner"
					_ = json.NewEncoder(w).Encode(receipt)
				case strings.HasSuffix(path, "/deregister"):
					_, _ = io.WriteString(w, `{"worker_id":"owner","outcome":"deregistered","registration_token":"`+fixtureFence+`","recovered_workflow_task_count":0}`)
				case strings.HasSuffix(path, "/release"):
					_, _ = io.WriteString(w, `{"task_id":"task-2","activity_attempt_id":"`+deliveryAttempt+`","lease_owner":"owner","outcome":"released"}`)
				case strings.HasPrefix(path, workflowFixturePath):
					_, _ = io.WriteString(w, `{"task_id":"task-1","workflow_task_attempt":2,"run_id":"run-1","outcome":"completed","recorded":true,"run_status":"completed"}`)
				default:
					_, _ = io.WriteString(w, `{"task_id":"task-1","activity_attempt_id":"`+deliveryAttempt+`","recorded":true,"outcome":"completed"}`)
				}
			}))
			defer server.Close()

			var registry Registry
			if err := RegisterActivity(&registry, durableworkflow.Activity[durableworkflow.Unit, string]("fixture.activity"), func(context.Context, durableworkflow.Unit) (string, error) {
				close(started)
				<-release
				return "done", nil
			}); err != nil {
				t.Fatal(err)
			}
			if err := RegisterWorkflow(&registry, durableworkflow.Workflow[durableworkflow.Unit, string]("fixture.workflow"), func(workflow.Context, durableworkflow.Unit) (string, error) {
				return "done", nil
			}); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			wait := func(want string) {
				t.Helper()
				for {
					select {
					case got := <-requests:
						if got == want {
							return
						}
						if strings.HasSuffix(got, "/deregister") {
							t.Fatalf("the worker signed off before %s", want)
						}
					case <-ctx.Done():
						t.Fatalf("no %s", want)
					}
				}
			}
			worker := New(&registry, Config{Endpoint: server.URL, WorkerID: "owner", TaskQueue: "queue", Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
			running := make(chan error, 1)
			go func() { running <- worker.Run(ctx) }()
			for range 2 { // one poll for workflow tasks, one for activities
				select {
				case <-polling:
				case <-ctx.Done():
					t.Fatal("the worker doesn't poll")
				}
			}
			if test.busy {
				<-started
			}
			stopped := make(chan error, 1)
			stopping := time.Now()
			go func() { stopped <- worker.Stop(ctx) }()
			if test.busy {
				time.Sleep(200 * time.Millisecond)
				select {
				case <-stopped:
					t.Fatal("the worker stopped during its activity")
				default:
				}
				close(answer)
				if test.wants != "" {
					wait(test.wants)
				}
				select {
				case poll := <-polling:
					t.Fatalf("the stopping worker started a new %s poll", poll)
				default:
				}
				close(release)
				stopping = time.Now()
			}
			if err := <-stopped; err != nil {
				t.Fatal(err)
			}
			if took := time.Since(stopping); took > 2*time.Second {
				t.Errorf("the worker stopped %s after its last task", took)
			}
			if err := <-running; err != nil {
				t.Fatal(err)
			}
		})
	}
}
