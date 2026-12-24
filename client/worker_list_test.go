package client

import (
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"
)

const listedWorker = `{"worker_id":"w 1","namespace":"default","task_queue":"a/b","runtime":"go","sdk_version":"1.27.0","build_id":null,` +
	`"status":"active","supported_workflow_types":["order"],"supported_activity_types":[],"last_heartbeat_at":"2026-12-23T08:00:00.000000Z",` +
	`"registered_at":"2026-12-23T07:00:00.000000Z","task_slots":{"workflow_available":3}}`

const describedQueue = `{"name":"a/b","stats":{"workflow_tasks":{"ready_count":2,"leased_count":1},"activity_tasks":{"ready_count":5,"leased_count":0}},` +
	`"admission":{"workflow_tasks":{"active_worker_count":3}}}`

func workerServer(t *testing.T, answers map[string]string) *Client {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		answer, known := answers[request.URL.RequestURI()]
		if !known || request.Method != http.MethodGet {
			w.WriteHeader(http.StatusNotFound)
			answer = `{"reason":"worker_not_found","message":"` + request.URL.RequestURI() + `"}`
		}
		_, _ = io.WriteString(w, answer)
	}))
	t.Cleanup(server.Close)
	sdk, err := New(Config{Endpoint: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	return sdk
}

func TestWorkersAndTaskQueuesAreRead(t *testing.T) {
	sdk := workerServer(t, map[string]string{
		"/api/workers?next_page_token=t&page_size=1&status=active&task_queue=a%2Fb": `{"workers":[` + listedWorker + `],"next_page_token":"more"}`,
		"/api/workers/w%201":                 listedWorker,
		"/api/task-queues?next_page_token=t": `{"namespace":"default","task_queues":[` + describedQueue + `],"next_page_token":null}`,
		"/api/task-queues/a%2Fb":             describedQueue,
	})
	page, err := sdk.ListWorkers(t.Context(), WorkerListOptions{TaskQueue: "a/b", Status: "active", PageSize: 1, NextPageToken: "t"})
	if err != nil || page.NextPageToken != "more" || len(page.Workers) != 1 {
		t.Fatalf("workers = %+v, %v", page, err)
	}
	worker, err := sdk.DescribeWorker(t.Context(), "w 1")
	if err != nil {
		t.Fatal(err)
	}
	for _, worker := range []WorkerDescription{page.Workers[0], worker} {
		if worker.WorkerID != "w 1" || worker.TaskQueue != "a/b" || worker.Runtime != "go" || worker.SDKVersion != "1.27.0" || worker.BuildID != "" ||
			worker.Status != "active" || !slices.Equal(worker.WorkflowTypes, []string{"order"}) || worker.LastHeartbeatAt.Sub(worker.RegisteredAt).Hours() != 1 {
			t.Fatalf("worker = %+v", worker)
		}
	}
	queues, err := sdk.ListTaskQueues(t.Context(), "t")
	if err != nil || queues.NextPageToken != "" || len(queues.TaskQueues) != 1 {
		t.Fatalf("task queues = %+v, %v", queues, err)
	}
	queue, err := sdk.DescribeTaskQueue(t.Context(), "a/b")
	want := TaskQueueDescription{Name: "a/b", WorkflowTasks: TaskCounts{Ready: 2, Leased: 1}, ActivityTasks: TaskCounts{Ready: 5}, ActiveWorkers: 3}
	if err != nil || queue != want || queues.TaskQueues[0] != want {
		t.Fatalf("task queue = %+v, %v", queue, err)
	}
	var refusal *Error
	if _, err := sdk.DescribeWorker(t.Context(), "gone"); !errors.As(err, &refusal) || refusal.Code != "worker_not_found" {
		t.Fatalf("unknown worker = %v", err)
	}
}

func TestWorkerAndTaskQueueAnswersMustHoldTogether(t *testing.T) {
	sdk := workerServer(t, map[string]string{
		"/api/workers":           `{"workers":[` + listedWorker + `]}`,
		"/api/workers/other":     listedWorker,
		"/api/task-queues":       `{"task_queues":[{"name":"q"}],"next_page_token":null}`,
		"/api/task-queues/other": describedQueue,
	})
	_, listed := sdk.ListWorkers(t.Context(), WorkerListOptions{})
	_, described := sdk.DescribeWorker(t.Context(), "other")
	_, queues := sdk.ListTaskQueues(t.Context(), "")
	_, queue := sdk.DescribeTaskQueue(t.Context(), "other")
	for code, err := range map[string]error{"invalid_worker_list": listed, "invalid_worker_response": described, "invalid_task_queue_list": queues, "invalid_task_queue_response": queue} {
		var refusal *Error
		if !errors.As(err, &refusal) || refusal.Code != code {
			t.Errorf("error = %v, want code %s", err, code)
		}
	}
	if _, err := sdk.DescribeWorker(t.Context(), ".."); err == nil {
		t.Error("a dot segment was sent as a worker ID")
	}
	if _, err := sdk.ListWorkers(t.Context(), WorkerListOptions{PageSize: 101}); err == nil {
		t.Error("a page of 101 workers was requested")
	}
}

func TestArchiveKeepsTheSelectedRun(t *testing.T) {
	for outcome, code := range map[string]string{"archived": "", "archive_not_needed": "", "terminated": "invalid_archive_receipt"} {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
			if body, _ := io.ReadAll(request.Body); request.URL.Path != "/api/workflows/invoice-42/runs/selected-run/archive" || string(body) != `{"reason":"audit"}` {
				t.Errorf("archive request %s %s", request.URL.Path, body)
			}
			_, _ = io.WriteString(w, `{"workflow_id":"invoice-42","run_id":"selected-run","command_id":"command-9","command_status":"accepted","outcome":"`+outcome+`"}`)
		}))
		sdk, err := New(Config{Endpoint: server.URL})
		if err != nil {
			t.Fatal(err)
		}
		handle := &Handle[string]{WorkflowID: "invoice-42", RunID: "selected-run", client: sdk}
		receipt, err := handle.Archive(t.Context(), ArchiveOptions{Reason: "audit"})
		var refusal *Error
		if code == "" && (err != nil || receipt.CommandID != "command-9") || code != "" && (!errors.As(err, &refusal) || refusal.Code != code) {
			t.Errorf("archive with outcome %s = %+v, %v", outcome, receipt, err)
		}
		server.Close()
	}
}
