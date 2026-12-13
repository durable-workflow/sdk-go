package client_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/client"
)

// listServer answers each request with respond and records the requests.
type listServer struct {
	t       *testing.T
	mu      sync.Mutex
	queries []url.Values
	paths   []string
	respond func(call int, r *http.Request) (int, any)
	client  *client.Client
}

func newListServer(t *testing.T, respond func(call int, r *http.Request) (int, any)) *listServer {
	t.Helper()
	ls := &listServer{t: t, respond: respond}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.Header.Get("X-Namespace") != "billing" ||
			r.Header.Get("X-Durable-Workflow-Control-Plane-Version") != "2" {
			t.Errorf("list request = %s, namespace %q, version %q", r.Method, r.Header.Get("X-Namespace"),
				r.Header.Get("X-Durable-Workflow-Control-Plane-Version"))
		}
		ls.mu.Lock()
		ls.queries = append(ls.queries, r.URL.Query())
		ls.paths = append(ls.paths, r.URL.EscapedPath())
		call := len(ls.queries)
		ls.mu.Unlock()
		status, body := respond(call, r)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		if text, ok := body.(string); ok {
			_, _ = io.WriteString(w, text)
			return
		}
		_ = json.NewEncoder(w).Encode(body)
	}))
	t.Cleanup(server.Close)
	sdk, err := client.New(client.Config{Endpoint: server.URL, Namespace: "billing"})
	if err != nil {
		t.Fatal(err)
	}
	ls.client = sdk
	return ls
}

func (ls *listServer) calls() int {
	ls.mu.Lock()
	defer ls.mu.Unlock()
	return len(ls.queries)
}

func (ls *listServer) query(call int) url.Values {
	ls.mu.Lock()
	defer ls.mu.Unlock()
	return ls.queries[call-1]
}

func listedRun(id, status, bucket string) map[string]any {
	return map[string]any{
		"workflow_id": id, "run_id": "run-" + id, "workflow_type": "orders.approval",
		"business_key": nil, "status": status, "status_bucket": bucket, "task_queue": "orders",
		"is_terminal": bucket != "running", "compatibility": nil, "compatibility_status": "compatible",
		"started_at": "2026-12-13T10:00:00.123456Z", "closed_at": nil, "search_attributes": []any{},
	}
}

func listPage(next any, workflows ...map[string]any) map[string]any {
	if workflows == nil {
		workflows = []map[string]any{}
	}
	return map[string]any{"workflows": workflows, "workflow_count": len(workflows), "next_page_token": next}
}

func requireCode(t *testing.T, err error, code string, status int) {
	t.Helper()
	var refusal *client.Error
	if !errors.As(err, &refusal) || refusal.Code != code || refusal.StatusCode != status {
		t.Fatalf("error = %v, want *client.Error %s with status %d", err, code, status)
	}
}

func TestListWorkflowsSendsFiltersAndMapsSummaries(t *testing.T) {
	t.Parallel()

	ls := newListServer(t, func(_ int, r *http.Request) (int, any) {
		if r.URL.Path != "/api/workflows" {
			t.Errorf("list path = %s", r.URL.Path)
		}
		return http.StatusOK, listPage(nil, listedRun("order:42", "completed", "completed"))
	})

	page, err := ls.client.ListWorkflows(t.Context(), client.ListOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if len(ls.query(1)) != 0 || page.NextPageToken != "" || len(page.Workflows) != 1 {
		t.Fatalf("unfiltered list = query %v, page %+v", ls.query(1), page)
	}

	_, err = ls.client.ListWorkflows(t.Context(), client.ListOptions{
		WorkflowType: "​ orders.approval\n", Status: client.StatusBucketCompleted,
		Query: `BusinessKey = "customer 7" AND x&y`, PageSize: 2, NextPageToken: "MA==",
	})
	if err != nil {
		t.Fatal(err)
	}
	want := url.Values{
		"workflow_type": {"orders.approval"}, "status": {"completed"},
		"query": {`BusinessKey = "customer 7" AND x&y`}, "page_size": {"2"}, "next_page_token": {"MA=="},
	}
	if got := ls.query(2); !reflect.DeepEqual(got, want) {
		t.Fatalf("list query = %v, want %v", got, want)
	}
}

func TestListWorkflowsMapsEachSummary(t *testing.T) {
	t.Parallel()

	ls := newListServer(t, func(int, *http.Request) (int, any) {
		completed := listedRun("order:42", "completed", "completed")
		completed["business_key"] = "customer-7"
		completed["compatibility"] = "checkout-v7"
		completed["closed_at"] = "2026-12-13T10:00:05.5Z"
		open := listedRun("order-43", "waiting", "running")
		open["task_queue"] = nil
		open["started_at"] = nil
		open["unsupported_ready_task"] = map[string]any{"reason": "future field"}
		return http.StatusOK, listPage("MQ==", completed, open)
	})
	page, err := ls.client.ListWorkflows(t.Context(), client.ListOptions{})
	if err != nil {
		t.Fatal(err)
	}
	started := time.Date(2026, 12, 13, 10, 0, 0, 123456000, time.UTC)
	want := client.WorkflowPage{
		Workflows: []client.WorkflowSummary{
			{
				WorkflowID: "order:42", RunID: "run-order:42", WorkflowType: "orders.approval", BusinessKey: "customer-7",
				TaskQueue: "orders", Status: dw.RunStatusCompleted, StatusBucket: client.StatusBucketCompleted, Closed: true,
				BuildID: "checkout-v7", StartedAt: started, ClosedAt: time.Date(2026, 12, 13, 10, 0, 5, 500000000, time.UTC),
			},
			{
				WorkflowID: "order-43", RunID: "run-order-43", WorkflowType: "orders.approval",
				Status: dw.RunStatusWaiting, StatusBucket: client.StatusBucketRunning,
			},
		},
		NextPageToken: "MQ==",
	}
	if !reflect.DeepEqual(page, want) {
		t.Fatalf("page = %+v\nwant %+v", page, want)
	}

	handle, err := client.SelectRun[any](ls.client, page.Workflows[0].WorkflowID, page.Workflows[0].RunID)
	if err != nil || handle.WorkflowID != "order:42" || handle.RunID != "run-order:42" {
		t.Fatalf("select listed run = %+v, %v", handle, err)
	}
}

func TestListWorkflowsValidatesOptionsBeforeAnyRequest(t *testing.T) {
	t.Parallel()

	ls := newListServer(t, func(int, *http.Request) (int, any) {
		return http.StatusOK, listPage(nil)
	})
	refused := map[string]client.ListOptions{
		"page size below range":    {PageSize: -1},
		"page size above range":    {PageSize: 201},
		"cancelled status":         {Status: client.StatusBucket(dw.RunStatusCancelled)},
		"waiting status":           {Status: client.StatusBucket(dw.RunStatusWaiting)},
		"misspelled status":        {Status: "Running"},
		"blank workflow type":      {WorkflowType: "  "},
		"long workflow type":       {WorkflowType: strings.Repeat("w", 256)},
		"invalid UTF-8 type":       {WorkflowType: "orders\xff"},
		"invalid UTF-8 query":      {Query: "\xffquery"},
		"invalid UTF-8 page token": {NextPageToken: "\xfe"},
	}
	for name, options := range refused {
		if _, err := ls.client.ListWorkflows(t.Context(), options); err == nil {
			t.Errorf("%s: list accepted %+v", name, options)
		}
	}
	for _, unconfigured := range []*client.Client{nil, {}} {
		if _, err := unconfigured.ListWorkflows(t.Context(), client.ListOptions{}); err == nil {
			t.Error("list accepted an unconfigured client")
		}
	}
	if calls := ls.calls(); calls != 0 {
		t.Fatalf("invalid list options sent %d requests", calls)
	}
	for _, size := range []int{1, 200} {
		if _, err := ls.client.ListWorkflows(t.Context(), client.ListOptions{PageSize: size}); err != nil {
			t.Errorf("page size %d: %v", size, err)
		}
		if got := ls.query(ls.calls()).Get("page_size"); got != strconv.Itoa(size) {
			t.Errorf("page size %d sent as %q", size, got)
		}
	}
	for _, status := range []client.StatusBucket{client.StatusBucketRunning, client.StatusBucketCompleted, client.StatusBucketFailed} {
		if _, err := ls.client.ListWorkflows(t.Context(), client.ListOptions{Status: status}); err != nil {
			t.Errorf("status %s: %v", status, err)
		}
	}
}

func TestListWorkflowsChecksStatusMapping(t *testing.T) {
	t.Parallel()

	cases := []struct {
		status, bucket string
		terminal       bool
		valid          bool
	}{
		{"pending", "running", false, true},
		{"running", "running", false, true},
		{"waiting", "running", false, true},
		{"completed", "completed", true, true},
		{"failed", "failed", true, true},
		{"cancelled", "failed", true, true},
		{"terminated", "failed", true, true},
		// A status this release doesn't name keeps the Server's bucket.
		{"paused", "running", false, true},
		{"archived", "completed", true, true},
		{"waiting", "failed", true, false},
		{"cancelled", "completed", true, false},
		{"completed", "completed", false, false},
		{"running", "running", true, false},
		{"paused", "paused", false, false},
		{"", "running", false, false},
	}
	for _, tc := range cases {
		t.Run(tc.status+"/"+tc.bucket+"/"+strconv.FormatBool(tc.terminal), func(t *testing.T) {
			ls := newListServer(t, func(int, *http.Request) (int, any) {
				run := listedRun("order-1", tc.status, tc.bucket)
				run["is_terminal"] = tc.terminal
				return http.StatusOK, listPage(nil, run)
			})
			page, err := ls.client.ListWorkflows(t.Context(), client.ListOptions{})
			if !tc.valid {
				requireCode(t, err, "invalid_workflow_list", 0)
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			got := page.Workflows[0]
			if got.Status != dw.RunStatus(tc.status) || got.StatusBucket != client.StatusBucket(tc.bucket) || got.Closed != tc.terminal {
				t.Errorf("mapped to %+v", got)
			}
		})
	}
}

func TestListWorkflowsVerifiesTheResponse(t *testing.T) {
	t.Parallel()

	modified := func(change func(map[string]any)) map[string]any {
		run := listedRun("order-1", "running", "running")
		change(run)
		return listPage(nil, run)
	}
	responses := map[string]any{
		"missing workflows":      `{"workflow_count":0,"next_page_token":null}`,
		"null workflows":         `{"workflows":null,"workflow_count":0,"next_page_token":null}`,
		"missing count":          `{"workflows":[],"next_page_token":null}`,
		"wrong count":            map[string]any{"workflows": []any{listedRun("order-1", "running", "running")}, "workflow_count": 2, "next_page_token": nil},
		"missing page token":     `{"workflows":[],"workflow_count":0}`,
		"numeric page token":     `{"workflows":[],"workflow_count":0,"next_page_token":1}`,
		"page larger than asked": listPage(nil, listedRun("order-1", "running", "running"), listedRun("order-2", "running", "running"), listedRun("order-3", "running", "running")),
		"missing workflow ID":    modified(func(run map[string]any) { delete(run, "workflow_id") }),
		"missing run ID":         modified(func(run map[string]any) { run["run_id"] = "" }),
		"missing workflow type":  modified(func(run map[string]any) { run["workflow_type"] = nil }),
		"missing terminal flag":  modified(func(run map[string]any) { delete(run, "is_terminal") }),
		"malformed start time":   modified(func(run map[string]any) { run["started_at"] = "yesterday" }),
		"malformed close time":   modified(func(run map[string]any) { run["closed_at"] = "2026-12-13 10:00:00" }),
		"row outside the filter": listPage(nil, listedRun("order-1", "failed", "failed")),
		"not an object":          `[]`,
	}
	for name, body := range responses {
		ls := newListServer(t, func(int, *http.Request) (int, any) { return http.StatusOK, body })
		options := client.ListOptions{PageSize: 2}
		if name == "row outside the filter" {
			options.Status = client.StatusBucketCompleted
		}
		_, err := ls.client.ListWorkflows(t.Context(), options)
		var refusal *client.Error
		if !errors.As(err, &refusal) || (refusal.Code != "invalid_workflow_list" && refusal.Code != "invalid_response") {
			t.Errorf("%s: list = %v, want invalid_workflow_list", name, err)
		}
	}
}

func TestListWorkflowsReportsServerRefusals(t *testing.T) {
	t.Parallel()

	ls := newListServer(t, func(call int, _ *http.Request) (int, any) {
		if call == 1 {
			// Native 3.56.0 refuses a page that holds a build-pinned run (server#1791).
			return http.StatusConflict, map[string]any{"reason": "unqualified_build_visibility"}
		}
		return http.StatusUnprocessableEntity, map[string]any{
			"reason": "validation_failed", "message": "The query is invalid.",
			"errors": map[string]any{"query": []string{"The query is invalid."}},
		}
	})
	_, err := ls.client.ListWorkflows(t.Context(), client.ListOptions{})
	requireCode(t, err, "unqualified_build_visibility", http.StatusConflict)
	_, err = ls.client.ListWorkflows(t.Context(), client.ListOptions{Query: "WorkflowType ="})
	requireCode(t, err, "validation_failed", http.StatusUnprocessableEntity)
}

// pagedServer serves pages of single-letter workflow IDs: page i (from 0)
// holds pages[i] and continues with the token "p<i+1>".
func pagedServer(t *testing.T, pages [][]string, override func(call int) (int, any, bool)) *listServer {
	return newListServer(t, func(call int, r *http.Request) (int, any) {
		if override != nil {
			if status, body, ok := override(call); ok {
				return status, body
			}
		}
		index := 0
		if token := r.URL.Query().Get("next_page_token"); token != "" {
			index, _ = strconv.Atoi(strings.TrimPrefix(token, "p"))
		}
		runs := make([]map[string]any, 0, len(pages[index]))
		for _, id := range pages[index] {
			runs = append(runs, listedRun(id, "running", "running"))
		}
		var next any
		if index+1 < len(pages) {
			next = "p" + strconv.Itoa(index+1)
		}
		return http.StatusOK, listPage(next, runs...)
	})
}

func collect(t *testing.T, seq func(func(client.WorkflowSummary, error) bool)) ([]string, error) {
	t.Helper()
	var ids []string
	for summary, err := range seq {
		if err != nil {
			if summary != (client.WorkflowSummary{}) {
				t.Errorf("error step carried summary %+v", summary)
			}
			return ids, err
		}
		ids = append(ids, summary.WorkflowID)
	}
	return ids, nil
}

func TestWorkflowsFollowsEveryPage(t *testing.T) {
	t.Parallel()

	ls := pagedServer(t, [][]string{{"a", "b"}, {}, {"c", "d"}, {"e"}}, nil)
	options := client.ListOptions{WorkflowType: "orders.approval", Status: client.StatusBucketRunning, PageSize: 2}
	ids, err := collect(t, ls.client.Workflows(t.Context(), options))
	if err != nil || strings.Join(ids, ",") != "a,b,c,d,e" {
		t.Fatalf("workflows = %v, %v", ids, err)
	}
	if ls.calls() != 4 {
		t.Fatalf("pages read = %d, want 4", ls.calls())
	}
	for call, token := range []string{"", "p1", "p2", "p3"} {
		query := ls.query(call + 1)
		if query.Get("next_page_token") != token || query.Get("workflow_type") != "orders.approval" ||
			query.Get("status") != "running" || query.Get("page_size") != "2" {
			t.Errorf("page %d query = %v", call+1, query)
		}
	}

	// The sequence restarts on a second pass and can start from a token.
	ids, err = collect(t, ls.client.Workflows(t.Context(), client.ListOptions{NextPageToken: "p2"}))
	if err != nil || strings.Join(ids, ",") != "c,d,e" {
		t.Fatalf("workflows from p2 = %v, %v", ids, err)
	}
}

func TestWorkflowsStopsWhenTheLoopBreaks(t *testing.T) {
	t.Parallel()

	ls := pagedServer(t, [][]string{{"a", "b"}, {"c", "d"}, {"e"}}, nil)
	var ids []string
	for summary, err := range ls.client.Workflows(t.Context(), client.ListOptions{PageSize: 2}) {
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, summary.WorkflowID)
		if summary.WorkflowID == "c" {
			break
		}
	}
	if strings.Join(ids, ",") != "a,b,c" || ls.calls() != 2 {
		t.Fatalf("break after c = %v with %d requests, want a,b,c with 2", ids, ls.calls())
	}
}

func TestWorkflowsYieldsAMidIterationErrorAndEnds(t *testing.T) {
	t.Parallel()

	ls := pagedServer(t, [][]string{{"a", "b"}, {"c"}, {"d"}}, func(call int) (int, any, bool) {
		if call == 2 {
			return http.StatusConflict, map[string]any{"reason": "unqualified_build_visibility"}, true
		}
		return 0, nil, false
	})
	var ids []string
	var failures []error
	for summary, err := range ls.client.Workflows(t.Context(), client.ListOptions{}) {
		if err != nil {
			failures = append(failures, err)
			continue
		}
		ids = append(ids, summary.WorkflowID)
	}
	if strings.Join(ids, ",") != "a,b" || len(failures) != 1 || ls.calls() != 2 {
		t.Fatalf("mid-iteration failure = %v, %v after %d requests", ids, failures, ls.calls())
	}
	requireCode(t, failures[0], "unqualified_build_visibility", http.StatusConflict)

	// An invalid option is the only step.
	steps := 0
	for _, err := range ls.client.Workflows(t.Context(), client.ListOptions{PageSize: 500}) {
		steps++
		if err == nil {
			t.Error("invalid page size yielded a summary")
		}
	}
	if steps != 1 || ls.calls() != 2 {
		t.Fatalf("invalid options = %d steps, %d requests", steps, ls.calls())
	}

	// A cancelled context ends the sequence with its error.
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := collect(t, ls.client.Workflows(ctx, client.ListOptions{})); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled iteration = %v", err)
	}
}

func TestWorkflowsRefusesARepeatedPageToken(t *testing.T) {
	t.Parallel()

	for name, tokens := range map[string][]string{
		"same token":    {"t1", "t1"},
		"two-page loop": {"t1", "t2", "t1"},
		"longer loop":   {"t1", "t2", "t3", "t4", "t5", "t2", "t3", "t4", "t5", "t2", "t3", "t4", "t5"},
	} {
		ls := newListServer(t, func(call int, _ *http.Request) (int, any) {
			if call > len(tokens) {
				t.Errorf("%s: read page %d after the loop", name, call)
				return http.StatusOK, listPage(nil)
			}
			return http.StatusOK, listPage(tokens[call-1], listedRun("w"+strconv.Itoa(call), "running", "running"))
		})
		_, err := collect(t, ls.client.Workflows(t.Context(), client.ListOptions{}))
		requireCode(t, err, "repeated_page_token", 0)
	}
}

func runEntry(number int, status, bucket string, current bool) map[string]any {
	return map[string]any{
		"run_id": "run-" + strconv.Itoa(number), "run_number": number, "workflow_type": "orders.approval",
		"business_key": nil, "status": status, "status_bucket": bucket, "is_terminal": bucket != "running",
		"is_current_run": current, "task_queue": "orders", "compatibility": nil,
		"started_at": "2026-12-13T10:00:00.000000Z", "closed_at": nil, "memo": map[string]any{},
	}
}

func runPage(workflowID string, next any, runs ...map[string]any) map[string]any {
	if runs == nil {
		runs = []map[string]any{}
	}
	return map[string]any{"workflow_id": workflowID, "run_count": len(runs), "runs": runs, "next_page_token": next}
}

func TestListRunsReadsAWorkflowsRuns(t *testing.T) {
	t.Parallel()

	ls := newListServer(t, func(call int, r *http.Request) (int, any) {
		if r.URL.EscapedPath() != "/api/workflows/order:42/runs" {
			t.Errorf("runs path = %s", r.URL.EscapedPath())
		}
		if call == 1 {
			first := runEntry(1, "completed", "completed", false)
			first["compatibility"] = "checkout-v7"
			first["closed_at"] = "2026-12-13T10:00:01.000000Z"
			return http.StatusOK, runPage("order:42", "YXNjOjE=", first)
		}
		return http.StatusOK, runPage("order:42", nil, runEntry(3, "waiting", "running", true), runEntry(2, "completed", "completed", false))
	})
	page, err := ls.client.ListRuns(t.Context(), "order:42", client.RunListOptions{PageSize: 1})
	if err != nil {
		t.Fatal(err)
	}
	want := client.RunPage{
		Runs: []client.RunSummary{{
			WorkflowSummary: client.WorkflowSummary{
				WorkflowID: "order:42", RunID: "run-1", WorkflowType: "orders.approval", TaskQueue: "orders",
				Status: dw.RunStatusCompleted, StatusBucket: client.StatusBucketCompleted, Closed: true, BuildID: "checkout-v7",
				StartedAt: time.Date(2026, 12, 13, 10, 0, 0, 0, time.UTC), ClosedAt: time.Date(2026, 12, 13, 10, 0, 1, 0, time.UTC),
			},
			RunNumber: 1,
		}},
		NextPageToken: "YXNjOjE=",
	}
	if !reflect.DeepEqual(page, want) {
		t.Fatalf("runs page = %+v\nwant %+v", page, want)
	}
	if got := ls.query(1); !reflect.DeepEqual(got, url.Values{"page_size": {"1"}}) {
		t.Fatalf("first runs query = %v", got)
	}

	page, err = ls.client.ListRuns(t.Context(), "order:42", client.RunListOptions{NewestFirst: true, NextPageToken: "ZGVzYzo0"})
	if err != nil {
		t.Fatal(err)
	}
	if got := ls.query(2); !reflect.DeepEqual(got, url.Values{"order": {"desc"}, "next_page_token": {"ZGVzYzo0"}}) {
		t.Fatalf("newest-first runs query = %v", got)
	}
	if len(page.Runs) != 2 || page.Runs[0].RunNumber != 3 || !page.Runs[0].CurrentRun || page.Runs[0].WorkflowID != "order:42" ||
		page.Runs[1].RunNumber != 2 || page.Runs[1].CurrentRun || page.NextPageToken != "" {
		t.Fatalf("newest-first runs = %+v", page)
	}
}

func TestListRunsValidatesAndVerifies(t *testing.T) {
	t.Parallel()

	responses := map[string]any{
		"another workflow":    runPage("order-43", nil, runEntry(1, "running", "running", true)),
		"wrong count":         map[string]any{"workflow_id": "order-42", "run_count": 3, "runs": []any{}, "next_page_token": nil},
		"missing runs":        map[string]any{"workflow_id": "order-42", "run_count": 0, "next_page_token": nil},
		"missing page token":  map[string]any{"workflow_id": "order-42", "run_count": 0, "runs": []any{}},
		"out of order":        runPage("order-42", nil, runEntry(2, "completed", "completed", false), runEntry(1, "completed", "completed", false)),
		"repeated run number": runPage("order-42", nil, runEntry(1, "completed", "completed", false), runEntry(1, "running", "running", true)),
		"missing run number":  runPage("order-42", nil, runEntry(0, "running", "running", true)),
		"missing current flag": runPage("order-42", nil, func() map[string]any {
			run := runEntry(1, "running", "running", true)
			delete(run, "is_current_run")
			return run
		}()),
		"bucket mismatch":       runPage("order-42", nil, runEntry(1, "terminated", "running", true)),
		"page larger than size": runPage("order-42", nil, runEntry(1, "completed", "completed", false), runEntry(2, "completed", "completed", false), runEntry(3, "running", "running", true)),
	}
	for name, body := range responses {
		t.Run(name, func(t *testing.T) {
			ls := newListServer(t, func(int, *http.Request) (int, any) { return http.StatusOK, body })
			_, err := ls.client.ListRuns(t.Context(), "order-42", client.RunListOptions{PageSize: 2})
			requireCode(t, err, "invalid_run_list", 0)
		})
	}

	ls := newListServer(t, func(call int, _ *http.Request) (int, any) {
		return http.StatusNotFound, map[string]any{"reason": "instance_not_found"}
	})
	_, err := ls.client.ListRuns(t.Context(), "order-missing", client.RunListOptions{})
	requireCode(t, err, "instance_not_found", http.StatusNotFound)
	for _, id := range []string{"", "order/42", strings.Repeat("o", 129)} {
		_, err := ls.client.ListRuns(t.Context(), id, client.RunListOptions{})
		requireCode(t, err, "invalid_execution_identity", 0)
	}
	for _, size := range []int{-1, 1025} {
		if _, err := ls.client.ListRuns(t.Context(), "order-42", client.RunListOptions{PageSize: size}); err == nil {
			t.Errorf("runs accepted page size %d", size)
		}
	}
	if _, err := (*client.Client)(nil).ListRuns(t.Context(), "order-42", client.RunListOptions{}); err == nil {
		t.Error("runs accepted a nil client")
	}
	if ls.calls() != 1 {
		t.Fatalf("invalid run lists sent %d requests, want only the unknown workflow", ls.calls())
	}
}

func TestRunsFollowsEveryPage(t *testing.T) {
	t.Parallel()

	ls := newListServer(t, func(call int, r *http.Request) (int, any) {
		switch r.URL.Query().Get("next_page_token") {
		case "":
			return http.StatusOK, runPage("order-42", "YXNjOjI=", runEntry(1, "completed", "completed", false), runEntry(2, "completed", "completed", false))
		case "YXNjOjI=":
			return http.StatusOK, runPage("order-42", nil, runEntry(3, "running", "running", true))
		}
		t.Errorf("unexpected runs page %v", r.URL.Query())
		return http.StatusBadRequest, map[string]any{"reason": "invalid_page_token"}
	})
	var numbers []int
	for run, err := range ls.client.Runs(t.Context(), "order-42", client.RunListOptions{PageSize: 2}) {
		if err != nil {
			t.Fatal(err)
		}
		numbers = append(numbers, run.RunNumber)
	}
	if !reflect.DeepEqual(numbers, []int{1, 2, 3}) || ls.calls() != 2 {
		t.Fatalf("runs = %v after %d requests", numbers, ls.calls())
	}
	for _, err := range ls.client.Runs(t.Context(), "order/42", client.RunListOptions{}) {
		requireCode(t, err, "invalid_execution_identity", 0)
	}
}
