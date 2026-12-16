package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	durableworkflow "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/workflow"
)

type recordingInterceptor struct {
	InterceptorBase
	name      string
	log       *[]string
	workflows []WorkflowTaskInfo
	attempts  []ActivityAttemptInfo
	skip      bool
	fail      error
}

type interceptorKey struct{}

func (i *recordingInterceptor) ExecuteWorkflowTask(ctx context.Context, info WorkflowTaskInfo, next func() error) error {
	i.workflows = append(i.workflows, info)
	*i.log = append(*i.log, i.name+" before")
	if i.skip {
		return nil
	}
	err := next()
	*i.log = append(*i.log, fmt.Sprintf("%s after %v", i.name, err))
	if i.fail != nil {
		return i.fail
	}
	return err
}

func (i *recordingInterceptor) ExecuteActivity(ctx context.Context, info ActivityAttemptInfo, next func(context.Context) error) error {
	i.attempts = append(i.attempts, info)
	*i.log = append(*i.log, i.name+" before")
	if i.skip {
		return nil
	}
	values, _ := ctx.Value(interceptorKey{}).([]string)
	err := next(context.WithValue(ctx, interceptorKey{}, append(slices.Clone(values), i.name)))
	*i.log = append(*i.log, fmt.Sprintf("%s after %v", i.name, err))
	if i.fail != nil {
		return i.fail
	}
	return nil // Keeping next's outcome: a nil return never hides a failure.
}

func TestInterceptorsRunOutermostFirst(t *testing.T) {
	var log []string
	chain := []Interceptor{
		&recordingInterceptor{name: "outer", log: &log},
		&recordingInterceptor{name: "inner", log: &log},
	}
	err := interceptedActivity(t.Context(), chain, ActivityAttemptInfo{}, func(ctx context.Context) error {
		log = append(log, fmt.Sprint("core ", ctx.Value(interceptorKey{})))
		return nil
	})
	want := []string{"outer before", "inner before", "core [outer inner]", "inner after <nil>", "outer after <nil>"}
	if err != nil || !slices.Equal(log, want) {
		t.Fatalf("log = %q, err = %v; want %q", log, err, want)
	}
}

func TestActivityInterceptorCannotHideOrInventAFailure(t *testing.T) {
	var log []string
	core := errors.New("callback failed")
	err := interceptedActivity(t.Context(), []Interceptor{&recordingInterceptor{name: "a", log: &log}}, ActivityAttemptInfo{},
		func(context.Context) error { return core })
	if !errors.Is(err, core) {
		t.Fatalf("a nil return hid the callback failure: %v", err)
	}
	replaced := errors.New("interceptor refused")
	err = interceptedActivity(t.Context(), []Interceptor{&recordingInterceptor{name: "a", log: &log, fail: replaced}}, ActivityAttemptInfo{},
		func(context.Context) error { return nil })
	if !errors.Is(err, replaced) {
		t.Fatalf("an interceptor error after success = %v, want the interceptor's", err)
	}
	ran := false
	err = interceptedActivity(t.Context(), []Interceptor{&recordingInterceptor{name: "a", log: &log, skip: true}}, ActivityAttemptInfo{},
		func(context.Context) error { ran = true; return nil })
	if ran || !errors.Is(err, ErrInterceptorSkippedNext) {
		t.Fatalf("skipped next: ran=%t err=%v", ran, err)
	}
}

func TestWorkflowTaskInterceptorCannotChangeTheOutcome(t *testing.T) {
	var log []string
	core := errors.New("replay drift")
	err := interceptedWorkflowTask(t.Context(), []Interceptor{&recordingInterceptor{name: "a", log: &log, fail: errors.New("ignored")}},
		WorkflowTaskInfo{}, func() error { return core })
	if err != core {
		t.Fatalf("core failure = %v, want the core's own error", err)
	}
	refused := errors.New("interceptor refused")
	err = interceptedWorkflowTask(t.Context(), []Interceptor{&recordingInterceptor{name: "a", log: &log, fail: refused}},
		WorkflowTaskInfo{}, func() error { return nil })
	if !errors.Is(err, refused) {
		t.Fatalf("interceptor failure after success = %v", err)
	}
	ran := false
	err = interceptedWorkflowTask(t.Context(), []Interceptor{&recordingInterceptor{name: "a", log: &log, skip: true}},
		WorkflowTaskInfo{}, func() error { ran = true; return nil })
	if ran || !errors.Is(err, ErrInterceptorSkippedNext) {
		t.Fatalf("skipped next: ran=%t err=%v", ran, err)
	}
	err = interceptedWorkflowTask(t.Context(), []Interceptor{panicInterceptor{}}, WorkflowTaskInfo{}, func() error { return nil })
	if err == nil || !strings.Contains(err.Error(), "worker interceptor panicked: boom") {
		t.Fatalf("interceptor panic = %v", err)
	}
}

type panicInterceptor struct{ InterceptorBase }

func (panicInterceptor) ExecuteWorkflowTask(context.Context, WorkflowTaskInfo, func() error) error {
	panic("boom")
}

func TestActivityInterceptorsWrapTheCallback(t *testing.T) {
	for _, test := range []struct {
		name     string
		callback func(context.Context, input) (string, error)
		wantPath string
		wantErr  string
	}{
		{name: "completed", wantPath: "complete", callback: func(ctx context.Context, in input) (string, error) {
			if got := fmt.Sprint(ctx.Value(interceptorKey{})); got != "[outer inner]" {
				return "", fmt.Errorf("callback context = %s", got)
			}
			if _, ok := ActivityInfoFromContext(ctx); !ok {
				return "", errors.New("the callback lost its activity info")
			}
			return in.Value, nil
		}},
		{name: "panicked", wantPath: "fail", wantErr: "GoActivityPanic", callback: func(context.Context, input) (string, error) {
			panic("activity exploded")
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			var reported string
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				switch req.URL.Path {
				case "/api/cluster/info":
					_, _ = io.WriteString(w, `{"worker_protocol":{"version":"1.20","server_capabilities":{"worker_deregistration_fencing":{"supported":true}}}}`)
				case "/api/worker/register":
					_, _ = io.WriteString(w, `{"registered":true,"worker_id":"owner","task_queue":"queue","namespace":"default","runtime":"go","registration_token":"`+fixtureFence+`"}`)
				case "/api/worker/activity-tasks/poll":
					claim := activityClaimFixture(t, time.Now().Add(time.Minute))
					claim["run_id"], claim["activity_execution_id"], claim["attempt_number"] = "fixture-run", "execution-1", 2
					claim["workflow_type"] = "example.flow"
					_ = json.NewEncoder(w).Encode(map[string]any{"task": claim})
				case "/api/worker/activity-tasks/task-1/complete", "/api/worker/activity-tasks/task-1/fail":
					body, _ := io.ReadAll(req.Body)
					action := req.URL.Path[strings.LastIndex(req.URL.Path, "/")+1:]
					reported = action + " " + string(body)
					outcome := map[string]string{"complete": "completed", "fail": "failed"}[action]
					_, _ = io.WriteString(w, `{"task_id":"task-1","activity_attempt_id":"attempt-1","outcome":"`+outcome+`","recorded":true}`)
				default:
					t.Errorf("unexpected activity request %s", req.URL.Path)
					w.WriteHeader(http.StatusNotFound)
				}
			}))
			defer server.Close()
			var log []string
			outer := &recordingInterceptor{name: "outer", log: &log}
			inner := &recordingInterceptor{name: "inner", log: &log}
			registry := &Registry{}
			if err := RegisterActivity(registry, durableworkflow.Activity[input, string]("example.echo"), test.callback); err != nil {
				t.Fatal(err)
			}
			registration, err := Register(t.Context(), registry, Config{
				Endpoint: server.URL, WorkerID: "owner", TaskQueue: "queue", Interceptors: []Interceptor{outer, inner},
			})
			if err != nil {
				t.Fatal(err)
			}
			if worked, err := registration.RunOneActivity(t.Context()); !worked || err != nil {
				t.Fatalf("activity worked=%t, err=%v", worked, err)
			}
			if !strings.HasPrefix(reported, test.wantPath+" ") || !strings.Contains(reported, test.wantErr) {
				t.Fatalf("reported %q, want %s containing %q", reported, test.wantPath, test.wantErr)
			}
			want := ActivityAttemptInfo{
				ActivityInfo: ActivityInfo{TaskID: "task-1", ExecutionID: "execution-1", AttemptID: "attempt-1",
					AttemptNumber: 2, RunID: "fixture-run", WorkerID: "owner"},
				Namespace: registration.http.Namespace(), TaskQueue: "queue", ActivityType: "example.echo",
				WorkflowType: "example.flow",
			}
			if len(outer.attempts) != 1 || outer.attempts[0] != want || len(inner.attempts) != 1 {
				t.Fatalf("attempt info = %+v, want %+v", outer.attempts, want)
			}
			if test.wantErr != "" && !strings.Contains(log[len(log)-1], "activity exploded") {
				t.Fatalf("the outer interceptor did not see the panic as a failure: %q", log)
			}
		})
	}
}

func TestWorkflowTaskInterceptorFailureRecordsNothing(t *testing.T) {
	for _, test := range []struct {
		name     string
		fail     error
		wantPath string
	}{
		{name: "passes through", wantPath: "/complete"},
		{name: "fails after the core", fail: errors.New("span exporter refused"), wantPath: "/fail"},
	} {
		t.Run(test.name, func(t *testing.T) {
			claim := newWorkflowClaimFixture(t)
			var reported string
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
				switch request.URL.Path {
				case "/api/cluster/info":
					_, _ = io.WriteString(w, `{"worker_protocol":{"version":"1.20","server_capabilities":{"worker_deregistration_fencing":{"supported":true}}}}`)
				case "/api/worker/register":
					_, _ = io.WriteString(w, `{"registered":true,"worker_id":"owner","task_queue":"queue","namespace":"default","runtime":"go","registration_token":"`+fixtureFence+`"}`)
				case workflowTaskPath + "/poll":
					writeWorkflowClaimFixture(w, claim)
				case workflowFixturePath + "/complete":
					reported = "/complete"
					_, _ = io.WriteString(w, `{"task_id":"task-1","run_id":"run-1","workflow_task_attempt":2,"recorded":true,"outcome":"completed"}`)
				case workflowFixturePath + "/fail":
					reported = "/fail"
					_, _ = io.WriteString(w, `{"task_id":"task-1","run_id":"run-1","workflow_task_attempt":2,"recorded":true,"outcome":"failed"}`)
				default:
					t.Errorf("unknown test route %s", request.URL.Path)
					w.WriteHeader(http.StatusNotFound)
				}
			}))
			defer server.Close()
			var registry Registry
			ref := durableworkflow.Workflow[durableworkflow.Unit, string](claim.Type)
			if err := RegisterWorkflow(&registry, ref, func(workflow.Context, durableworkflow.Unit) (string, error) {
				return "recorded", nil
			}); err != nil {
				t.Fatal(err)
			}
			var log []string
			interceptor := &recordingInterceptor{name: "a", log: &log, fail: test.fail}
			worker, err := Register(t.Context(), &registry, Config{
				Endpoint: server.URL, WorkerID: "owner", TaskQueue: "queue", Interceptors: []Interceptor{interceptor},
			})
			if err != nil {
				t.Fatal(err)
			}
			worked, err := worker.RunOneWorkflow(t.Context())
			if !worked || (test.fail == nil) != (err == nil) {
				t.Fatalf("worked=%t err=%v", worked, err)
			}
			if reported != test.wantPath {
				t.Fatalf("reported %q, want %q", reported, test.wantPath)
			}
			want := WorkflowTaskInfo{Namespace: worker.http.Namespace(), TaskQueue: "queue", WorkerID: "owner",
				TaskID: claim.TaskID, RunID: claim.RunID, WorkflowType: claim.Type, Attempt: claim.Attempt}
			if len(interceptor.workflows) != 1 || interceptor.workflows[0] != want {
				t.Fatalf("workflow task info = %+v, want %+v", interceptor.workflows, want)
			}
		})
	}
}
