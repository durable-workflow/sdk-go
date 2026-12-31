package transport

import (
	"context"
	"errors"
	"io"
	"net/http"
	"reflect"
	"slices"
	"strings"
	"testing"

	"go.durable-workflow.com/sdk/metrics"
)

func TestMetricRouteTemplatesContainNoRequestValues(t *testing.T) {
	// Keep SDK request paths and contract labels literal so a production
	// change to either spelling cannot change the expected result here.
	routes := []struct{ path, template string }{
		{"/api/cluster/info", "/cluster/info"},
		{"/api/external-payloads/v1/reference-alpha", "/external-payloads/v1/{reference_id}"},
		{"/api/namespaces", "/namespaces"},
		{"/api/namespaces/team-alpha", "/namespaces/{name}"},
		{"/api/namespaces/team-alpha/external-storage", "/namespaces/{name}/external-storage"},
		{"/api/workflows", "/workflows"},
		{"/api/workflows/order-alpha/runs", "/workflows/{workflow_id}/runs"},
		{"/api/workflows/order-alpha/runs/run-alpha", "/workflows/{workflow_id}/runs/{run_id}"},
		{"/api/workflows/order-alpha/runs/run-alpha/history", "/workflows/{workflow_id}/runs/{run_id}/history"},
		{"/api/workflows/order-alpha/runs/run-alpha/signal/approval-alpha", "/workflows/{workflow_id}/runs/{run_id}/signal/{name}"},
		{"/api/workflows/order-alpha/runs/run-alpha/query/status-alpha", "/workflows/{workflow_id}/runs/{run_id}/query/{name}"},
		{"/api/workflows/order-alpha/runs/run-alpha/update/confirm-alpha", "/workflows/{workflow_id}/runs/{run_id}/update/{name}"},
		{"/api/workflows/order-alpha/runs/run-alpha/cancel", "/workflows/{workflow_id}/runs/{run_id}/cancel"},
		{"/api/workflows/order-alpha/updates/update-alpha", "/workflows/{workflow_id}/updates/{update_id}"},
		{"/api/worker/register", "/worker/register"},
		{"/api/worker/heartbeat", "/worker/heartbeat"},
		{"/api/worker/registrations/worker-alpha/deregister", "/worker/registrations/{worker_id}/deregister"},
		{"/api/worker/workflow-tasks/poll", "/worker/workflow-tasks/poll"},
		{"/api/worker/workflow-tasks/task-alpha/history", "/worker/workflow-tasks/{task_id}/history"},
		{"/api/worker/workflow-tasks/task-alpha/complete", "/worker/workflow-tasks/{task_id}/complete"},
		{"/api/worker/workflow-tasks/task-alpha/fail", "/worker/workflow-tasks/{task_id}/fail"},
		{"/api/worker/query-tasks/poll", "/worker/query-tasks/poll"},
		{"/api/worker/query-tasks/task-alpha/complete", "/worker/query-tasks/{task_id}/complete"},
		{"/api/worker/query-tasks/task-alpha/fail", "/worker/query-tasks/{task_id}/fail"},
		{"/api/worker/query-tasks/task-alpha/history", "/worker/query-tasks/{task_id}/history"},
		{"/api/worker/update-validation-tasks/poll", "/worker/update-validation-tasks/poll"},
		{"/api/worker/update-validation-tasks/task-alpha/history", "/worker/update-validation-tasks/{task_id}/history"},
		{"/api/worker/update-validation-tasks/task-alpha/approve", "/worker/update-validation-tasks/{task_id}/approve"},
		{"/api/worker/update-validation-tasks/task-alpha/reject", "/worker/update-validation-tasks/{task_id}/reject"},
		{"/api/worker/activity-tasks/poll", "/worker/activity-tasks/poll"},
		{"/api/worker/activity-tasks/task-alpha/complete", "/worker/activity-tasks/{task_id}/complete"},
		{"/api/worker/activity-tasks/task-alpha/fail", "/worker/activity-tasks/{task_id}/fail"},
		{"/api/worker/activity-tasks/task-alpha/status", "/worker/activity-tasks/{task_id}/status"},
		{"/api/worker/activity-tasks/task-alpha/acknowledge-cancellation", "/worker/activity-tasks/{task_id}/acknowledge-cancellation"},
		{"/api/worker/activity-tasks/task-alpha/heartbeat", "/worker/activity-tasks/{task_id}/heartbeat"},
		{"/api/worker/activity-tasks/task-alpha/renew-lease", "/worker/activity-tasks/{task_id}/renew-lease"},
	}
	wantTemplates := make([]string, 0, len(routes))
	for _, route := range routes {
		wantTemplates = append(wantTemplates, route.template)
		t.Run(route.template, func(t *testing.T) {
			escapedPath := strings.ReplaceAll(route.path, "-alpha", "-beta%2Fpartner")
			for _, base := range []string{route.path, escapedPath} {
				for _, suffix := range []string{"", "?next=fixture-query-secret", "#fixture-fragment-secret", "?next=fixture-query-secret#fragment"} {
					if got := metricRoute(base + suffix); got != route.template {
						t.Errorf("route with a variable identifier or suffix = %q, want %q", got, route.template)
					}
				}
			}
		})
	}
	slices.Sort(wantTemplates)
	gotTemplates := slices.Clone(metricRoutes)
	slices.Sort(gotTemplates)
	if !slices.Equal(gotTemplates, wantTemplates) {
		t.Errorf("metric route inventory = %q, want %q", gotTemplates, wantTemplates)
	}
	for _, path := range []string{
		"/api/workflows//runs/run-1", "/api/workflows/order/runs//query/inspect",
		"/api/worker/workflow-tasks//history", "/api/worker/registrations//deregister",
		"/api/schedules/schedule-1", "/api/workflows/order/runs/run-1/history/export",
		"/api/workflows/order/cancel", "/api/worker/activity-tasks/task-1/renew",
		"/api/workflows/private-operation", "/api/worker/activity-tasks/task-1/unknown",
	} {
		if got := metricRoute(path); got != "unknown" {
			t.Errorf("unknown path %q produced route %q", path, got)
		}
	}
}

type requestObservation struct {
	name  string
	value float64
	tags  []metrics.Tag
}

type requestRecorder struct{ observations []requestObservation }

func (r *requestRecorder) Increment(ctx context.Context, name string, count int64, tags ...metrics.Tag) {
	r.Record(ctx, name, float64(count), tags...)
}

func (r *requestRecorder) Record(_ context.Context, name string, value float64, tags ...metrics.Tag) {
	r.observations = append(r.observations, requestObservation{name, value, tags})
}

func TestRequestMetricsClassifyOutcomesWithBoundedLabels(t *testing.T) {
	for _, tc := range []struct {
		name    string
		code    int
		cause   error
		outcome string
		status  string
	}{
		{name: "success", code: http.StatusOK, outcome: "ok", status: "200"},
		{name: "refusal", code: http.StatusConflict, outcome: "http_error", status: "409"},
		{name: "transport failure", cause: errors.New("fixture local error"), outcome: "request_failed", status: "none"},
		{name: "canceled", cause: context.Canceled, outcome: "canceled", status: "none"},
		{name: "deadline", cause: context.DeadlineExceeded, outcome: "deadline_exceeded", status: "none"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			recorder := &requestRecorder{}
			sdk, err := New(Config{
				Endpoint: "https://fixture.invalid", Metrics: recorder,
				HTTPClient: &http.Client{Transport: roundTrip(func(*http.Request) (*http.Response, error) {
					if tc.cause != nil {
						return nil, tc.cause
					}
					body := io.NopCloser(strings.NewReader(`{"reason":"fixture-server-specific-reason"}`))
					return &http.Response{StatusCode: tc.code, Body: body}, nil
				})},
			})
			if err != nil {
				t.Fatal(err)
			}
			var output map[string]string
			err = sdk.Request(t.Context(), "fixture request", http.MethodGet, "/api/workflows/fixture-run/runs/fixture-ref", "", "", nil, &output)
			if (tc.outcome == "ok") != (err == nil) {
				t.Fatalf("unexpected request outcome: %v", err)
			}
			observed := recorder.observations
			want := []metrics.Tag{
				{Key: "method", Value: "GET"}, {Key: "route", Value: "/workflows/{workflow_id}/runs/{run_id}"},
				{Key: "plane", Value: "control"}, {Key: "status_code", Value: tc.status}, {Key: "outcome", Value: tc.outcome},
			}
			if len(observed) != 2 || observed[0].name != metrics.ClientRequests || observed[0].value != 1 ||
				observed[1].name != metrics.ClientRequestDurationSeconds || observed[1].value < 0 ||
				!reflect.DeepEqual(observed[0].tags, want) || !reflect.DeepEqual(observed[1].tags, want) {
				t.Fatalf("request produced unexpected observations %+v", observed)
			}
		})
	}
}

func TestAbsentRecorderLeavesRequestUninstrumented(t *testing.T) {
	var requests int
	sdk, err := New(Config{
		Endpoint: "https://fixture.invalid",
		HTTPClient: &http.Client{Transport: roundTrip(func(*http.Request) (*http.Response, error) {
			requests++
			return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(`{}`))}, nil
		})},
	})
	if err != nil {
		t.Fatal(err)
	}
	var output map[string]string
	err = sdk.Request(t.Context(), "fixture request", http.MethodGet, "/api/cluster/info", "", "", nil, &output)
	if err != nil || requests != 1 || sdk.metrics != nil {
		t.Fatalf("nil recorder configuration changed the request: %d requests, error %v", requests, err)
	}
}
