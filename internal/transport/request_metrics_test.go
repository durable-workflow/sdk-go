package transport

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/url"
	"reflect"
	"strings"
	"testing"

	"github.com/durable-workflow/sdk-go/metrics"
)

func TestMetricRouteTemplatesContainNoRequestValues(t *testing.T) {
	for _, template := range metricRoutes {
		t.Run(template, func(t *testing.T) {
			for _, id := range []string{"private-id-alpha", "private/id-beta"} {
				parts := strings.Split(template, "/")
				for i, part := range parts {
					if strings.HasPrefix(part, "{") {
						parts[i] = url.PathEscape(id)
					}
				}
				base := "/api" + strings.Join(parts, "/")
				for _, suffix := range []string{"", "?next=fixture-query-secret", "#fixture-fragment-secret", "?next=fixture-query-secret#fragment"} {
					if got := metricRoute(base + suffix); got != template {
						t.Errorf("route with a variable identifier or suffix = %q, want %q", got, template)
					}
				}
			}
		})
	}
	for _, path := range []string{
		"/api/workflows//runs/run-1", "/api/workflows/order/runs//query/inspect",
		"/api/worker/workflow-tasks//history", "/api/worker/registrations//deregister",
		"/api/schedules/schedule-1", "/api/workflows/order/runs/run-1/history/export",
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
