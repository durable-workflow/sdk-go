package otel

import (
	"context"
	"errors"
	"testing"

	"go.durable-workflow.com/sdk/worker"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

const runParent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"

func tracing(t *testing.T) (*TracingInterceptor, *tracetest.SpanRecorder) {
	t.Helper()
	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	interceptor, err := NewTracingInterceptor(provider.Tracer("durable-workflow"))
	if err != nil {
		t.Fatal(err)
	}
	return interceptor, recorder
}

func spanAttributes(span sdktrace.ReadOnlySpan) map[attribute.Key]string {
	values := make(map[attribute.Key]string)
	for _, value := range span.Attributes() {
		values[value.Key] = value.Value.AsString()
	}
	return values
}

func TestWorkflowTaskSpanFollowsTheRunsTraceParent(t *testing.T) {
	interceptor, recorder := tracing(t)
	info := worker.WorkflowTaskInfo{Namespace: "default", TaskQueue: "orders", WorkerID: "worker-1",
		TaskID: "task-1", RunID: "run-1", WorkflowType: "order", Attempt: 2, TraceParent: runParent}
	if err := interceptor.ExecuteWorkflowTask(t.Context(), info, func() error { return nil }); err != nil {
		t.Fatal(err)
	}
	spans := recorder.Ended()
	if len(spans) != 1 || spans[0].Name() != WorkflowTaskSpan {
		t.Fatalf("spans = %v", spans)
	}
	span := spans[0]
	if span.Parent().TraceID().String() != runParent[3:35] || span.Parent().SpanID().String() != runParent[36:52] {
		t.Fatalf("parent = %v, want the run's trace parent", span.Parent())
	}
	want := map[attribute.Key]string{"namespace": "default", "worker_id": "worker-1", "task_queue": "orders",
		"workflow_run_id": "run-1", "task_id": "task-1", "workflow_type": "order", "workflow_task_attempt": "2"}
	if got := spanAttributes(span); len(got) != len(want) {
		t.Fatalf("attributes = %v, want %v", got, want)
	} else {
		for key, value := range want {
			if got[key] != value {
				t.Fatalf("attribute %s = %q, want %q", key, got[key], value)
			}
		}
	}
	if span.Status().Code == codes.Error {
		t.Fatal("a completed task reported an error status")
	}
}

func TestActivitySpanParentsTheCallbackAndRecordsAFailure(t *testing.T) {
	interceptor, recorder := tracing(t)
	// An ambient span, such as the worker's own polling, never parents durable work.
	ambient, poller := sdktrace.NewTracerProvider().Tracer("poller").Start(context.Background(), "poll")
	defer poller.End()
	info := worker.ActivityAttemptInfo{
		ActivityInfo: worker.ActivityInfo{TaskID: "task-1", ExecutionID: "execution-1", AttemptID: "attempt-1",
			AttemptNumber: 3, RunID: "run-1", WorkerID: "worker-1"},
		Namespace: "default", TaskQueue: "orders", ActivityType: "charge",
	}
	failed := errors.New("card declined: 4242-secret")
	var callback trace.SpanContext
	err := interceptor.ExecuteActivity(ambient, info, func(ctx context.Context) error {
		callback = trace.SpanContextFromContext(ctx)
		return failed
	})
	if !errors.Is(err, failed) {
		t.Fatalf("err = %v, want the callback's", err)
	}
	spans := recorder.Ended()
	if len(spans) != 1 || spans[0].Name() != ActivityAttemptSpan {
		t.Fatalf("spans = %v", spans)
	}
	span := spans[0]
	if span.Parent().IsValid() || span.SpanContext().TraceID() == poller.SpanContext().TraceID() {
		t.Fatal("the attempt span joined the ambient polling trace")
	}
	if callback.SpanID() != span.SpanContext().SpanID() {
		t.Fatal("the callback's context does not carry the attempt span")
	}
	got := spanAttributes(span)
	if got["activity_attempt_number"] != "3" || got["activity_id"] != "execution-1" || got["activity_type"] != "charge" ||
		got["error.type"] != "durable.execution.failed" {
		t.Fatalf("attributes = %v", got)
	}
	if _, ok := got["workflow_type"]; ok {
		t.Fatal("an empty identifier was recorded")
	}
	if span.Status().Code != codes.Error || span.Status().Description != "durable execution failed" {
		t.Fatalf("status = %+v; the error message must not be exported", span.Status())
	}
	for _, event := range span.Events() {
		t.Fatalf("unexpected span event %q", event.Name)
	}
}

func TestTracingRequiresATracer(t *testing.T) {
	if _, err := NewTracingInterceptor(nil); err == nil {
		t.Fatal("a nil tracer was accepted")
	}
}
