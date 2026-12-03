package otel

import (
	"context"
	"math"
	"slices"
	"testing"

	"github.com/durable-workflow/sdk-go/metrics"
	"go.opentelemetry.io/otel/metric"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

func TestRecorderCollectsTheSharedInstruments(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() {
		if err := provider.Shutdown(context.Background()); err != nil {
			t.Error(err)
		}
	})
	recorder, err := NewRecorder(provider.Meter("fixture"))
	if err != nil {
		t.Fatal(err)
	}
	counters := map[string][]metrics.Tag{
		metrics.ClientRequests: {
			{Key: "method", Value: "GET"},
			{Key: "route", Value: "/cluster/info"},
			{Key: "plane", Value: "control"},
			{Key: "status_code", Value: "200"},
			{Key: "outcome", Value: "ok"},
		},
		metrics.WorkerPolls: {
			{Key: "task_kind", Value: "workflow"}, {Key: "task_queue", Value: "jobs"}, {Key: "outcome", Value: "task"},
		},
		metrics.WorkerTasks: {
			{Key: "task_kind", Value: "workflow"}, {Key: "task_queue", Value: "jobs"}, {Key: "outcome", Value: "completed"},
		},
	}
	histograms := map[string][]metrics.Tag{
		metrics.ClientRequestDurationSeconds: counters[metrics.ClientRequests],
		metrics.WorkerPollDurationSeconds:    counters[metrics.WorkerPolls],
		metrics.WorkerTaskDurationSeconds:    counters[metrics.WorkerTasks],
		metrics.WorkerTaskScheduleToStartSeconds: {
			{Key: "task_kind", Value: "workflow"}, {Key: "task_queue", Value: "jobs"},
		},
	}
	for name, tags := range counters {
		recorder.Increment(t.Context(), name, 2, tags...)
		recorder.Increment(t.Context(), name, -1, tags...)
	}
	for name, tags := range histograms {
		recorder.Record(t.Context(), name, 0, tags...)
		recorder.Record(t.Context(), name, 0.25, tags...)
		recorder.Record(t.Context(), name, 180, tags...)
		recorder.Record(t.Context(), name, -1, tags...)
		recorder.Record(t.Context(), name, math.Inf(1), tags...)
		recorder.Record(t.Context(), name, math.NaN(), tags...)
	}
	recorder.Increment(t.Context(), "unknown", 1)
	recorder.Record(t.Context(), "unknown", 1)

	var result metricdata.ResourceMetrics
	if err := reader.Collect(t.Context(), &result); err != nil {
		t.Fatal(err)
	}
	count := 0
	for _, scope := range result.ScopeMetrics {
		for _, sample := range scope.Metrics {
			count++
			switch data := sample.Data.(type) {
			case metricdata.Sum[int64]:
				tags, expected := counters[sample.Name]
				wantAttributes := attributes(tags)
				if !expected || !data.IsMonotonic || sample.Unit != "1" || len(data.DataPoints) != 1 ||
					data.DataPoints[0].Value != 2 || !data.DataPoints[0].Attributes.Equals(&wantAttributes) {
					t.Errorf("invalid monotonic counter %s", sample.Name)
				}
			case metricdata.Histogram[float64]:
				tags, expected := histograms[sample.Name]
				wantAttributes := attributes(tags)
				if !expected || sample.Unit != "s" || len(data.DataPoints) != 1 ||
					data.DataPoints[0].Count != 3 || data.DataPoints[0].Sum != 180.25 ||
					!data.DataPoints[0].Attributes.Equals(&wantAttributes) {
					t.Errorf("invalid seconds histogram %s", sample.Name)
					continue
				}
				point := data.DataPoints[0]
				wantBounds := []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 120, 300, 600}
				wantCounts := []uint64{1, 0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0}
				if !slices.Equal(point.Bounds, wantBounds) || !slices.Equal(point.BucketCounts, wantCounts) {
					t.Errorf("histogram %s recorded counts %v with boundaries %v", sample.Name, point.BucketCounts, point.Bounds)
				}
			default:
				t.Errorf("unexpected data %T for %s", data, sample.Name)
			}
		}
	}
	if count != len(counters)+len(histograms) {
		t.Fatalf("got %d instruments, want %d", count, len(counters)+len(histograms))
	}
}

func TestApplicationViewOverridesHistogramBoundaries(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	name := metrics.WorkerTaskDurationSeconds
	boundaries := []float64{0.015, 1}
	view := sdkmetric.NewView(sdkmetric.Instrument{Name: name}, sdkmetric.Stream{
		Aggregation: sdkmetric.AggregationExplicitBucketHistogram{Boundaries: boundaries},
	})
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader), sdkmetric.WithView(view))
	t.Cleanup(func() { _ = provider.Shutdown(context.Background()) })
	recorder, err := NewRecorder(provider.Meter("fixture"))
	if err != nil {
		t.Fatal(err)
	}
	recorder.Record(t.Context(), name, 0.01)
	recorder.Record(t.Context(), name, 0.02)
	var result metricdata.ResourceMetrics
	if err := reader.Collect(t.Context(), &result); err != nil {
		t.Fatal(err)
	}
	if len(result.ScopeMetrics) != 1 || len(result.ScopeMetrics[0].Metrics) != 1 {
		t.Fatalf("expected one observed instrument, got %+v", result.ScopeMetrics)
	}
	sample := result.ScopeMetrics[0].Metrics[0]
	histogram, ok := sample.Data.(metricdata.Histogram[float64])
	if !ok || sample.Name != name || len(histogram.DataPoints) != 1 {
		t.Fatalf("expected a histogram for %s, got %+v", name, sample)
	}
	point := histogram.DataPoints[0]
	if !slices.Equal(point.Bounds, boundaries) || !slices.Equal(point.BucketCounts, []uint64{1, 1, 0}) {
		t.Fatalf("application View did not set the histogram buckets: %+v", point)
	}
}

type observingMeter struct {
	metric.Meter
	contexts *[]context.Context
}

func (m observingMeter) Int64Counter(name string, options ...metric.Int64CounterOption) (metric.Int64Counter, error) {
	counter, err := m.Meter.Int64Counter(name, options...)
	if err != nil {
		return nil, err
	}
	return observingCounter{counter, m.contexts}, nil
}

func (m observingMeter) Float64Histogram(name string, options ...metric.Float64HistogramOption) (metric.Float64Histogram, error) {
	histogram, err := m.Meter.Float64Histogram(name, options...)
	if err != nil {
		return nil, err
	}
	return observingHistogram{histogram, m.contexts}, nil
}

type observingCounter struct {
	metric.Int64Counter
	contexts *[]context.Context
}

func (c observingCounter) Add(ctx context.Context, count int64, options ...metric.AddOption) {
	*c.contexts = append(*c.contexts, ctx)
	c.Int64Counter.Add(ctx, count, options...)
}

type observingHistogram struct {
	metric.Float64Histogram
	contexts *[]context.Context
}

func (h observingHistogram) Record(ctx context.Context, value float64, options ...metric.RecordOption) {
	*h.contexts = append(*h.contexts, ctx)
	h.Float64Histogram.Record(ctx, value, options...)
}

func TestRecorderPreservesTheObservationContext(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() { _ = provider.Shutdown(context.Background()) })
	var observed []context.Context
	recorder, err := NewRecorder(observingMeter{provider.Meter("fixture"), &observed})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	recorder.Increment(ctx, metrics.WorkerTasks, 1)
	recorder.Record(ctx, metrics.WorkerTaskDurationSeconds, 0.025)
	if len(observed) != 2 || observed[0] != ctx || observed[1] != ctx {
		t.Fatalf("observed contexts %v do not match the SDK observation context", observed)
	}
}
