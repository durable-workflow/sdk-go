package worker_test

import (
	"context"
	"errors"
	"runtime"
	"slices"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/worker"
	"go.durable-workflow.com/sdk/workflow"
)

type (
	largeRow struct {
		ID    int
		Name  string
		Tags  []string
		Score float64
	}
	largeRows struct{ Rows []largeRow }
)

const largeRowCount = 1_500

// largeValue takes many times the memory of its payload once it is decoded.
func largeValue() largeRows {
	rows := make([]largeRow, largeRowCount)
	for id := range rows {
		rows[id] = largeRow{ID: id, Name: "customer", Tags: []string{"a", "b"}, Score: 0.5}
	}
	return largeRows{rows}
}

// Each run records 20 large values. A replay that decodes them all before the
// workflow starts runs out of memory with larger ones (#647). Here it may hold a
// few copies of the history, before the workflow's first step and after its
// last one.
func TestAReplayHoldsLargeValuesEncoded(t *testing.T) {
	const values = 20
	var (
		flow     = dw.Workflow[number, int]("test.large")
		large    = dw.Activity[number, largeRows]("test.large-activity")
		child    = dw.Workflow[number, largeRows]("test.large-child")
		incoming = dw.Signal[largeRows]("large")
	)
	each := func(read func(workflow.Context) (largeRows, error)) func(workflow.Context) (int, error) {
		return func(ctx workflow.Context) (int, error) {
			sum := 0
			for range values {
				value, err := read(ctx)
				if err != nil {
					return 0, err
				}
				sum += len(value.Rows)
			}
			return sum, nil
		}
	}
	activity := func(ctx workflow.Context) (largeRows, error) { return workflow.CallActivity(ctx, large, number{}) }
	for name, body := range map[string]func(workflow.Context) (int, error){
		"activities": each(activity),
		"local activities": each(func(ctx workflow.Context) (largeRows, error) {
			return workflow.CallLocalActivity(ctx, large, number{})
		}),
		"children": each(func(ctx workflow.Context) (largeRows, error) {
			return workflow.CallChildWorkflow(ctx, child, number{})
		}),
		"side effects": each(func(ctx workflow.Context) (largeRows, error) {
			if err := workflow.Sleep(ctx, time.Second); err != nil {
				return largeRows{}, err
			}
			return workflow.SideEffect(ctx, func() (largeRows, error) { return largeValue(), nil })
		}),
		"signals": each(func(ctx workflow.Context) (largeRows, error) { return workflow.AwaitSignal(ctx, incoming) }),
		"group": func(ctx workflow.Context) (int, error) {
			_, err := workflow.Parallel(ctx, slices.Repeat([]func(workflow.Context) (largeRows, error){activity}, values)...)
			return largeRowCount * values, err
		},
	} {
		t.Run(name, func(t *testing.T) {
			var most uint64
			measure := func() {
				var now runtime.MemStats
				// The second collection empties the pools.
				runtime.GC()
				runtime.GC()
				runtime.ReadMemStats(&now)
				most = max(most, now.HeapAlloc)
			}
			registry := &worker.Registry{}
			if err := errors.Join(
				worker.RegisterWorkflow(registry, flow, func(ctx workflow.Context, _ number) (int, error) {
					measure()
					sum, err := body(ctx)
					measure()
					return sum, err
				}),
				worker.RegisterActivity(registry, large, func(context.Context, number) (largeRows, error) { return largeValue(), nil }),
				worker.RegisterSignal(registry, flow, incoming, nil),
			); err != nil {
				t.Fatal(err)
			}
			options := []worker.InProcessOption{
				worker.InProcessChild(child, func(context.Context, number) (largeRows, error) { return largeValue(), nil }),
			}
			for range values {
				if name == "signals" {
					options = append(options, worker.InProcessSignal(incoming, largeValue(), 0))
				}
			}
			run, err := worker.RunWorkflowInProcess(t.Context(), registry, flow, number{}, time.Now(), options...)
			if err != nil || run.Result != largeRowCount*values {
				t.Fatalf("the run returned %d, %v", run.Result, err)
			}

			most = 0
			measure()
			before := most
			most = 0
			if err := worker.ReplayExport(t.Context(), registry, run.History); err != nil {
				t.Fatal(err)
			}
			held, history := int(most)-int(before), len(run.History)
			runtime.KeepAlive(run)
			t.Logf("the replay held %d bytes at most, with %d bytes of history", held, history)
			if held > 4*history {
				t.Fatalf("the replay held %d bytes, %d times its history of %d bytes", held, held/history, history)
			}
		})
	}
}
