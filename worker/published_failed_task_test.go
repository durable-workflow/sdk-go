package worker_test

import (
	"context"
	"crypto/rand"
	"errors"
	"log/slog"
	"math"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/client"
	"go.durable-workflow.com/sdk/worker"
	"go.durable-workflow.com/sdk/workflow"
)

// A task that fails comes again. The local activities that ran in it don't
// (durable-workflow/.github#1052).
func TestPublishedServerRunsNoLocalActivityAgainAfterAFailedTask(t *testing.T) {
	endpoint, token := os.Getenv("DW_TEST_SERVER_URL"), os.Getenv("DW_TEST_SERVER_TOKEN")
	if endpoint == "" {
		t.Skip("set DW_TEST_SERVER_URL and DW_TEST_SERVER_TOKEN to run against a published Server image")
	}
	type amount struct{ Value float64 }
	pay := dw.Activity[amount, int]("pay")
	for name, fault := range map[string]func(workflow.Context) error{
		"panic": func(workflow.Context) error { panic("a mistake in the workflow") },
		"an argument that no payload can hold": func(ctx workflow.Context) error {
			_, err := workflow.CallActivity(ctx, pay, amount{math.NaN()})
			return err
		},
		"an undeclared signal": func(ctx workflow.Context) error {
			_, _ = workflow.AwaitSignal(ctx, dw.Signal[word]("release"))
			return nil
		},
		"a result that no payload can hold": nil,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
			defer cancel()
			sdk, err := client.New(client.Config{Endpoint: endpoint, Token: token})
			if err != nil {
				t.Fatal(err)
			}
			queue := "failed-" + strings.ToLower(rand.Text())
			flow, charge := dw.Workflow[number, amount](queue), dw.Activity[number, int]("charge")
			var charged atomic.Int32
			var registry worker.Registry
			err = worker.RegisterWorkflow(&registry, flow, func(ctx workflow.Context, _ number) (amount, error) {
				for range 2 {
					if _, err := workflow.CallLocalActivity(ctx, charge, number{1}); err != nil {
						return amount{}, err
					}
				}
				if fault == nil {
					return amount{math.NaN()}, nil
				}
				return amount{}, fault(ctx)
			})
			err = errors.Join(err, worker.RegisterActivity(&registry, charge, func(context.Context, number) (int, error) { return int(charged.Add(1)), nil }))
			if err != nil {
				t.Fatal(err)
			}
			var logged lockedBuffer
			running := worker.New(&registry, worker.Config{Endpoint: endpoint, Token: token, TaskQueue: queue, WorkerID: queue, Logger: slog.New(slog.NewTextHandler(&logged, nil))})
			workerCtx, stop := context.WithCancel(context.Background())
			stopped := make(chan struct{})
			go func() { defer close(stopped); _ = running.Run(workerCtx) }()
			defer func() { stop(); <-stopped }()
			for ; ctx.Err() == nil; time.Sleep(50 * time.Millisecond) {
				if _, err := sdk.DescribeWorker(ctx, queue); err == nil {
					break
				}
			}
			run, err := client.Start(ctx, sdk, flow, client.StartOptions{WorkflowID: queue, TaskQueue: queue}, number{1})
			if err != nil {
				t.Fatal(err)
			}
			time.Sleep(10 * time.Second)
			if open, err := run.Describe(ctx); err != nil || open.ClosedReason != "" {
				t.Fatalf("the run ended over a mistake in its code: %+v, %v", open, err)
			}
			if charged.Load() != 2 {
				t.Fatalf("two local activities ran %d times\n%s", charged.Load(), logged.String())
			}
		})
	}
}

// What the task answered and read behind its last local activity isn't
// recorded with it, so nothing of that may count (durable-workflow/.github#1052).
func TestPublishedServerKeepsWhatAFailedTaskAnsweredAndRead(t *testing.T) {
	endpoint, token := os.Getenv("DW_TEST_SERVER_URL"), os.Getenv("DW_TEST_SERVER_TOKEN")
	if endpoint == "" {
		t.Skip("set DW_TEST_SERVER_URL and DW_TEST_SERVER_TOKEN to run against a published Server image")
	}
	for _, form := range []string{"update", "messages", "messages, then a new run"} {
		t.Run(form, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
			defer cancel()
			sdk, err := client.New(client.Config{Endpoint: endpoint, Token: token})
			if err != nil {
				t.Fatal(err)
			}
			queue := "answered-" + strings.ToLower(rand.Text())
			flow, charge, ship := dw.Workflow[number, string](queue), dw.Activity[number, int]("charge"), dw.Activity[number, int]("ship")
			ask, inbox := dw.Update[number, int]("ask"), dw.MessageStream[word]("inbox")
			var charged, shipped atomic.Int32
			var corrected atomic.Bool
			asked := map[string]bool{}
			var guard sync.Mutex
			var registry worker.Registry
			receive := func(ctx workflow.Context) (string, error) {
				messages, err := workflow.ReceiveMessages(ctx, inbox, 1)
				if err != nil {
					return "", err
				}
				return messages[0].Input.Text, nil
			}
			err = worker.RegisterWorkflow(&registry, flow, func(ctx workflow.Context, run number) (string, error) {
				if run.N == 2 {
					return receive(ctx)
				}
				id := ctx.RunID()
				guard.Lock()
				asked[id] = false
				guard.Unlock()
				if err := workflow.Sleep(ctx, 3*time.Second); err != nil {
					return "", err
				}
				var first, second string
				var err error
				if form != "update" {
					if first, err = receive(ctx); err != nil {
						return "", err
					}
				}
				if _, err := workflow.CallLocalActivity(ctx, charge, number{1}); err != nil {
					return "", err
				}
				if form == "messages, then a new run" && corrected.Load() {
					return "", workflow.ContinueAsNew(ctx, number{2})
				}
				if form != "update" {
					if second, err = receive(ctx); err != nil {
						return "", err
					}
				}
				if !corrected.Load() {
					panic("a mistake in the workflow")
				}
				guard.Lock()
				was := asked[id]
				guard.Unlock()
				if was {
					if _, err := workflow.CallActivity(ctx, ship, number{1}); err != nil {
						return "", err
					}
				}
				return first + second, nil
			})
			err = errors.Join(err,
				worker.RegisterUpdate(&registry, flow, ask, func(ctx workflow.Context, value number) (int, error) {
					guard.Lock()
					defer guard.Unlock()
					asked[ctx.RunID()] = true
					return value.N, nil
				}),
				worker.RegisterActivity(&registry, charge, func(context.Context, number) (int, error) { return int(charged.Add(1)), nil }),
				worker.RegisterActivity(&registry, ship, func(context.Context, number) (int, error) { return int(shipped.Add(1)), nil }))
			if err != nil {
				t.Fatal(err)
			}
			var logged lockedBuffer
			serve := func() (stop func()) {
				id := queue + "-" + strings.ToLower(rand.Text())
				running := worker.New(&registry, worker.Config{Endpoint: endpoint, Token: token, TaskQueue: queue, WorkerID: id, Logger: slog.New(slog.NewTextHandler(&logged, nil))})
				workerCtx, cancel := context.WithCancel(context.Background())
				stopped := make(chan struct{})
				go func() { defer close(stopped); _ = running.Run(workerCtx) }()
				for ; ctx.Err() == nil; time.Sleep(50 * time.Millisecond) {
					if _, err := sdk.DescribeWorker(ctx, id); err == nil {
						break
					}
				}
				return func() { cancel(); <-stopped }
			}
			stop := serve()
			run, err := client.Start(ctx, sdk, flow, client.StartOptions{WorkflowID: queue, TaskQueue: queue}, number{1})
			if err != nil {
				t.Fatal(err)
			}
			time.Sleep(time.Second)
			stop()
			// All of it comes with the task that the timer begins.
			var answer *client.UpdateHandle[int]
			if form == "update" {
				answer, err = client.StartUpdate(ctx, run, ask, number{5}, client.UpdateOptions{})
			} else {
				for _, text := range []string{"one ", "two"} {
					_, failed := client.AppendMessage(ctx, run, inbox, strings.TrimSpace(text), word{text})
					err = errors.Join(err, failed)
				}
			}
			if err != nil {
				t.Fatal(err)
			}
			time.Sleep(3 * time.Second)
			stop = serve()
			defer func() { stop() }()
			time.Sleep(4 * time.Second)
			corrected.Store(true)
			result, err := run.Result(ctx)
			if form == "messages, then a new run" {
				next, failed := client.SelectWorkflow[string](ctx, sdk, queue)
				if failed != nil {
					t.Fatal(failed)
				}
				waiting, end := context.WithTimeout(ctx, 10*time.Second)
				defer end()
				result, err = next.Result(waiting)
			}
			want := map[string]string{"update": "", "messages": "one two", "messages, then a new run": "two"}[form]
			if err != nil || result != want || charged.Load() != 1 {
				t.Errorf("result %q, %v; charged %d times", result, err, charged.Load())
			}
			var kinds []string
			answers := 0
			for event, err := range run.HistoryEvents(ctx, client.HistoryOptions{}) {
				if err != nil {
					t.Fatal(err)
				}
				kinds = append(kinds, event.EventType)
				if event.EventType == "UpdateCompleted" {
					answers++
				}
			}
			if form == "update" {
				if value, err := answer.Result(ctx); err != nil || value != 5 || answers != 1 || shipped.Load() != 1 {
					t.Errorf("answer %v, %v, given %d times; shipped %d times", value, err, answers, shipped.Load())
				}
			}
			t.Log(kinds)
			if t.Failed() {
				t.Log(logged.String())
			}
		})
	}
}
