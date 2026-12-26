package worker_test

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/client"
	"go.durable-workflow.com/sdk/worker"
	"go.durable-workflow.com/sdk/workflow"
)

// afterRequest calls then once, right after the Server has answered a request to the route.
type afterRequest struct {
	route string
	once  sync.Once
	then  func()
}

func (after *afterRequest) RoundTrip(request *http.Request) (*http.Response, error) {
	response, err := http.DefaultTransport.RoundTrip(request)
	if after.route != "" && strings.HasSuffix(request.URL.Path, after.route) {
		after.once.Do(after.then)
	}
	return response, err
}

// The run is cancelled while the worker opens a scope, so the claim it holds
// doesn't have the request. The same task has to go on with it.
func TestPublishedServerCancelsWhileAScopeOpens(t *testing.T) {
	endpoint, token := os.Getenv("DW_TEST_SERVER_URL"), os.Getenv("DW_TEST_SERVER_TOKEN")
	if endpoint == "" {
		t.Skip("DW_TEST_SERVER_URL is not set")
	}
	sdk, err := client.New(client.Config{Endpoint: endpoint, Token: token})
	if err != nil {
		t.Fatal(err)
	}
	cleanup := dw.Activity[dw.Unit, string]("cleanup")
	for _, when := range []string{"before", "during", "before the checkpoint of", "after the checkpoint of"} {
		for _, local := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s the opening, local activities %t", when, local), func(t *testing.T) {
				t.Parallel()
				ctx, cancel := context.WithTimeout(t.Context(), 40*time.Second)
				defer cancel()
				queue := "scope-opening-" + rand.Text()
				flow := dw.Workflow[dw.Unit, string](queue)
				var run *client.Handle[string]
				var once sync.Once
				request := func() {
					once.Do(func() {
						if _, err := run.Cancel(ctx, client.CancelOptions{Reason: "enough"}); err != nil {
							t.Error(err)
						}
					})
				}
				started := make(chan struct{})
				var registry worker.Registry
				if err := errors.Join(
					worker.RegisterWorkflow(&registry, flow, func(ctx workflow.Context, _ dw.Unit) (string, error) {
						<-started
						if strings.Contains(when, "checkpoint") {
							if _, err := workflow.SideEffect(ctx, func() (int, error) { return 1, nil }); err != nil {
								return "", err
							}
						}
						if strings.HasPrefix(when, "before") {
							request()
						}
						var inside error
						refused := workflow.WithCancellationScope(ctx, workflow.CancellationScopeOptions{}, func(ctx workflow.Context, _ *workflow.CancellationScope) error {
							inside = workflow.Sleep(ctx, time.Hour)
							return nil
						})
						err := workflow.Sleep(ctx, time.Hour)
						if cancelled, found := errors.AsType[*workflow.CancellationError](err); !found || cancelled.ScopeID != "" {
							return "", errors.Join(errors.New("no cancellation of the run"), refused, inside, err)
						}
						if _, failed := workflow.CallActivity(ctx, cleanup, dw.Unit{}); failed != nil {
							return "", failed
						}
						return "", err
					}),
					worker.RegisterActivity(&registry, cleanup, func(context.Context, dw.Unit) (string, error) { return "clean", nil }),
				); err != nil {
					t.Fatal(err)
				}
				after := &afterRequest{then: request}
				switch when {
				case "during":
					after.route = "/cancellation-scopes/open"
				case "after the checkpoint of":
					after.route = "/cancellation-scopes/checkpoint"
				}
				var logged lockedBuffer
				running := worker.New(&registry, worker.Config{Endpoint: endpoint, Token: token, TaskQueue: queue, WorkerID: queue,
					LocalActivities: local, HTTPClient: &http.Client{Transport: after}, Logger: slog.New(slog.NewTextHandler(&logged, nil))})
				workerCtx, stop := context.WithCancel(context.Background())
				stopped := make(chan struct{})
				go func() { defer close(stopped); _ = running.Run(workerCtx) }()
				defer func() { stop(); <-stopped }()
				if run, err = client.Start(ctx, sdk, flow, client.StartOptions{WorkflowID: queue, TaskQueue: queue}, dw.Unit{}); err != nil {
					t.Fatal(err)
				}
				close(started)
				_, err := run.Result(ctx)
				if closed, found := errors.AsType[*client.Error](err); !found || closed.Code != "cancelled" {
					t.Errorf("the run ended with %v", err)
				}
				var kinds []string
				for event, err := range run.HistoryEvents(ctx, client.HistoryOptions{}) {
					if err != nil {
						t.Fatal(err)
					}
					kinds = append(kinds, event.EventType)
				}
				if !slices.Contains(kinds, "ActivityCompleted") || strings.Contains(logged.String(), "task failed") {
					t.Errorf("%v\n%s", kinds, logged.String())
				}
			})
		}
	}
}
