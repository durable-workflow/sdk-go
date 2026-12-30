package main

import (
	"bytes"
	"cmp"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"sync/atomic"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/client"
	"go.durable-workflow.com/sdk/worker"
	"go.durable-workflow.com/sdk/workflow"
)

const patchID = "full-workflow-pricing"

type workflowInput struct {
	Successor bool
	Cancel    bool
	Total     int64
}

type amount struct{ Value int64 }
type stateKey struct{}

type workflowState struct {
	Total int64
}

var (
	fullWorkflow = dw.Workflow[workflowInput, dw.Unit]("example.full-workflow")
	price        = dw.Activity[amount, int64]("example.price")
	adjust       = dw.Update[amount, int64]("adjust")
	clock        = dw.Query[dw.Unit, int64]("clock")
	advance      = dw.Signal[dw.Unit]("advance")
)

func register(registry *worker.Registry, sideEffects *atomic.Int32) error {
	return errors.Join(
		worker.RegisterWorkflow(registry, fullWorkflow, func(ctx workflow.Context, input workflowInput) (dw.Unit, error) {
			if input.Successor {
				if input.Total != 43 {
					return dw.Unit{}, fmt.Errorf("continued run received total %d, want 43", input.Total)
				}
				return dw.Unit{}, nil
			}
			if input.Cancel {
				return dw.Unit{}, workflow.Sleep(ctx, time.Minute)
			}
			if !workflow.Patched(ctx, patchID) {
				return dw.Unit{}, errors.New("the pricing patch must be active")
			}
			base, err := workflow.SideEffect(ctx, func() (int64, error) {
				sideEffects.Add(1)
				return 40, nil
			})
			if err != nil {
				return dw.Unit{}, err
			}
			cost, err := workflow.CallActivity(ctx, price, amount{Value: base})
			if err != nil {
				return dw.Unit{}, err
			}
			state := &workflowState{Total: cost}
			ctx = workflow.WithValue(ctx, stateKey{}, state)
			if err := workflow.Sleep(ctx, time.Second); err != nil {
				return dw.Unit{}, err
			}
			if _, err := workflow.AwaitSignal(ctx, advance); err != nil {
				return dw.Unit{}, err
			}
			return dw.Unit{}, workflow.ContinueAsNew(ctx, workflowInput{Successor: true, Total: state.Total})
		}),
		// The Server only takes a signal that the worker declares.
		worker.RegisterSignal(registry, fullWorkflow, advance, func(workflow.Context, dw.Unit) error { return nil }),
		worker.RegisterActivity(registry, price, func(_ context.Context, input amount) (int64, error) {
			return input.Value + 1, nil
		}),
		worker.RegisterUpdate(registry, fullWorkflow, adjust, func(ctx workflow.Context, input amount) (int64, error) {
			state, ok := ctx.Value(stateKey{}).(*workflowState)
			if !ok {
				return 0, errors.New("the workflow has no price yet")
			}
			state.Total += input.Value
			return state.Total, nil
		}),
		worker.RegisterQuery(registry, fullWorkflow, clock, func(ctx workflow.ReadOnlyContext, _ dw.Unit) (int64, error) {
			return ctx.Now().Unix(), nil
		}),
	)
}

type serverAPI struct {
	endpoint string
	token    string
}

func (s serverAPI) request(ctx context.Context, method, path string, body any) ([]byte, error) {
	var payload io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			return nil, err
		}
		payload = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, s.endpoint+path, payload)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+s.token)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Namespace", "default")
	req.Header.Set("X-Durable-Workflow-Control-Plane-Version", "2")
	response, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer response.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(response.Body, 4<<20))
	if err != nil {
		return nil, err
	}
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		var problem struct {
			Reason string `json:"reason"`
		}
		_ = json.Unmarshal(raw, &problem)
		return nil, fmt.Errorf("%s %s returned HTTP %d (%s)", method, path, response.StatusCode, problem.Reason)
	}
	return raw, nil
}

func poll(ctx context.Context, name string, run func(context.Context) (bool, error)) error {
	worked, err := run(ctx)
	if err != nil {
		return fmt.Errorf("%s: %w", name, err)
	}
	if !worked {
		return fmt.Errorf("%s did not receive the expected task", name)
	}
	return nil
}

func obtain[T any](ctx context.Context, name string, operation func() (T, error), drive func(context.Context) (bool, error)) (T, error) {
	type response struct {
		value T
		err   error
	}
	done := make(chan response, 1)
	go func() {
		value, err := operation()
		done <- response{value, err}
	}()
	if err := poll(ctx, name, drive); err != nil {
		var zero T
		return zero, err
	}
	returned := <-done
	return returned.value, returned.err
}

func checkHistory(ctx context.Context, s serverAPI, id, runID string, expected ...string) ([]byte, error) {
	path := "/api/workflows/" + id + "/runs/" + runID + "/history/export?schema_version=3"
	wire, err := s.request(ctx, http.MethodGet, path, nil)
	if err != nil {
		return nil, err
	}
	var bundle struct {
		Complete bool `json:"history_complete"`
		Events   []struct {
			Type string `json:"type"`
		} `json:"history_events"`
	}
	if err := json.Unmarshal(wire, &bundle); err != nil {
		return nil, err
	}
	if !bundle.Complete {
		return nil, errors.New("expected a complete portable history")
	}
	counts := make(map[string]int)
	for _, event := range bundle.Events {
		counts[event.Type]++
	}
	for _, event := range expected {
		if counts[event] != 1 {
			return nil, fmt.Errorf("run %s recorded %s %d times, want once", runID, event, counts[event])
		}
	}
	return wire, nil
}

func run(ctx context.Context) (resultErr error) {
	endpoint := cmp.Or(os.Getenv("DURABLE_WORKFLOW_SERVER_URL"), os.Getenv("DW_ENDPOINT"), "http://localhost:8080")
	token := cmp.Or(os.Getenv("DURABLE_WORKFLOW_AUTH_TOKEN"), os.Getenv("DW_AUTH_TOKEN"), "dev-token")
	// A Server can have separate tokens for workers and operators.
	workerToken := cmp.Or(os.Getenv("DURABLE_WORKFLOW_WORKER_TOKEN"), os.Getenv("DW_WORKER_TOKEN"), token)
	operatorToken := cmp.Or(os.Getenv("DW_OPERATOR_TOKEN"), token)
	api := serverAPI{endpoint: endpoint, token: token}
	operator := serverAPI{endpoint: endpoint, token: operatorToken}
	sdk, err := client.New(client.Config{Endpoint: endpoint, Token: token})
	if err != nil {
		return err
	}
	var registry worker.Registry
	var sideEffects atomic.Int32
	if err := register(&registry, &sideEffects); err != nil {
		return err
	}
	id := "full-workflow-" + rand.Text()
	runner, err := worker.Register(ctx, &registry, worker.Config{
		Endpoint: endpoint, Token: workerToken, TaskQueue: id, WorkerID: id,
		PollTimeout: 4 * time.Second, SupportedPatchIDs: []string{patchID},
	})
	if err != nil {
		return err
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 4*time.Second)
		defer cancel()
		resultErr = errors.Join(resultErr, runner.Deregister(cleanup))
	}()
	patch := "/api/task-queues/" + id + "/staged-workflow-patches"
	for _, path := range []string{patch, patch + "/activate"} {
		if _, err := operator.request(ctx, http.MethodPost, path, map[string]string{"change_id": patchID}); err != nil {
			return fmt.Errorf("stage the pricing patch (the Server needs DW_WORKFLOW_TURN_ENROLLMENT=true): %w", err)
		}
	}
	startedAfter := time.Now().Unix()
	first, err := client.Start(ctx, sdk, fullWorkflow, client.StartOptions{WorkflowID: id, TaskQueue: id}, workflowInput{})
	if err != nil {
		return err
	}
	for _, step := range []struct {
		name string
		run  func(context.Context) (bool, error)
	}{
		{"schedule activity", runner.RunOneWorkflow},
		{"complete activity", runner.RunOneActivity},
		{"schedule timer", runner.RunOneWorkflow},
		{"wait for signal", runner.RunOneWorkflow},
	} {
		if err := poll(ctx, step.name, step.run); err != nil {
			return err
		}
	}
	update, err := obtain(ctx, "apply update", func() (*client.UpdateHandle[int64], error) {
		return client.StartUpdate(ctx, first, adjust, amount{Value: 2}, client.UpdateOptions{})
	}, runner.RunOneWorkflow)
	if err != nil {
		return err
	}
	if value, err := update.Result(ctx); err != nil || value != 43 {
		return fmt.Errorf("update result = %d, want 43 (error %v)", value, err)
	}
	value, err := obtain(ctx, "answer query", func() (int64, error) {
		return client.Query(ctx, first, clock, dw.Unit{})
	}, runner.RunOneQuery)
	if err != nil {
		return err
	}
	if now := time.Now().Unix(); value <= startedAfter || value > now {
		return fmt.Errorf("query returned replay time %d, want it after %d and at most %d", value, startedAfter, now)
	}
	if err := client.Signal(ctx, first, advance, dw.Unit{}); err != nil {
		return err
	}
	if err := poll(ctx, "continue as new", runner.RunOneWorkflow); err != nil {
		return err
	}
	raw, err := api.request(ctx, http.MethodGet, "/api/workflows/"+id, nil)
	if err != nil {
		return err
	}
	var current struct {
		RunID string `json:"run_id"`
	}
	if err := json.Unmarshal(raw, &current); err != nil {
		return err
	}
	if current.RunID == "" || current.RunID == first.RunID {
		return errors.New("continue-as-new did not select a successor run")
	}
	if err := poll(ctx, "complete the successor", runner.RunOneWorkflow); err != nil {
		return err
	}
	cancelID := id + "-cancel"
	cancelled, err := client.Start(ctx, sdk, fullWorkflow, client.StartOptions{WorkflowID: cancelID, TaskQueue: id}, workflowInput{Cancel: true})
	if err != nil {
		return err
	}
	if err := poll(ctx, "start the cancellation timer", runner.RunOneWorkflow); err != nil {
		return err
	}
	if _, err := cancelled.Cancel(ctx, client.CancelOptions{Reason: "demonstrate cancellation"}); err != nil {
		return err
	}
	if err := poll(ctx, "deliver cancellation", runner.RunOneWorkflow); err != nil {
		return err
	}
	if _, err := checkHistory(ctx, api, id, first.RunID, "VersionMarkerRecorded",
		"SideEffectRecorded", "ActivityCompleted", "TimerFired", "UpdateCompleted",
		"SignalReceived", "WorkflowContinuedAsNew"); err != nil {
		return err
	}
	for _, outcome := range []struct {
		id, runID string
		events    []string
	}{
		{id, current.RunID, []string{"WorkflowCompleted"}},
		{cancelID, cancelled.RunID, []string{"TimerScheduled", "CooperativeCancellationDelivered", "WorkflowCancelled"}},
	} {
		wire, err := checkHistory(ctx, api, outcome.id, outcome.runID, outcome.events...)
		if err != nil {
			return err
		}
		if err := worker.ReplayExport(ctx, &registry, wire); err != nil {
			return fmt.Errorf("replay run %s: %w", outcome.runID, err)
		}
	}
	if got := sideEffects.Load(); got != 1 {
		return fmt.Errorf("side-effect callback ran %d times through live execution and replay", got)
	}
	fmt.Printf("Workflow %s continued from %s to %s. Workflow %s cancelled. The completed and cancelled runs replayed offline.\n", id, first.RunID, current.RunID, cancelID)
	return nil
}

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	if err := run(ctx); err != nil {
		log.Fatal(err)
	}
}
