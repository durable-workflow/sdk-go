package main

import (
	"errors"
	"net/http"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/client"
	"go.durable-workflow.com/sdk/integrations/laravel"
	"go.durable-workflow.com/sdk/worker"
	"go.durable-workflow.com/sdk/workflow"
	laravel "go.laravel.com"
	"go.laravel.com/config"
	"go.laravel.com/routing"
	"go.laravel.com/web"
)

func main() {
	laravel.Run(laravel.Options{
		Packages: []laravel.Package{dwlaravel.New(registerApproval)},
		Routes:   laravel.Routes{API: approvalRoutes},
	})
}

type approval struct {
	Amount   int64 `json:"amount"`
	Approved bool  `json:"approved"`
}

type amount struct {
	Cents int64 `json:"cents"`
}
type approvalState struct{}

type runIdentity struct {
	WorkflowID string `json:"workflow_id"`
	RunID      string `json:"run_id"`
}

var (
	approvalFlow = dw.Workflow[dw.Unit, approval]("example.approval")
	setAmount    = dw.Update[amount, amount]("set_amount")
	approve      = dw.Signal[dw.Unit]("approve")
)

func registerApproval(registry *worker.Registry) error {
	return errors.Join(
		worker.RegisterWorkflow(registry, approvalFlow, func(ctx workflow.Context, _ dw.Unit) (approval, error) {
			state := new(approval)
			ctx = workflow.WithValue(ctx, approvalState{}, state)
			ready, err := workflow.AwaitCondition(ctx, workflow.ConditionOptions{
				Key: "approved", Revision: "v1", Timeout: time.Minute,
			}, func() bool { return state.Approved })
			if err != nil || !ready {
				return approval{}, err
			}
			return *state, nil
		}),
		worker.RegisterUpdate(registry, approvalFlow, setAmount, func(ctx workflow.Context, input amount) (amount, error) {
			ctx.Value(approvalState{}).(*approval).Amount = input.Cents
			return input, nil
		}),
		worker.RegisterSignal(registry, approvalFlow, approve, func(ctx workflow.Context, _ dw.Unit) error {
			ctx.Value(approvalState{}).(*approval).Approved = true
			return nil
		}),
	)
}

func approvalRoutes(route *routing.Router, _ *config.Config) {
	route.Post("/approvals", func(r *web.Request) *web.Response {
		run, err := dwlaravel.Start(r, approvalFlow, dw.Unit{})
		if err != nil {
			return web.Fail(err)
		}
		return web.Created(runIdentity{WorkflowID: run.WorkflowID, RunID: run.RunID})
	})
	selected := func(r *web.Request) (*client.Handle[approval], error) {
		sdk, err := dwlaravel.Client(r)
		if err != nil {
			return nil, err
		}
		return client.SelectRun[approval](sdk, r.PathValue("workflow"), r.PathValue("run"))
	}
	route.Post("/approvals/{workflow}/{run}/amount", func(r *web.Request) *web.Response {
		run, err := selected(r)
		if err != nil {
			return web.Fail(err)
		}
		var input amount
		if err := r.JSONInto(&input); err != nil {
			return web.Abort(http.StatusBadRequest)
		}
		update, err := client.StartUpdate(r, run, setAmount, input, client.UpdateOptions{})
		if err != nil {
			return web.Fail(err)
		}
		result, err := update.Result(r)
		if err != nil {
			return web.Fail(err)
		}
		return web.JSON(result)
	})
	route.Post("/approvals/{workflow}/{run}/approve", func(r *web.Request) *web.Response {
		run, err := selected(r)
		if err != nil {
			return web.Fail(err)
		}
		if err := client.Signal(r, run, approve, dw.Unit{}); err != nil {
			return web.Fail(err)
		}
		return web.JSON(runIdentity{WorkflowID: run.WorkflowID, RunID: run.RunID})
	})
	route.Get("/approvals/{workflow}/{run}", func(r *web.Request) *web.Response {
		run, err := selected(r)
		if err != nil {
			return web.Fail(err)
		}
		result, err := run.Result(r)
		if err != nil {
			return web.Fail(err)
		}
		return web.JSON(result)
	})
}
