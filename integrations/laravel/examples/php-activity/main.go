package main

import (
	"net/http"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/client"
	dwlaravel "go.durable-workflow.com/sdk/integrations/laravel"
	"go.durable-workflow.com/sdk/worker"
	"go.durable-workflow.com/sdk/workflow"
	laravel "go.laravel.com"
	"go.laravel.com/config"
	"go.laravel.com/routing"
	"go.laravel.com/web"
)

type invoice struct {
	OrderID string `json:"order_id"`
}

type renderedInvoice struct {
	Path string `json:"path"`
}

type selection struct {
	WorkflowID string `json:"workflow_id"`
	RunID      string `json:"run_id"`
}

var checkout = dw.Workflow[invoice, renderedInvoice]("orders.checkout")
var renderInvoice = dw.Activity[invoice, renderedInvoice]("billing.render_invoice_pdf")

func register(registry *worker.Registry) error {
	return worker.RegisterWorkflow(registry, checkout, func(ctx workflow.Context, input invoice) (renderedInvoice, error) {
		return workflow.CallActivity(ctx, renderInvoice, input)
	})
}

func routes(route *routing.Router, _ *config.Config) {
	route.Post("/orders/{order}/checkout", func(r *web.Request) *web.Response {
		run, err := dwlaravel.Start(r, checkout, invoice{OrderID: r.PathValue("order")})
		if err != nil {
			return web.Fail(err)
		}
		return web.Created(selection{WorkflowID: run.WorkflowID, RunID: run.RunID})
	})
	route.Get("/orders/checkout/{workflow}/{run}", func(r *web.Request) *web.Response {
		sdk, err := dwlaravel.Client(r)
		if err != nil {
			return web.Fail(err)
		}
		run, err := client.SelectRun[renderedInvoice](sdk, r.PathValue("workflow"), r.PathValue("run"))
		if err != nil {
			return web.Abort(http.StatusBadRequest)
		}
		result, err := run.Result(r)
		if err != nil {
			return web.Fail(err)
		}
		return web.JSON(result)
	})
}

func main() {
	laravel.Run(laravel.Options{
		Packages: []laravel.Package{dwlaravel.New(register)},
		Routes:   laravel.Routes{API: routes},
	})
}
