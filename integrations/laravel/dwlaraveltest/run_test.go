package dwlaraveltest_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/client"
	dwlaravel "go.durable-workflow.com/sdk/integrations/laravel"
	"go.durable-workflow.com/sdk/integrations/laravel/dwlaraveltest"
	"go.durable-workflow.com/sdk/worker"
	"go.durable-workflow.com/sdk/workflow"
	laravel "go.laravel.com"
	"go.laravel.com/config"
	"go.laravel.com/laraveltest"
)

type invoiceInput struct{ OrderID int }

type invoiceResult struct {
	Path           string
	ElapsedSeconds int64
}

var invoice = dw.Workflow[invoiceInput, invoiceResult]("orders.invoice")
var invoiceFolder = dw.Activity[invoiceInput, string]("invoices.folder")
var renderInvoice = dw.Activity[invoiceInput, string]("invoices.render")

func runInvoice(ctx workflow.Context, input invoiceInput) (invoiceResult, error) {
	started := ctx.Now()
	folder, err := workflow.CallActivity(ctx, invoiceFolder, input)
	if err != nil {
		return invoiceResult{}, err
	}
	if err := workflow.Sleep(ctx, time.Hour); err != nil {
		return invoiceResult{}, err
	}
	file, err := workflow.CallActivity(ctx, renderInvoice, input)
	if err != nil {
		return invoiceResult{}, err
	}
	return invoiceResult{Path: folder + file, ElapsedSeconds: int64(ctx.Now().Sub(started) / time.Second)}, nil
}

func TestRunUsesAppContextAndProducesReplayableHistory(t *testing.T) {
	t.Parallel()
	var appClient *client.Client
	folderCalls := 0
	register := func(registry *worker.Registry) error {
		return errors.Join(
			worker.RegisterWorkflow(registry, invoice, runInvoice),
			worker.RegisterActivity(registry, invoiceFolder, func(ctx context.Context, _ invoiceInput) (string, error) {
				folderCalls++
				if control, err := dwlaravel.Client(ctx); err != nil || control != appClient {
					return "", errors.New("activity did not receive the application's test context")
				}
				return "invoices/", nil
			}),
		)
	}
	app := laraveltest.New(t, laravel.Options{
		Env: config.NewEnv(map[string]string{
			"APP_ENV": "testing", "OTEL_SDK_DISABLED": "true",
			"DURABLE_WORKFLOW_RUNTIME_URL": "https://unused.example.invalid",
		}),
		Packages: []laravel.Package{dwlaravel.New(register)},
	})
	fake := dwlaraveltest.New(t, app)
	var err error
	appClient, err = dwlaravel.Client(app.Context())
	if err != nil {
		t.Fatal(err)
	}

	renderCalls := 0
	run := dwlaraveltest.Run(t, app, invoice, invoiceInput{OrderID: 42},
		dwlaraveltest.WithActivity(renderInvoice, func(_ context.Context, input invoiceInput) (string, error) {
			renderCalls++
			if input.OrderID != 42 {
				return "", errors.New("activity received the wrong order")
			}
			return "42.pdf", nil
		}),
	)
	run.AssertCompletedWith(invoiceResult{Path: "invoices/42.pdf", ElapsedSeconds: 3600})
	var replayRegistry worker.Registry
	if err := register(&replayRegistry); err != nil {
		t.Fatal(err)
	}
	if err := worker.ReplayExport(t.Context(), &replayRegistry, run.History); err != nil {
		t.Fatalf("replay in-process history: %v", err)
	}
	if folderCalls != 1 || renderCalls != 1 {
		t.Fatalf("activity calls after offline replay = %d, %d, want 1, 1", folderCalls, renderCalls)
	}
	fake.AssertNothingStarted()

	missing := dwlaraveltest.Run(t, app, invoice, invoiceInput{OrderID: 42})
	if missing.Err == nil || !strings.Contains(missing.Err.Error(), renderInvoice.Name()) || len(missing.History) == 0 {
		t.Fatalf("missing activity: error = %v, history bytes = %d", missing.Err, len(missing.History))
	}
}
