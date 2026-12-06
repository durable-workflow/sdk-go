package dwlaraveltest_test

import (
	"errors"
	"testing"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/client"
	dwlaravel "go.durable-workflow.com/sdk/integrations/laravel"
	"go.durable-workflow.com/sdk/integrations/laravel/dwlaraveltest"
	laravel "go.laravel.com"
	"go.laravel.com/config"
	"go.laravel.com/laraveltest"
	"go.laravel.com/routing"
	"go.laravel.com/web"
)

type checkoutInput struct {
	OrderID int `json:"order_id"`
}

type checkoutResult struct {
	Receipt string `json:"receipt"`
}

var checkout = dw.Workflow[checkoutInput, checkoutResult]("\u00a0orders.checkout ")
var refund = dw.Workflow[checkoutInput, checkoutResult]("orders.refund")

func checkoutApplication(t *testing.T) *laraveltest.Client {
	t.Helper()
	return laraveltest.New(t, laravel.Options{
		Env: config.NewEnv(map[string]string{
			"APP_ENV": "testing", "APP_DEBUG": "true", "OTEL_SDK_DISABLED": "true",
			"DURABLE_WORKFLOW_RUNTIME_URL": "https://unused.example.invalid",
			"DURABLE_WORKFLOW_TASK_QUEUE":  "checkouts",
		}),
		Packages: []laravel.Package{dwlaravel.New(nil)},
		Routes: laravel.Routes{API: func(router *routing.Router, _ *config.Config) {
			router.Post("/checkout/balance", checkoutUpdateHandler)
			router.Post("/checkout/cancel", checkoutCancellationHandler)
			router.Post("/checkout", func(request *web.Request) *web.Response {
				var input checkoutInput
				if err := request.JSONInto(&input); err != nil {
					return web.Fail(err)
				}
				run, err := dwlaravel.Start(request, checkout, input, dwlaravel.ID("checkout-42"))
				if err != nil {
					return web.Fail(err)
				}
				result, err := run.Result(request)
				if err != nil {
					return web.Fail(err)
				}
				return web.Created(result)
			})
		}},
	})
}

func TestFakeRecordsLaravelRequestsAndReturnsTypedResult(t *testing.T) {
	t.Parallel()
	app := checkoutApplication(t)
	fake := dwlaraveltest.New(t, app)
	fake.AssertNothingStarted()

	want := checkoutResult{Receipt: "order-42"}
	fake.SetResult(checkout, want)
	response := app.PostJSON("/api/checkout", checkoutInput{OrderID: 42}).AssertCreated()
	if got := response.JSON[checkoutResult](); got != want {
		t.Fatalf("checkout response = %+v, want %+v", got, want)
	}
	fake.AssertStarted(checkout, func(input checkoutInput) bool { return input.OrderID == 42 })
	fake.AssertStartedTimes(checkout, 1)
	fake.AssertNotStarted(refund)
	start := fake.Starts()[0]
	if start.WorkflowID != "checkout-42" || start.RunID != "fake-run-1" || start.TaskQueue != "checkouts" {
		t.Fatalf("checkout start = %+v", start)
	}
}

func TestFakeIsAppScopedAndResultUsesTheSelectedRun(t *testing.T) {
	t.Parallel()
	first, second := checkoutApplication(t), checkoutApplication(t)
	firstFake := dwlaraveltest.New(t, first)
	secondFake := dwlaraveltest.New(t, second)
	firstRun, err := dwlaravel.Start(first.Context(), checkout, checkoutInput{OrderID: 1})
	if err != nil {
		t.Fatal(err)
	}
	firstFake.AssertStartedTimes(checkout, 1)
	secondFake.AssertNothingStarted()
	_, err = firstRun.Result(first.Context())
	var refusal *client.Error
	if !errors.As(err, &refusal) || refusal.Code != "fake_result_unconfigured" {
		t.Fatalf("unconfigured result = %v", err)
	}
	secondClient, err := dwlaravel.Client(second.Context())
	if err != nil {
		t.Fatal(err)
	}
	otherRun, err := client.SelectRun[checkoutResult](secondClient, firstRun.WorkflowID, firstRun.RunID)
	if err != nil {
		t.Fatal(err)
	}
	_, err = otherRun.Result(second.Context())
	if !errors.As(err, &refusal) || refusal.Code != "fake_run_unknown" {
		t.Fatalf("result in a different app = %v", err)
	}
}
