package dwlaraveltest_test

import (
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

type checkoutQueryInput struct {
	OrderID int64 `json:"order_id"`
}

type checkoutQueryResult struct {
	Balance int64 `json:"balance"`
}

type checkoutQueryRequest struct {
	WorkflowID string             `json:"workflow_id"`
	RunID      string             `json:"run_id"`
	Input      checkoutQueryInput `json:"input"`
}

var checkoutStatus = dw.Query[checkoutQueryInput, checkoutQueryResult]("\u00a0checkout/status ")

func TestFakeReturnsTypedQueryResultsThroughLaravel(t *testing.T) {
	t.Parallel()
	app := laraveltest.New(t, laravel.Options{
		Env: config.NewEnv(map[string]string{
			"APP_ENV": "testing", "OTEL_SDK_DISABLED": "true",
			"DURABLE_WORKFLOW_RUNTIME_URL": "https://unused.example.invalid",
		}),
		Packages: []laravel.Package{dwlaravel.New(nil)},
		Routes: laravel.Routes{API: func(router *routing.Router, _ *config.Config) {
			router.Post("/checkout/status", checkoutStatusHandler)
		}},
	})
	fake := dwlaraveltest.New(t, app)
	run, err := dwlaravel.Start(app.Context(), checkout, checkoutInput{OrderID: 42})
	if err != nil {
		t.Fatal(err)
	}
	input := checkoutQueryInput{OrderID: 9007199254740993}
	want := checkoutQueryResult{Balance: -9007199254740993}
	fake.SetQueryResult(checkoutStatus, want)
	response := app.PostJSON("/api/checkout/status", checkoutQueryRequest{
		WorkflowID: run.WorkflowID, RunID: run.RunID, Input: input,
	}).AssertOK()
	if got := response.JSON[checkoutQueryResult](); got != want {
		t.Fatalf("checkout response = %+v, want %+v", got, want)
	}
	fake.AssertQueried(checkoutStatus, func(got checkoutQueryInput) bool { return got == input })
	queries := fake.Queries()
	if len(queries) != 1 || queries[0].Name != "checkout/status" || queries[0].WorkflowID != run.WorkflowID || queries[0].RunID != run.RunID {
		t.Fatalf("recorded queries = %+v, want checkout/status on the selected run", queries)
	}
}

func checkoutStatusHandler(request *web.Request) *web.Response {
	var body checkoutQueryRequest
	if err := request.JSONInto(&body); err != nil {
		return web.Fail(err)
	}
	sdk, err := dwlaravel.Client(request)
	if err != nil {
		return web.Fail(err)
	}
	run, err := client.SelectRun[checkoutResult](sdk, body.WorkflowID, body.RunID)
	if err != nil {
		return web.Fail(err)
	}
	result, err := client.Query(request, run, checkoutStatus, body.Input)
	if err != nil {
		return web.Fail(err)
	}
	return web.JSON(result)
}

func TestFakeQueryRefusalsAndResultsAreAppScoped(t *testing.T) {
	t.Parallel()
	first, second := checkoutApplication(t), checkoutApplication(t)
	firstFake, secondFake := dwlaraveltest.New(t, first), dwlaraveltest.New(t, second)
	firstCtx, secondCtx := first.Context(), second.Context()
	input := checkoutQueryInput{OrderID: 42}
	start := func(app *laraveltest.Client) *client.Handle[checkoutResult] {
		t.Helper()
		run, err := dwlaravel.Start(app.Context(), checkout, checkoutInput{OrderID: 42}, dwlaravel.ID("checkout-42"))
		if err != nil {
			t.Fatal(err)
		}
		return run
	}
	old := start(first)
	current := start(first)
	other := start(second)
	firstFake.SetQueryResult(checkoutStatus, checkoutQueryResult{Balance: 99})
	got, err := client.Query(firstCtx, current, checkoutStatus, input)
	if err != nil || got.Balance != 99 {
		t.Fatalf("configured query = %+v, %v", got, err)
	}
	_, err = client.Query(firstCtx, old, checkoutStatus, input)
	assertClientError(t, err, "historical_run_command_rejected")
	_, err = client.Query(secondCtx, other, checkoutStatus, input)
	assertClientError(t, err, "fake_query_result_unconfigured")
	if len(firstFake.Queries()) != 1 || len(secondFake.Queries()) != 1 {
		t.Fatalf("recorded queries: first = %d, second = %d, want one per app", len(firstFake.Queries()), len(secondFake.Queries()))
	}
}
