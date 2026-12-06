package dwlaraveltest_test

import (
	"testing"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/client"
	dwlaravel "go.durable-workflow.com/sdk/integrations/laravel"
	"go.durable-workflow.com/sdk/integrations/laravel/dwlaraveltest"
	"go.laravel.com/web"
)

type checkoutUpdateInput struct {
	Adjustment int64 `json:"adjustment"`
}

type checkoutUpdateRequest struct {
	WorkflowID string              `json:"workflow_id"`
	RunID      string              `json:"run_id"`
	Input      checkoutUpdateInput `json:"input"`
}

var adjustBalance = dw.Update[checkoutUpdateInput, int64]("\u00a0checkout/balance ")

func checkoutUpdateHandler(request *web.Request) *web.Response {
	var body checkoutUpdateRequest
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
	update, err := client.StartUpdate(request, run, adjustBalance, body.Input, client.UpdateOptions{})
	if err != nil {
		return web.Fail(err)
	}
	result, err := update.Result(request)
	if err != nil {
		return web.Fail(err)
	}
	return web.JSON(result)
}

func TestFakeUpdatesThroughLaravelAndReadsTheirOutcome(t *testing.T) {
	t.Parallel()
	app := checkoutApplication(t)
	fake := dwlaraveltest.New(t, app)
	run, err := dwlaravel.Start(app.Context(), checkout, checkoutInput{OrderID: 42})
	if err != nil {
		t.Fatal(err)
	}
	input := checkoutUpdateInput{Adjustment: 9007199254740993}
	const want int64 = -9007199254740993
	fake.SetUpdateResult(adjustBalance, want)
	response := app.PostJSON("/api/checkout/balance", checkoutUpdateRequest{
		WorkflowID: run.WorkflowID, RunID: run.RunID, Input: input,
	}).AssertOK()
	if got := response.JSON[int64](); got != want {
		t.Fatalf("update result = %d, want %d", got, want)
	}
	fake.AssertUpdated(adjustBalance, func(got checkoutUpdateInput) bool { return got == input })
	updates := fake.Updates()
	if len(updates) != 1 || updates[0].RunID != run.RunID || updates[0].WorkflowID != run.WorkflowID || updates[0].RequestID == "" {
		t.Fatalf("admitted updates = %+v, want one update on the selected run", updates)
	}
}

func TestFakeKeepsTheOriginalUpdateOutcomeOnRetry(t *testing.T) {
	t.Parallel()
	app := checkoutApplication(t)
	fake := dwlaraveltest.New(t, app)
	ctx := app.Context()
	start := func() *client.Handle[checkoutResult] {
		t.Helper()
		run, err := dwlaravel.Start(ctx, checkout, checkoutInput{OrderID: 42}, dwlaravel.ID("checkout-42"))
		if err != nil {
			t.Fatal(err)
		}
		return run
	}
	input := checkoutUpdateInput{Adjustment: 42}
	key := client.UpdateOptions{RequestID: "balance-42"}
	original := start()
	fake.SetUpdateResult(adjustBalance, 100)
	first, err := client.StartUpdate(ctx, original, adjustBalance, input, key)
	if err != nil || first.Retained {
		t.Fatalf("initial update = %+v, %v", first, err)
	}
	fake.SetUpdateResult(adjustBalance, 200)
	current := start()
	retry, err := client.StartUpdate(ctx, original, adjustBalance, input, key)
	if err != nil || !retry.Retained || retry.UpdateID != first.UpdateID {
		t.Fatalf("retained update = %+v, %v", retry, err)
	}
	result, err := retry.Result(ctx)
	if err != nil || result != 100 {
		t.Fatalf("retained update result = %d, %v, want 100", result, err)
	}
	_, err = client.StartUpdate(ctx, current, adjustBalance, input, key)
	assertClientError(t, err, "request_id_conflict")
	_, err = client.StartUpdate(ctx, original, adjustBalance, checkoutUpdateInput{Adjustment: 43}, key)
	assertClientError(t, err, "request_id_conflict")
	unconfigured := dw.Update[checkoutUpdateInput, int64]("checkout/other-update")
	missing, err := client.StartUpdate(ctx, current, unconfigured, input, client.UpdateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	_, err = missing.Result(ctx)
	assertClientError(t, err, "fake_update_result_unconfigured")
	if len(fake.Updates()) != 2 {
		t.Fatalf("admitted updates = %+v, want two distinct admissions", fake.Updates())
	}
}
