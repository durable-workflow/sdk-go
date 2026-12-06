package dwlaraveltest_test

import (
	"testing"
	"time"

	"go.durable-workflow.com/sdk/client"
	dwlaravel "go.durable-workflow.com/sdk/integrations/laravel"
	"go.durable-workflow.com/sdk/integrations/laravel/dwlaraveltest"
	"go.laravel.com/web"
)

type checkoutCancellationRequest struct {
	WorkflowID     string `json:"workflow_id"`
	RunID          string `json:"run_id"`
	Reason         string `json:"reason"`
	CleanupSeconds int64  `json:"cleanup_timeout_seconds"`
}

func checkoutCancellationHandler(request *web.Request) *web.Response {
	var body checkoutCancellationRequest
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
	receipt, err := run.RequestCancellation(request, client.CancellationOptions{
		Reason:         body.Reason,
		CleanupTimeout: time.Duration(body.CleanupSeconds) * time.Second,
	})
	if err != nil {
		return web.Fail(err)
	}
	return web.JSON(receipt)
}

func TestFakeRecordsOneCancellationThroughLaravel(t *testing.T) {
	t.Parallel()
	app := checkoutApplication(t)
	fake := dwlaraveltest.New(t, app)
	run, err := dwlaravel.Start(app.Context(), checkout, checkoutInput{OrderID: 42})
	if err != nil {
		t.Fatal(err)
	}
	fake.AssertCancellationNotRequested(run.WorkflowID, run.RunID)

	body := checkoutCancellationRequest{
		WorkflowID: run.WorkflowID, RunID: run.RunID, Reason: "customer requested λ", CleanupSeconds: 12,
	}
	first := app.PostJSON("/api/checkout/cancel", body).AssertOK().JSON[client.CancellationReceipt]()
	if first.RequestID == "" || first.Duplicate || first.CleanupDeadline.Sub(first.RequestedAt) != 12*time.Second {
		t.Fatalf("first cancellation receipt = %+v", first)
	}
	body.Reason, body.CleanupSeconds = "second reason", 40
	retry := app.PostJSON("/api/checkout/cancel", body).AssertOK().JSON[client.CancellationReceipt]()
	want := first
	want.Duplicate = true
	if retry != want {
		t.Fatalf("retry receipt = %+v, want %+v", retry, want)
	}
	fake.AssertCancellationRequested(run.WorkflowID, run.RunID, func(got dwlaraveltest.Cancellation) bool {
		return got.Options.Reason == "customer requested λ" && got.Options.CleanupTimeout == 12*time.Second &&
			got.Receipt == first
	})
	if count := len(fake.Cancellations()); count != 1 {
		t.Fatalf("admitted cancellations = %d, want 1", count)
	}
}

func TestFakeCancellationSelectsTheCurrentRunAndIsAppScoped(t *testing.T) {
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
	original := start()
	current := start()
	_, err := original.RequestCancellation(ctx, client.CancellationOptions{})
	assertClientError(t, err, "selected_run_not_current")
	fake.AssertCancellationNotRequested(original.WorkflowID, original.RunID)
	sdk, err := dwlaravel.Client(ctx)
	if err != nil {
		t.Fatal(err)
	}
	unknown, err := client.SelectRun[checkoutResult](sdk, current.WorkflowID, "unknown-run")
	if err != nil {
		t.Fatal(err)
	}
	_, err = unknown.RequestCancellation(ctx, client.CancellationOptions{})
	assertClientError(t, err, "run_not_found")
	receipt, err := current.RequestCancellation(ctx, client.CancellationOptions{})
	if err != nil || receipt.CleanupDeadline.Sub(receipt.RequestedAt) != 10*time.Minute {
		t.Fatalf("default cancellation = %+v, err = %v", receipt, err)
	}
	fake.AssertCancellationRequested(current.WorkflowID, current.RunID)

	other := checkoutApplication(t)
	otherFake := dwlaraveltest.New(t, other)
	otherSDK, err := dwlaravel.Client(other.Context())
	if err != nil {
		t.Fatal(err)
	}
	otherRun, err := client.SelectRun[checkoutResult](otherSDK, current.WorkflowID, current.RunID)
	if err != nil {
		t.Fatal(err)
	}
	_, err = otherRun.RequestCancellation(other.Context(), client.CancellationOptions{})
	assertClientError(t, err, "instance_not_found")
	otherFake.AssertCancellationNotRequested(current.WorkflowID, current.RunID)
}
