package dwlaraveltest_test

import (
	"bytes"
	"errors"
	"strings"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/client"
	dwlaravel "go.durable-workflow.com/sdk/integrations/laravel"
	"go.durable-workflow.com/sdk/integrations/laravel/dwlaraveltest"
	laravel "go.laravel.com"
	"go.laravel.com/config"
	"go.laravel.com/laraveltest"
)

type approvalInput struct {
	Amount int64  `json:"amount"`
	Proof  []byte `json:"proof"`
}

var approve = dw.Signal[approvalInput]("\u00a0order/approve ")

func TestFakeRecordsSignedConfirmationOnlyOnce(t *testing.T) {
	t.Parallel()
	app := laraveltest.New(t, laravel.Options{
		Env: config.NewEnv(map[string]string{
			"APP_ENV": "testing", "APP_URL": "https://checkout.example.invalid", "APP_KEY": strings.Repeat("k", 32),
			"OTEL_SDK_DISABLED": "true", "DURABLE_WORKFLOW_RUNTIME_URL": "https://unused.example.invalid",
		}),
		Packages: []laravel.Package{dwlaravel.New(nil)},
	})
	fake := dwlaraveltest.New(t, app)
	ctx := app.Context()
	run, err := dwlaravel.Start(ctx, checkout, checkoutInput{OrderID: 42})
	if err != nil {
		t.Fatal(err)
	}
	want := approvalInput{Amount: 9007199254740993, Proof: []byte{0x00, 0xff}}
	link, err := dwlaravel.SignalURL(ctx, run.WorkflowID, run.RunID, approve, want, dwlaravel.Expires(time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	app.Get(link).AssertOK()
	app.Head(link).AssertOK()
	fake.AssertSignalNotSent(approve)

	app.PostBody(link, "", nil).AssertOK()
	app.PostBody(link, "", nil).AssertOK()
	fake.AssertSignalSent(approve, func(input approvalInput) bool {
		return input.Amount == want.Amount && bytes.Equal(input.Proof, want.Proof)
	})
	signals := fake.Signals()
	if len(signals) != 1 || signals[0].WorkflowID != run.WorkflowID || signals[0].RunID != run.RunID || signals[0].RequestID == "" {
		t.Fatalf("admitted signals = %+v, want one keyed signal to the selected run", signals)
	}
}

func TestFakeRetainsKeyedSignalOnTheOriginalRun(t *testing.T) {
	t.Parallel()
	app := checkoutApplication(t)
	fake := dwlaraveltest.New(t, app)
	ctx := app.Context()
	const workflowID = "checkout-42"
	original, err := dwlaravel.Start(ctx, checkout, checkoutInput{OrderID: 42}, dwlaravel.ID(workflowID))
	if err != nil {
		t.Fatal(err)
	}
	input := approvalInput{Amount: 42}
	first, err := client.SignalWithRequestID(ctx, original, approve, input, "approve-42")
	if err != nil || first.CommandID == "" || first.Retained {
		t.Fatalf("first signal = %+v, %v", first, err)
	}
	current, err := dwlaravel.Start(ctx, checkout, checkoutInput{OrderID: 42}, dwlaravel.ID(workflowID))
	if err != nil {
		t.Fatal(err)
	}
	retry, err := client.SignalWithRequestID(ctx, original, approve, input, "approve-42")
	if err != nil || retry.CommandID != first.CommandID || !retry.Retained {
		t.Fatalf("signal retry = %+v, %v, want retained command %q", retry, err, first.CommandID)
	}
	_, err = client.SignalWithRequestID(ctx, original, approve, approvalInput{Amount: 43}, "approve-42")
	assertClientError(t, err, "request_id_conflict")
	_, err = client.SignalWithRequestID(ctx, current, approve, input, "approve-42")
	assertClientError(t, err, "request_id_conflict")
	assertClientError(t, client.Signal(ctx, original, approve, input), "historical_run_command_rejected")
	if err := client.Signal(ctx, current, approve, input); err != nil {
		t.Fatal(err)
	}
	signals := fake.Signals()
	if len(signals) != 2 || signals[0].RunID != original.RunID || signals[1].RunID != current.RunID {
		t.Fatalf("admitted signals = %+v, want one signal to each run", signals)
	}
}

func assertClientError(t *testing.T, err error, want string) {
	t.Helper()
	var sdkError *client.Error
	if !errors.As(err, &sdkError) || sdkError.Code != want {
		t.Fatalf("client error = %v, want %q", err, want)
	}
}
