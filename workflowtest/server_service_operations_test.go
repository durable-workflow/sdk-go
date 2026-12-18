package workflowtest

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/client"
	"go.durable-workflow.com/sdk/worker"
	"go.durable-workflow.com/sdk/workflow"
)

type svcOrder struct {
	OrderID string `json:"order_id"`
	Amount  int64  `json:"amount"`
}

type svcReceipt struct {
	Number string `json:"number"`
	Amount int64  `json:"amount"`
}

type svcApproval struct {
	By string `json:"by"`
}

type svcAdjustment struct {
	Delta int64 `json:"delta"`
}

type svcCase struct {
	Case   string `json:"case"`
	Target string `json:"target"`
}

// catalogRequest sends one service-catalog request in namespace. The dev
// server's token is an admin credential, so it may create namespaces and
// publish catalog entries.
func catalogRequest(ctx context.Context, t *testing.T, endpoint, token, namespace, path string, body any) {
	t.Helper()
	encoded, err := json.Marshal(body)
	if err != nil {
		t.Fatal(err)
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint+path, bytes.NewReader(encoded))
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Authorization", "Bearer "+token)
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Accept", "application/json")
	request.Header.Set("X-Namespace", namespace)
	request.Header.Set("X-Durable-Workflow-Control-Plane-Version", "2")
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusCreated && response.StatusCode != http.StatusConflict {
		t.Fatalf("%s %s: HTTP %d", namespace, path, response.StatusCode)
	}
}

func runServiceWorker(t *testing.T, registry *worker.Registry, config worker.Config) func() {
	t.Helper()
	w := worker.New(registry, config)
	ctx, cancel := context.WithCancel(context.Background())
	stopped := make(chan error, 1)
	go func() { stopped <- w.Run(ctx) }()
	stop := func() { cancel(); <-stopped }
	t.Cleanup(func() {
		if ctx.Err() == nil {
			stop()
		}
	})
	return stop
}

// The pinned dev server runs service operations (Nexus) that a Go workflow
// calls in another namespace (SDK v1.15.0, sdk-go#295, Native 3.64.0): a
// started workflow's result, an update and a signal, an activity, the typed
// failures, an accepted call, cooperative cancellation of the caller, and a
// caller worker replaced while its call is open. The test creates the
// second namespace and publishes its catalog service itself.
func TestPublishedDevServerCallsServiceOperations(t *testing.T) {
	server, sdk, _ := requireDevServer(t)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	t.Cleanup(cancel)
	endpoint, token := server.Endpoint(), server.Token()
	suffix := fmt.Sprint(time.Now().UnixNano())
	target := "billing" + suffix[len(suffix)-6:]
	const (
		callerQueue  = "fixture.service-caller"
		serviceQueue = "fixture.service-billing"
	)
	catalogRequest(ctx, t, endpoint, token, "default", "/api/namespaces", map[string]any{"name": target, "retention_days": 1})
	catalogRequest(ctx, t, endpoint, token, target, "/api/service-endpoints", map[string]any{"endpoint_name": "pay"})
	catalogRequest(ctx, t, endpoint, token, target, "/api/service-endpoints/pay/services", map[string]any{"service_name": "invoices"})
	propagate := map[string]any{"allow_cancel": true, "propagate_to_linked_workflow": true}
	for name, definition := range map[string]map[string]any{
		"invoice": {"handler_binding_kind": "start_workflow", "handler_binding": map[string]any{"workflow_type": "fixture.invoice", "queue": serviceQueue}},
		"decline": {"handler_binding_kind": "start_workflow", "handler_binding": map[string]any{"workflow_type": "fixture.decline", "queue": serviceQueue}},
		"hold": {"handler_binding_kind": "start_workflow", "handler_binding": map[string]any{"workflow_type": "fixture.hold", "queue": serviceQueue},
			"cancellation_policy": propagate},
		"charge": {"handler_binding_kind": "activity_execution", "handler_binding": map[string]any{"activity_type": "fixture.charge",
			"task_queue": serviceQueue, "start_to_close_timeout_seconds": 60}},
		"adjust":  {"handler_binding_kind": "update_workflow", "handler_binding": map[string]any{"update_name": "adjust"}},
		"approve": {"handler_binding_kind": "signal_workflow", "handler_binding": map[string]any{"signal_name": "approve"}},
		"notify":  {"handler_binding_kind": "invocable_http", "handler_target_reference": "https://carrier.example/notify"},
	} {
		definition["operation_name"], definition["operation_mode"] = name, "sync"
		catalogRequest(ctx, t, endpoint, token, target, "/api/service-endpoints/pay/services/invoices/operations", definition)
	}

	invoiceFlow := dw.Workflow[svcOrder, svcReceipt]("fixture.invoice")
	declineFlow := dw.Workflow[svcOrder, svcReceipt]("fixture.decline")
	holdFlow := dw.Workflow[svcOrder, svcReceipt]("fixture.hold")
	ledgerFlow := dw.Workflow[svcOrder, string]("fixture.ledger")
	charge := dw.Activity[svcOrder, string]("fixture.charge")
	release := dw.Signal[svcApproval]("release")
	approve := dw.Signal[svcApproval]("approve")
	adjust := dw.Update[svcAdjustment, int64]("adjust")
	var services worker.Registry
	type ledgerKey struct{}
	if err := errors.Join(
		worker.RegisterWorkflow(&services, invoiceFlow, func(_ workflow.Context, in svcOrder) (svcReceipt, error) {
			return svcReceipt{Number: "INV-" + in.OrderID, Amount: in.Amount}, nil
		}),
		worker.RegisterWorkflow(&services, declineFlow, func(_ workflow.Context, in svcOrder) (svcReceipt, error) {
			return svcReceipt{}, &dw.ApplicationError{Type: "CardDeclined", Message: "declined " + in.OrderID, NonRetryable: true}
		}),
		worker.RegisterWorkflow(&services, holdFlow, func(ctx workflow.Context, in svcOrder) (svcReceipt, error) {
			approval, err := workflow.AwaitSignal(ctx, release)
			if err != nil {
				return svcReceipt{}, err
			}
			return svcReceipt{Number: "HELD-" + in.OrderID + "-" + approval.By, Amount: in.Amount}, nil
		}),
		worker.RegisterSignal(&services, holdFlow, release, func(workflow.Context, svcApproval) error { return nil }),
		worker.RegisterWorkflow(&services, ledgerFlow, func(ctx workflow.Context, in svcOrder) (string, error) {
			total := in.Amount
			ctx = workflow.WithValue(ctx, ledgerKey{}, &total)
			approval, err := workflow.AwaitSignal(ctx, approve)
			if err != nil {
				return "", err
			}
			return fmt.Sprintf("total=%d by=%s", total, approval.By), nil
		}),
		worker.RegisterSignal(&services, ledgerFlow, approve, func(workflow.Context, svcApproval) error { return nil }),
		worker.RegisterUpdate(&services, ledgerFlow, adjust, func(ctx workflow.Context, in svcAdjustment) (int64, error) {
			total, ok := ctx.Value(ledgerKey{}).(*int64)
			if !ok {
				return 0, errors.New("no ledger state")
			}
			*total += in.Delta
			return *total, nil
		}),
		worker.RegisterActivity(&services, charge, func(_ context.Context, in svcOrder) (string, error) { return "charged:" + in.OrderID, nil }),
	); err != nil {
		t.Fatal(err)
	}
	runServiceWorker(t, &services, worker.Config{Endpoint: endpoint, Token: token, Namespace: target, TaskQueue: serviceQueue, WorkerID: serviceQueue})

	invoice := dw.ServiceOperation[svcOrder, svcReceipt]("pay", "invoices", "invoice")
	inTarget := workflow.ServiceOperationOptions{Namespace: target}
	caller := dw.Workflow[svcCase, string]("fixture.service-caller")
	var callers worker.Registry
	if err := worker.RegisterWorkflow(&callers, caller, func(ctx workflow.Context, in svcCase) (string, error) {
		switch in.Case {
		case "start":
			result, err := workflow.CallServiceOperation(ctx, invoice, svcOrder{OrderID: "o-1", Amount: 12}, inTarget)
			return fmt.Sprintf("%s/%d completed=%t %s", result.Value.Number, result.Value.Amount, result.Completed, result.BindingKind), err
		case "signal-update":
			options := inTarget
			options.TargetWorkflowID = in.Target
			total, err := workflow.CallServiceOperation(ctx, dw.ServiceOperation[svcAdjustment, int64]("pay", "invoices", "adjust"), svcAdjustment{Delta: 5}, options)
			if err != nil {
				return "", err
			}
			signalled, err := workflow.CallServiceOperation(ctx, dw.ServiceOperation[svcApproval, dw.Unit]("pay", "invoices", "approve"), svcApproval{By: "caller"}, options)
			return fmt.Sprintf("total=%d %s signal=%s", total.Value, total.BindingKind, signalled.Status), err
		case "activity":
			result, err := workflow.CallServiceOperation(ctx, dw.ServiceOperation[svcOrder, string]("pay", "invoices", "charge"), svcOrder{OrderID: "o-3"}, inTarget)
			return result.Value + " " + result.BindingKind, err
		case "failure":
			var types []string
			for _, name := range []string{"decline", "notify", "missing"} {
				_, err := workflow.CallServiceOperation(ctx, dw.ServiceOperation[svcOrder, svcReceipt]("pay", "invoices", name), svcOrder{OrderID: "o-4"}, inTarget)
				var failed *workflow.ServiceOperationError
				if !errors.As(err, &failed) {
					return "", fmt.Errorf("%s: %v", name, err)
				}
				types = append(types, failed.Type)
			}
			return strings.Join(types, ","), nil
		case "accepted":
			options := inTarget
			options.WaitFor = workflow.ServiceOperationWaitAccepted
			result, err := workflow.CallServiceOperation(ctx, invoice, svcOrder{OrderID: "o-5"}, options)
			return fmt.Sprintf("completed=%t status=%s id=%t", result.Completed, result.Status, result.ServiceCallID != ""), err
		case "cancel", "restart":
			future, err := workflow.PrepareServiceOperation(dw.ServiceOperation[svcOrder, svcReceipt]("pay", "invoices", "hold"), svcOrder{OrderID: in.Case}, inTarget)
			if err != nil {
				return "", err
			}
			result, err := future.Get(ctx)
			return result.Value.Number, err
		}
		return "", fmt.Errorf("unknown case %q", in.Case)
	}); err != nil {
		t.Fatal(err)
	}
	callerConfig := worker.Config{Endpoint: endpoint, Token: token, TaskQueue: callerQueue, WorkerID: callerQueue + "-a"}
	stopCaller := runServiceWorker(t, &callers, callerConfig)
	targets, err := client.New(client.Config{Endpoint: endpoint, Token: token, Namespace: target})
	if err != nil {
		t.Fatal(err)
	}
	start := func(name, targetID string) *client.Handle[string] {
		handle, err := client.Start(ctx, sdk, caller, client.StartOptions{WorkflowID: "service-" + name + "-" + suffix, TaskQueue: callerQueue}, svcCase{Case: name, Target: targetID})
		if err != nil {
			t.Fatal(err)
		}
		return handle
	}
	// waitForCall returns the started call's linked target from the
	// caller-history surface.
	waitForCall := func(handle *client.Handle[string]) (string, string) {
		for {
			for _, call := range nexusOperations(ctx, t, endpoint, token, handle.WorkflowID) {
				if call.Status == "started" && call.LinkedID != "" {
					return call.LinkedID, call.LinkedRun
				}
			}
			select {
			case <-ctx.Done():
				t.Fatal("the call never started")
			case <-time.After(200 * time.Millisecond):
			}
		}
	}

	for name, want := range map[string]string{
		"start":    "INV-o-1/12 completed=true workflow_run",
		"activity": "charged:o-3 activity_execution",
		"failure":  "CardDeclined,invocable_carrier_unavailable,unknown_target",
		"accepted": "completed=false status=started id=true",
	} {
		if got, err := start(name, "").Result(ctx); err != nil || got != want {
			t.Errorf("%s = %q, %v; want %q", name, got, err, want)
		}
	}

	ledger, err := client.Start(ctx, targets, ledgerFlow, client.StartOptions{WorkflowID: "ledger-" + suffix, TaskQueue: serviceQueue}, svcOrder{Amount: 100})
	if err != nil {
		t.Fatal(err)
	}
	waitForStatus(ctx, t, ledger, dw.RunStatusWaiting)
	if got, err := start("signal-update", ledger.WorkflowID).Result(ctx); err != nil || got != "total=105 workflow_update signal=completed" {
		t.Errorf("signal-update = %q, %v", got, err)
	}
	if got, err := ledger.Result(ctx); err != nil || got != "total=105 by=caller" {
		t.Errorf("ledger = %q, %v", got, err)
	}

	cancelled := start("cancel", "")
	waitForCall(cancelled)
	if _, err := cancelled.RequestCancellation(ctx, client.CancellationOptions{Reason: "caller stops", CleanupTimeout: time.Minute}); err != nil {
		t.Fatal(err)
	}
	if _, err := cancelled.Result(ctx); err == nil {
		t.Error("the cancelled caller completed")
	}
	waitForStatus(ctx, t, cancelled, dw.RunStatusCancelled)

	restarted := start("restart", "")
	targetID, targetRun := waitForCall(restarted)
	stopCaller()
	held, err := client.SelectRun[svcReceipt](targets, targetID, targetRun)
	if err != nil {
		t.Fatal(err)
	}
	if err := client.Signal(ctx, held, release, svcApproval{By: "operator"}); err != nil {
		t.Fatal(err)
	}
	if _, err := held.Result(ctx); err != nil {
		t.Fatal(err)
	}
	callerConfig.WorkerID = callerQueue + "-b"
	runServiceWorker(t, &callers, callerConfig)
	if got, err := restarted.Result(ctx); err != nil || got != "HELD-restart-operator" {
		t.Errorf("restart = %q, %v", got, err)
	}
}

type nexusOperation struct {
	Status    string `json:"status"`
	LinkedID  string `json:"linked_workflow_instance_id"`
	LinkedRun string `json:"linked_workflow_run_id"`
}

// nexusOperations reads the caller's GET /api/workflows/{id}/nexus-operations.
func nexusOperations(ctx context.Context, t *testing.T, endpoint, token, workflowID string) []nexusOperation {
	t.Helper()
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint+"/api/workflows/"+workflowID+"/nexus-operations", nil)
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Authorization", "Bearer "+token)
	request.Header.Set("Accept", "application/json")
	request.Header.Set("X-Namespace", "default")
	request.Header.Set("X-Durable-Workflow-Control-Plane-Version", "2")
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	var body struct {
		Operations []nexusOperation `json:"nexus_operations"`
	}
	if response.StatusCode == http.StatusOK {
		if err := json.NewDecoder(response.Body).Decode(&body); err != nil {
			t.Fatal(err)
		}
	}
	return body.Operations
}
