package workflow

import (
	"strings"
	"testing"
	"time"

	"go.durable-workflow.com/sdk"
)

type serviceTestOrder struct{ OrderID string }

func TestServiceOperationValidatesTheCall(t *testing.T) {
	valid := durableworkflow.ServiceOperation[serviceTestOrder, string]("pay", "invoices", "create")
	for name, ref := range map[string]durableworkflow.ServiceOperationRef[serviceTestOrder, string]{
		"empty endpoint":   durableworkflow.ServiceOperation[serviceTestOrder, string]("", "invoices", "create"),
		"padded service":   durableworkflow.ServiceOperation[serviceTestOrder, string]("pay", " invoices", "create"),
		"control in name":  durableworkflow.ServiceOperation[serviceTestOrder, string]("pay", "invoices", "cre\nate"),
		"long operation":   durableworkflow.ServiceOperation[serviceTestOrder, string]("pay", "invoices", strings.Repeat("o", 256)),
		"invalid encoding": durableworkflow.ServiceOperation[serviceTestOrder, string]("pay", "invoices", "\xff"),
	} {
		if _, err := serviceOperation(ref, serviceTestOrder{}, ServiceOperationOptions{}); err == nil {
			t.Errorf("%s: call accepted", name)
		}
	}
	if _, err := serviceOperation(durableworkflow.ServiceOperation[string, string]("pay", "invoices", "create"), "order", ServiceOperationOptions{}); err == nil {
		t.Error("a non-struct request was accepted")
	}
	operation, err := serviceOperation(valid, serviceTestOrder{OrderID: "o-1"}, ServiceOperationOptions{
		WaitTimeout: time.Minute, Metadata: map[string]string{"b": "2", "a": "1"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if operation.Mode != "sync" || operation.WaitFor != "completed" || *operation.WaitTimeoutSeconds != 60 ||
		string(operation.Metadata) != `{"a":"1","b":"2","caller_sdk_language":"sdk-go"}` || operation.Labels != nil {
		t.Fatalf("operation = %+v", operation)
	}
}

func TestServiceOperationErrorText(t *testing.T) {
	err := &ServiceOperationError{Endpoint: "pay", Service: "invoices", Operation: "notify",
		Type: ServiceOperationInvocableCarrierUnavailable, Message: "no carrier"}
	if got := err.Error(); got != "service operation pay/invoices/notify failed (invocable_carrier_unavailable): no carrier" {
		t.Fatalf("error = %q", got)
	}
	cancelled := &ServiceOperationError{Endpoint: "pay", Service: "invoices", Operation: "hold", Cancelled: true, Type: ServiceOperationCancelled}
	if got := cancelled.Error(); got != "service operation pay/invoices/hold was cancelled (service_call_cancelled)" {
		t.Fatalf("error = %q", got)
	}
}
