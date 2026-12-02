package durableworkflow_test

import (
	"fmt"
	"testing"

	"github.com/durable-workflow/sdk-go"
)

type invoiceInput struct {
	OrderID string `json:"order_id"`
}

type invoiceResult struct {
	Number string `json:"number"`
}

func ExampleWorkflow() {
	issueInvoice := durableworkflow.Workflow[invoiceInput, invoiceResult]("billing.issue-invoice")
	fmt.Println(issueInvoice.Name())
	// Output: billing.issue-invoice
}

func TestReferencesCarryExplicitNames(t *testing.T) {
	type named interface{ Name() string }
	tests := []struct {
		ref  named
		name string
	}{
		{durableworkflow.Workflow[invoiceInput, invoiceResult]("billing.issue"), "billing.issue"},
		{durableworkflow.Activity[invoiceInput, invoiceResult]("billing.charge"), "billing.charge"},
		{durableworkflow.Signal[invoiceInput]("memo-received"), "memo-received"},
		{durableworkflow.Query[struct{}, invoiceResult]("status"), "status"},
		{durableworkflow.Update[invoiceInput, invoiceResult]("change-address"), "change-address"},
	}
	for _, test := range tests {
		if got := test.ref.Name(); got != test.name {
			t.Errorf("%T name = %q, want %q", test.ref, got, test.name)
		}
	}
}
