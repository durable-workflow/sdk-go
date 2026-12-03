package worker

import (
	"errors"
	"testing"
	"time"

	"github.com/durable-workflow/sdk-go"
	"github.com/durable-workflow/sdk-go/avro"
	"github.com/durable-workflow/sdk-go/internal/workflowcontext"
	"github.com/durable-workflow/sdk-go/workflow"
)

type fixtureContextKey struct{}

func registerInvoiceWorkflow(t *testing.T, registry *Registry) durableworkflow.WorkflowRef[input, string] {
	t.Helper()

	ref := durableworkflow.Workflow[input, string]("billing.invoice")
	main := func(ctx workflow.Context, in input) (string, error) { return in.Value, nil }
	if err := RegisterWorkflow(registry, ref, main, "billing.invoice.legacy"); err != nil {
		t.Fatal(err)
	}

	approve := durableworkflow.Signal[input]("approve")
	if err := RegisterSignal(registry, ref, approve, func(workflow.Context, input) error { return nil }); err != nil {
		t.Fatal(err)
	}
	status := durableworkflow.Query[input, string]("status")
	if err := RegisterQuery(registry, ref, status, func(ctx workflow.ReadOnlyContext, in input) (string, error) {
		tag, _ := ctx.Value(fixtureContextKey{}).(string)
		return tag + in.Value, nil
	}); err != nil {
		t.Fatal(err)
	}
	address := durableworkflow.Update[input, string]("address")
	if err := RegisterUpdate(registry, ref, address, main); err != nil {
		t.Fatal(err)
	}
	return ref
}

func TestWorkflowCommandsShareTheAuthoredDeclarationAcrossAliases(t *testing.T) {
	t.Parallel()

	var registry Registry
	ref := registerInvoiceWorkflow(t, &registry)
	entry := registry.workflows["billing.invoice.legacy"]
	if entry == nil || registry.workflows[ref.Name()] != entry {
		t.Fatal("workflow alias did not retain the original declaration")
	}
	origin := time.Date(2026, 12, 2, 18, 0, 0, 0, time.UTC)
	context := workflow.WithValue(workflowcontext.New(origin), fixtureContextKey{}, "child:")
	view := context.ReadOnly()
	if !view.Now().Equal(origin) || !context.Now().Equal(origin) {
		t.Fatalf("workflow clock changed: workflow=%s read-only=%s", context.Now(), view.Now())
	}
	frame, err := avro.Marshal(input{Value: "approved"})
	if err != nil {
		t.Fatal(err)
	}
	result, err := entry.queries["status"].call(view, frame)
	if err != nil {
		t.Fatal(err)
	}
	var got string
	if err := avro.Unmarshal(result, &got); err != nil || got != "child:approved" {
		t.Fatalf("read-only callback returned %q, %v", got, err)
	}
}

func TestDuplicateWorkflowCommandPreservesTheOriginalHandler(t *testing.T) {
	t.Parallel()

	var registry Registry
	ref := registerInvoiceWorkflow(t, &registry)
	status := durableworkflow.Query[input, string]("status")
	err := RegisterQuery(&registry, ref, status, func(workflow.ReadOnlyContext, input) (string, error) {
		return "replacement", nil
	})
	var refused *RegistrationError
	if !errors.As(err, &refused) || refused.Kind != "query" || refused.Original == nil || *refused.Original == refused.Site {
		t.Fatalf("duplicate command must identify both registration sites: %v", err)
	}
	original := registry.workflows[ref.Name()].queries[status.Name()]
	if original.site != *refused.Original {
		t.Fatal("duplicate command changed the registered handler")
	}
	if _, err := registry.declaration(); !errors.Is(err, refused) {
		t.Fatalf("refused command must block startup, got %v", err)
	}
}

func TestNilRegistryRefusesWorkflowRegistration(t *testing.T) {
	var registry *Registry
	ref := durableworkflow.Workflow[input, string]("billing.invoice")
	handler := func(workflow.Context, input) (string, error) { return "", nil }
	if err := RegisterWorkflow(registry, ref, handler); err == nil {
		t.Error("nil registry accepted a workflow")
	}
	update := durableworkflow.Update[input, string]("address")
	if err := RegisterUpdate(registry, ref, update, handler); err == nil {
		t.Error("nil registry accepted a workflow command")
	}
	if _, err := registry.declaration(); err == nil {
		t.Error("nil registry supplied a worker declaration")
	}
}

func TestWorkflowRegistryRefusesNamesChangedByServerTrimming(t *testing.T) {
	handler := func(workflow.Context, input) (string, error) { return "", nil }
	for _, names := range [][2]string{
		{" billing.invoice", ""},
		{"billing.invoice", "billing.alias "},
	} {
		var registry Registry
		ref := durableworkflow.Workflow[input, string](names[0])
		var aliases []string
		if names[1] != "" {
			aliases = append(aliases, names[1])
		}
		var refused *RegistrationError
		err := RegisterWorkflow(&registry, ref, handler, aliases...)
		if !errors.As(err, &refused) || refused.Kind != "workflow" || refused.reason != "workflow name has surrounding whitespace" {
			t.Fatalf("unexpected workflow-name refusal: %v", err)
		}
	}
	var registry Registry
	ref := registerInvoiceWorkflow(t, &registry)
	bad := durableworkflow.Update[input, string](" address")
	var refused *RegistrationError
	err := RegisterUpdate(&registry, ref, bad, handler)
	if !errors.As(err, &refused) || refused.Kind != "update" || refused.reason != "command name has surrounding whitespace" {
		t.Fatalf("unexpected command-name refusal: %v", err)
	}
}

func TestRegisterCommandRequiresItsTargetWorkflow(t *testing.T) {
	var registry Registry
	ref := durableworkflow.Workflow[input, string]("billing.invoice")
	update := durableworkflow.Update[input, string]("address")
	err := RegisterUpdate(&registry, ref, update, func(workflow.Context, input) (string, error) { return "", nil })
	var refused *RegistrationError
	if !errors.As(err, &refused) || refused.Kind != "update" || refused.reason != "target workflow is not registered" {
		t.Fatalf("unregistered command target: %v", err)
	}
}
