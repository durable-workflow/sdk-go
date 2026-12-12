package worker

import (
	"context"
	"errors"
	"path/filepath"
	"slices"
	"testing"

	"go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/worker/internal/registrationtest/alpha"
	"go.durable-workflow.com/sdk/worker/internal/registrationtest/beta"
)

type input = struct{ Value string }

func TestActivityNamesDoNotDependOnGoSymbols(t *testing.T) {
	t.Parallel()

	var registry Registry
	if err := RegisterActivityWithOptions(&registry, durableworkflow.Activity[input, string]("billing.alpha"), alpha.Run, ActivityRegistrationOptions{Aliases: []string{"billing.legacy"}}); err != nil {
		t.Fatal(err)
	}
	if err := RegisterActivity(&registry, durableworkflow.Activity[input, string]("billing.beta"), beta.Run); err != nil {
		t.Fatal(err)
	}
	names, err := registry.ActivityTypes()
	wantNames := []string{"billing.alpha", "billing.beta", "billing.legacy"}
	if err != nil || !slices.Equal(names, wantNames) {
		t.Fatalf("advertised names = %v, %v. Want %v", names, err, wantNames)
	}
	assertActivityResult(t, &registry, "billing.alpha", "alpha:input")
	assertActivityResult(t, &registry, "billing.beta", "beta:input")
	assertActivityResult(t, &registry, "billing.legacy", "alpha:input")
}

func TestActivityAliasCollisionPreservesRegistryAndRefusesStartup(t *testing.T) {
	t.Parallel()

	var registry Registry
	if err := RegisterActivityWithOptions(&registry, durableworkflow.Activity[input, string]("billing.charge"), alpha.Run, ActivityRegistrationOptions{Aliases: []string{"billing.legacy"}}); err != nil {
		t.Fatal(err)
	}
	err := RegisterActivityWithOptions(&registry, durableworkflow.Activity[input, string]("billing.new"), beta.Run, ActivityRegistrationOptions{Aliases: []string{"billing.extra", "billing.legacy"}})

	var refused *RegistrationError
	if !errors.As(err, &refused) || refused.Original == nil {
		t.Fatalf("expected a structured collision with both sites, got %v", err)
	}
	if refused.Name != "billing.legacy" ||
		filepath.Base(refused.Site.File) != "registry_test.go" ||
		refused.Site.File != refused.Original.File ||
		refused.Site.Line <= refused.Original.Line {
		t.Fatalf("wrong collision identity or sites: %+v", refused)
	}
	if len(registry.activities) != 2 {
		t.Fatalf("collision changed registered names: %d entries", len(registry.activities))
	}
	assertActivityResult(t, &registry, "billing.charge", "alpha:input")
	assertActivityResult(t, &registry, "billing.legacy", "alpha:input")

	if names, err := registry.ActivityTypes(); names != nil || !errors.Is(err, refused) {
		t.Fatalf("failed registry returned startup names %v and error %v", names, err)
	}
	var other Registry
	if err := RegisterActivity(&other, durableworkflow.Activity[input, string]("billing.charge"), beta.Run); err != nil {
		t.Fatal(err)
	}
	assertActivityResult(t, &other, "billing.charge", "beta:input")
}

type prefixer string

func (p prefixer) run(_ context.Context, in input) (string, error) {
	return string(p) + in.Value, nil
}

func identity[T any](_ context.Context, in T) (T, error) {
	return in, nil
}

func TestActivityRegistrationRequiresExplicitNames(t *testing.T) {
	t.Parallel()

	closure := func(_ context.Context, in input) (input, error) {
		return input{Value: "closed:" + in.Value}, nil
	}
	for label, handler := range map[string]func(context.Context, input) (input, error){
		"billing.closure": closure,
		"billing.generic": identity[input],
	} {
		t.Run(label, func(t *testing.T) {
			var registry Registry
			if err := RegisterActivity(&registry, durableworkflow.Activity[input, input](label), handler); err != nil {
				t.Fatal(err)
			}
			err := RegisterActivity(&registry, durableworkflow.Activity[input, input](""), handler)
			var refused *RegistrationError
			if !errors.As(err, &refused) || refused.Name != "" || refused.Site.Line == 0 {
				t.Fatalf("unnamed function was not rejected at call site: %v", err)
			}
		})
	}

	var registry Registry
	if err := RegisterActivity(&registry, durableworkflow.Activity[input, string]("billing.method"), prefixer("method:").run); err != nil {
		t.Fatal(err)
	}
	assertActivityResult(t, &registry, "billing.method", "method:input")
}

func TestActivityRegistrationRejectsPrimaryAndIntraRegistrationCollisions(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		aliases []string
	}{
		{name: "billing.primary"},
		{name: "billing.alias"},
		{name: "billing.new", aliases: []string{"billing.new"}},
		{name: "billing.new", aliases: []string{"billing.extra", "billing.extra"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			var registry Registry
			if err := RegisterActivityWithOptions(&registry, durableworkflow.Activity[input, string]("billing.primary"), alpha.Run, ActivityRegistrationOptions{Aliases: []string{"billing.alias"}}); err != nil {
				t.Fatal(err)
			}
			err := RegisterActivityWithOptions(&registry, durableworkflow.Activity[input, string](test.name), beta.Run, ActivityRegistrationOptions{Aliases: test.aliases})
			var refused *RegistrationError
			if !errors.As(err, &refused) || refused.Original == nil || len(registry.activities) != 2 {
				t.Fatalf("expected a collision and unchanged names, got %v", err)
			}
		})
	}
}

func TestActivityRegistrationRejectsInvalidInputAndNilHandler(t *testing.T) {
	t.Parallel()

	var invalidInput Registry
	scalar := func(_ context.Context, in string) (string, error) { return in, nil }
	err := RegisterActivity(&invalidInput, durableworkflow.Activity[string, string]("billing.scalar"), scalar)
	var refused *RegistrationError
	if !errors.As(err, &refused) || len(invalidInput.activities) != 0 {
		t.Fatalf("invalid input registration returned %v", err)
	}

	var nilHandler Registry
	err = RegisterActivity(&nilHandler, durableworkflow.Activity[input, string]("billing.missing"), nil)
	if !errors.As(err, &refused) || len(nilHandler.activities) != 0 {
		t.Fatalf("nil handler registration returned %v", err)
	}
}

func assertActivityResult(t *testing.T, registry *Registry, name, want string) {
	t.Helper()

	handler, ok := registry.activities[name]
	if !ok {
		t.Fatalf("no activity for %q", name)
	}
	frame, err := avro.Marshal(input{Value: "input"})
	if err != nil {
		t.Fatal(err)
	}
	response, err := handler.call(context.Background(), frame)
	if err != nil {
		t.Fatal(err)
	}
	var got string
	if err := avro.Unmarshal(response, &got); err != nil || got != want {
		t.Fatalf("%s returned %q, %v. Want %q", name, got, err, want)
	}
}

func TestNilRegistryReturnsAnError(t *testing.T) {
	var registry *Registry
	if err := RegisterActivity(registry, durableworkflow.Activity[input, string]("example"), alpha.Run); err == nil {
		t.Error("nil registry accepted a handler")
	}
	if _, err := registry.ActivityTypes(); err == nil {
		t.Error("nil registry advertised activity types")
	}
}
