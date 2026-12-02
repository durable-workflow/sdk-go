// Package worker registers handlers for Durable Workflow tasks.
package worker

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"runtime"
	"slices"
	"sync"

	"github.com/durable-workflow/sdk-go"
	"github.com/durable-workflow/sdk-go/avro"
	"github.com/durable-workflow/sdk-go/internal/names"
)

// RegistrationSite identifies the call to a registration function.
type RegistrationSite struct {
	File string
	Line int
}

// String returns the source file and line of the registration call.
func (site RegistrationSite) String() string {
	return fmt.Sprintf("%s:%d", site.File, site.Line)
}

// RegistrationError describes a refused registration. On a collision,
// Original identifies the registration that already owns the name.
type RegistrationError struct {
	Name     string
	Site     RegistrationSite
	Original *RegistrationSite
	reason   string
}

func (err *RegistrationError) Error() string {
	if err.Original != nil {
		return fmt.Sprintf("activity registration %q at %s collides with %s", err.Name, err.Site, err.Original)
	}
	return fmt.Sprintf("activity registration %q at %s: %s", err.Name, err.Site, err.reason)
}

type activity struct {
	site RegistrationSite
	call func(context.Context, []byte) ([]byte, error)
}

// Registry holds the handlers for one worker. Its zero value is ready to use.
// Use a fresh registry to correct a refused registration before startup.
type Registry struct {
	mu         sync.RWMutex
	activities map[string]activity
	firstError *RegistrationError
}

// RegisterActivity binds an activity and its optional aliases to a handler.
// The input type must be a struct. A refusal preserves all registered
// handlers and prevents the registry from supplying a startup declaration.
func RegisterActivity[In, Out any](
	registry *Registry,
	ref durableworkflow.ActivityRef[In, Out],
	handler func(context.Context, In) (Out, error),
	aliases ...string,
) error {
	if registry == nil {
		return errors.New("register activity requires a registry")
	}
	_, file, line, _ := runtime.Caller(1)
	site := RegistrationSite{File: file, Line: line}
	name := ref.Name()

	registry.mu.Lock()
	defer registry.mu.Unlock()

	if reflect.TypeFor[In]().Kind() != reflect.Struct {
		return registry.reject(&RegistrationError{Name: name, Site: site, reason: "input type must be a struct"})
	}
	if handler == nil {
		return registry.reject(&RegistrationError{Name: name, Site: site, reason: "handler is nil"})
	}

	candidates := append([]string{name}, aliases...)
	seen := make(map[string]struct{}, len(candidates))
	for _, candidate := range candidates {
		if !names.Valid(candidate) {
			return registry.reject(&RegistrationError{
				Name:   candidate,
				Site:   site,
				reason: "an explicit UTF-8 wire name of 1 to 255 bytes is required",
			})
		}
		if existing, ok := registry.activities[candidate]; ok {
			return registry.reject(&RegistrationError{Name: candidate, Site: site, Original: &existing.site})
		}
		if _, ok := seen[candidate]; ok {
			return registry.reject(&RegistrationError{Name: candidate, Site: site, Original: &site})
		}
		seen[candidate] = struct{}{}
	}

	registered := activity{site: site, call: func(ctx context.Context, frame []byte) ([]byte, error) {
		var in In
		if err := avro.Unmarshal(frame, &in); err != nil {
			return nil, err
		}
		out, err := handler(ctx, in)
		if err != nil {
			return nil, err
		}
		return avro.Marshal(out)
	}}
	if registry.activities == nil {
		registry.activities = make(map[string]activity)
	}
	for _, candidate := range candidates {
		registry.activities[candidate] = registered
	}
	return nil
}

func (registry *Registry) reject(err *RegistrationError) error {
	if registry.firstError == nil {
		registry.firstError = err
	}
	return err
}

// ActivityTypes returns the sorted activity names to advertise on startup,
// including aliases. It returns the first registration error if any was refused.
func (registry *Registry) ActivityTypes() ([]string, error) {
	if registry == nil {
		return nil, errors.New("activity types require a registry")
	}
	registry.mu.RLock()
	defer registry.mu.RUnlock()

	if registry.firstError != nil {
		return nil, registry.firstError
	}
	names := make([]string, 0, len(registry.activities))
	for name := range registry.activities {
		names = append(names, name)
	}
	slices.Sort(names)
	return names, nil
}
