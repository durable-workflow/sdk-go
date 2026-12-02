package worker

import (
	"context"
	"errors"
	"maps"
	"runtime"
	"strings"

	"github.com/durable-workflow/sdk-go"
	"github.com/durable-workflow/sdk-go/workflow"
)

type registeredWorkflow struct {
	main    registeredHandler[workflow.Context]
	signals map[string]registeredHandler[workflow.Context]
	queries map[string]registeredHandler[workflow.ReadOnlyContext]
	updates map[string]registeredHandler[workflow.Context]
}

// RegisterWorkflow binds a workflow type and its optional aliases to a handler.
func RegisterWorkflow[In, Out any](
	registry *Registry,
	ref durableworkflow.WorkflowRef[In, Out],
	handler func(workflow.Context, In) (Out, error),
	aliases ...string,
) error {
	if registry == nil {
		return errors.New("register workflow requires a registry")
	}
	_, file, line, _ := runtime.Caller(1)
	site := RegistrationSite{File: file, Line: line}
	registry.mu.Lock()
	defer registry.mu.Unlock()

	name := ref.Name()
	if err := checkHandler[In]("workflow", name, site, handler != nil); err != nil {
		return registry.reject(err)
	}
	names := append([]string{name}, aliases...)
	for _, candidate := range names {
		if candidate != strings.Trim(candidate, " \t\n\r\x00\v") {
			return registry.reject(&RegistrationError{
				Kind: "workflow", Name: candidate, Site: site, reason: "workflow name has surrounding whitespace",
			})
		}
	}
	if err := checkNames("workflow", names, site, func(candidate string) (RegistrationSite, bool) {
		entry, ok := registry.workflows[candidate]
		if !ok {
			return RegistrationSite{}, false
		}
		return entry.main.site, true
	}); err != nil {
		return registry.reject(err)
	}

	entry := &registeredWorkflow{
		main:    bindHandler(site, handler),
		signals: make(map[string]registeredHandler[workflow.Context]),
		queries: make(map[string]registeredHandler[workflow.ReadOnlyContext]),
		updates: make(map[string]registeredHandler[workflow.Context]),
	}
	if registry.workflows == nil {
		registry.workflows = make(map[string]*registeredWorkflow)
	}
	for _, candidate := range names {
		registry.workflows[candidate] = entry
	}
	return nil
}

// RegisterSignal binds a signal to a registered workflow.
func RegisterSignal[WI, WO, In any](registry *Registry, target durableworkflow.WorkflowRef[WI, WO], ref durableworkflow.SignalRef[In], handler func(workflow.Context, In) error) error {
	_, file, line, _ := runtime.Caller(1)
	var callback func(workflow.Context, In) (durableworkflow.Unit, error)
	if handler != nil {
		callback = func(ctx workflow.Context, in In) (durableworkflow.Unit, error) {
			return durableworkflow.Unit{}, handler(ctx, in)
		}
	}
	return registerCommand(registry, target.Name(), ref.Name(), "signal", RegistrationSite{File: file, Line: line}, callback,
		func(entry *registeredWorkflow) map[string]registeredHandler[workflow.Context] { return entry.signals })
}

// RegisterQuery binds a query to a registered workflow's read-only context.
func RegisterQuery[WI, WO, In, Out any](registry *Registry, target durableworkflow.WorkflowRef[WI, WO], ref durableworkflow.QueryRef[In, Out], handler func(workflow.ReadOnlyContext, In) (Out, error)) error {
	_, file, line, _ := runtime.Caller(1)
	return registerCommand(registry, target.Name(), ref.Name(), "query", RegistrationSite{File: file, Line: line}, handler,
		func(entry *registeredWorkflow) map[string]registeredHandler[workflow.ReadOnlyContext] {
			return entry.queries
		})
}

// RegisterUpdate binds an update to a registered workflow.
func RegisterUpdate[WI, WO, In, Out any](registry *Registry, target durableworkflow.WorkflowRef[WI, WO], ref durableworkflow.UpdateRef[In, Out], handler func(workflow.Context, In) (Out, error)) error {
	_, file, line, _ := runtime.Caller(1)
	return registerCommand(registry, target.Name(), ref.Name(), "update", RegistrationSite{File: file, Line: line}, handler,
		func(entry *registeredWorkflow) map[string]registeredHandler[workflow.Context] { return entry.updates })
}

func registerCommand[C, In, Out any](
	registry *Registry,
	workflowType, name, kind string,
	site RegistrationSite,
	handler func(C, In) (Out, error),
	handlers func(*registeredWorkflow) map[string]registeredHandler[C],
) error {
	if registry == nil {
		return errors.New("register workflow command requires a registry")
	}
	registry.mu.Lock()
	defer registry.mu.Unlock()

	entry, ok := registry.workflows[workflowType]
	if !ok {
		return registry.reject(&RegistrationError{Kind: kind, Name: name, Site: site, reason: "target workflow is not registered"})
	}
	if err := checkHandler[In](kind, name, site, handler != nil); err != nil {
		return registry.reject(err)
	}
	commands := handlers(entry)
	if name != strings.Trim(name, " \t\n\r\x00\v") {
		return registry.reject(&RegistrationError{Kind: kind, Name: name, Site: site, reason: "command name has surrounding whitespace"})
	}
	if err := checkNames(kind, []string{name}, site, func(candidate string) (RegistrationSite, bool) {
		previous, ok := commands[candidate]
		return previous.site, ok
	}); err != nil {
		return registry.reject(err)
	}
	commands[name] = bindHandler(site, handler)
	return nil
}

type commandContract struct {
	Signals []string `json:"signals"`
	Queries []string `json:"queries"`
	Updates []string `json:"updates"`
}

type registryDeclaration struct {
	Activities       []string
	Workflows        []string
	Commands         map[string]commandContract
	ActivityHandlers map[string]registeredHandler[context.Context]
	WorkflowHandlers map[string]registeredHandler[workflow.Context]
	QueryHandlers    map[string]map[string]registeredHandler[workflow.ReadOnlyContext]
}

func (registry *Registry) declaration() (registryDeclaration, error) {
	if registry == nil {
		return registryDeclaration{}, errors.New("worker registration requires a registry")
	}
	registry.mu.RLock()
	defer registry.mu.RUnlock()

	if registry.firstError != nil {
		return registryDeclaration{}, registry.firstError
	}
	declaration := registryDeclaration{
		Activities:       sortedNames(registry.activities),
		Workflows:        sortedNames(registry.workflows),
		Commands:         make(map[string]commandContract, len(registry.workflows)),
		ActivityHandlers: maps.Clone(registry.activities),
		WorkflowHandlers: make(map[string]registeredHandler[workflow.Context], len(registry.workflows)),
		QueryHandlers:    make(map[string]map[string]registeredHandler[workflow.ReadOnlyContext]),
	}
	for name, entry := range registry.workflows {
		declaration.WorkflowHandlers[name] = entry.main
		if len(entry.queries) > 0 {
			declaration.QueryHandlers[name] = maps.Clone(entry.queries)
		}
		declaration.Commands[name] = commandContract{
			Signals: sortedNames(entry.signals),
			Queries: sortedNames(entry.queries),
			Updates: sortedNames(entry.updates),
		}
	}
	return declaration, nil
}
