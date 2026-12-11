// Package dwlaravel registers Durable Workflow clients and workers in Laravel Go.
package dwlaravel

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"

	"go.durable-workflow.com/sdk/client"
	"go.durable-workflow.com/sdk/integrations/laravel/internal/testclient"
	"go.durable-workflow.com/sdk/worker"
	laravel "go.laravel.com"
	laravelconfig "go.laravel.com/config"
)

var errTestRuntime = errors.New("Durable Workflow runtime access in APP_ENV=testing requires AllowRuntimeInTests and a test Server")

type integration struct {
	register  func(*worker.Registry) error
	configure []func(*Config)
}

type runtimeClient struct {
	client          *client.Client
	testClient      *testclient.Slot
	taskQueue       string
	blocked         bool
	localCredential bool
	localNotice     sync.Once
}

// New creates a Laravel package. Register binds workflows and activities to a
// fresh SDK registry. Optional configuration functions run after environment
// defaults have been read, so values they set take precedence. They can read
// other variables, including those in .env, through [Config.Env].
func New(register func(*worker.Registry) error, configure ...func(*Config)) laravel.Package {
	return &integration{register: register, configure: configure}
}

func (p *integration) Register(app *laravel.Registrar) error {
	cfg := readConfig(app.Env())
	for _, configure := range p.configure {
		configure(&cfg)
	}
	if err := app.Env().Err(); err != nil {
		return err
	}
	if err := cfg.validate(); err != nil {
		return err
	}
	if _, err := p.registry(); err != nil {
		return err
	}
	environment := app.Config().App.Env
	cfg, localCredential := cfg.withLocalCredential(environment)
	control, err := client.New(client.Config{
		Endpoint: cfg.RuntimeURL, Namespace: cfg.Namespace,
		Token: credential(cfg.ClientToken, cfg.Token), HTTPClient: cfg.httpClient(),
	})
	if err != nil {
		return fmt.Errorf("configure Durable Workflow client: %w", err)
	}
	blocked := environment == laravelconfig.Testing && !cfg.AllowRuntimeInTests
	testClient := &testclient.Slot{
		Allowed: environment == laravelconfig.Testing, Namespace: cfg.Namespace, Registry: p.registry,
	}
	app.Services(&runtimeClient{
		client: control, testClient: testClient, taskQueue: cfg.TaskQueue,
		blocked: blocked, localCredential: localCredential,
	})
	app.Services(testClient)
	app.Commands(&workCommand{
		cfg: cfg, registry: p.registry, blocked: blocked, localCredential: localCredential,
		shutdownTimeout: app.Config().Server.ShutdownTimeout,
	})
	if cfg.SignalRoutes {
		return registerSignalRoutes(app)
	}
	return nil
}

func (p *integration) registry() (*worker.Registry, error) {
	var registry worker.Registry
	if p.register != nil {
		if err := p.register(&registry); err != nil {
			return nil, fmt.Errorf("register Durable Workflow handlers: %w", err)
		}
	}
	if _, err := registry.HandlerTypes(); err != nil {
		return nil, fmt.Errorf("register Durable Workflow handlers: %w", err)
	}
	return &registry, nil
}

// Client returns the control-plane client associated with a Laravel request or
// command. The context must belong to an application that registered New.
func Client(ctx context.Context) (*client.Client, error) {
	return laravel.ServicesOf[*runtimeClient](ctx).resolve(ctx)
}

func (service *runtimeClient) resolve(ctx context.Context) (*client.Client, error) {
	if fake := service.testClient.Client.Load(); fake != nil {
		return fake, nil
	}
	if service.blocked {
		return nil, fmt.Errorf("%w, or install a client fake with dwlaraveltest.New", errTestRuntime)
	}
	if service.localCredential {
		service.localNotice.Do(func() {
			slog.InfoContext(ctx, "Using the Durable Workflow local development credential")
		})
	}
	return service.client, nil
}
