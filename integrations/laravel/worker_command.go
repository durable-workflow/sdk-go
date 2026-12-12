package dwlaravel

import (
	"context"
	"crypto/rand"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"go.durable-workflow.com/sdk/client"
	"go.durable-workflow.com/sdk/worker"
	"go.laravel.com/console"
)

type workCommand struct {
	cfg             Config
	registry        func() (*worker.Registry, error)
	blocked         bool
	localCredential bool
	shutdownTimeout time.Duration
	queue           string
	workerID        string
	pollTimeout     int
	supervised      bool
}

func (*workCommand) Name() string { return "durable-workflow:work" }

func (*workCommand) Description() string { return "Run the Durable Workflow worker" }

func (*workCommand) LongRunning() bool { return true }

func (*workCommand) WithTicks() bool { return true }

func (c *workCommand) Signals() []os.Signal {
	if c.supervised {
		return console.ShutdownSignals()
	}
	return nil
}

func (c *workCommand) Flags(flags *flag.FlagSet) {
	flags.StringVar(&c.queue, "queue", c.cfg.TaskQueue, "Durable Workflow task queue")
	flags.StringVar(&c.workerID, "worker-id", c.cfg.WorkerID, "Durable Workflow worker identifier")
	flags.IntVar(&c.pollTimeout, "poll-timeout", c.cfg.PollTimeoutSeconds, "Durable Workflow long poll timeout in seconds (0–60)")
	flags.BoolVar(&c.supervised, "supervised", false, "drain on repeated shutdown signals from a development supervisor")
}

func (c *workCommand) Run(ctx context.Context, terminal *console.Console) error {
	if c.blocked {
		return errTestRuntime
	}
	if !validName(c.queue) {
		return invalidName("--queue or " + queueVariable)
	}
	if c.pollTimeout < 0 || c.pollTimeout > 60 {
		return fmt.Errorf("--poll-timeout or %s must be between 0 and 60 seconds", pollTimeoutVariable)
	}
	workerID := c.workerID
	if workerID == "" {
		workerID = "laravel-go-" + rand.Text()
	}
	if !validName(workerID) {
		return invalidName("--worker-id or " + workerIDVariable)
	}
	registry, err := c.registry()
	if err != nil {
		return err
	}
	configured, err := registry.HandlerTypes()
	if err != nil {
		return err
	}
	if len(configured.Workflows) == 0 && len(configured.Activities) == 0 {
		return errors.New("no workflows or activities are registered. Add them to durable.Register before starting the worker")
	}
	endpoint, err := url.Parse(c.cfg.RuntimeURL)
	if err != nil {
		return fmt.Errorf("invalid %s", runtimeVariable)
	}
	if c.localCredential {
		terminal.Info("Using the Durable Workflow local development credential")
	}
	ctx, stopListening := workerShutdownContext(ctx, terminal.Signals)
	defer stopListening()
	runner := worker.New(registry, worker.Config{
		Endpoint: c.cfg.RuntimeURL, Namespace: c.cfg.Namespace, TaskQueue: c.queue, WorkerID: workerID,
		Token: credential(c.cfg.WorkerToken, c.cfg.Token), HTTPClient: c.cfg.httpClient(),
		PollTimeout: pollTimeout(c.pollTimeout), ShutdownTimeout: c.shutdownTimeout,
		OnRegistered: func(names worker.HandlerTypes) {
			if ctx.Err() == nil {
				terminal.Infof("Registered and polling: runtime=%s namespace=%s queue=%s workflows=[%s] activities=[%s] credential_role=worker.",
					endpoint.Host, c.cfg.Namespace, c.queue, strings.Join(names.Workflows, ", "), strings.Join(names.Activities, ", "))
			}
		},
	})
	err = runner.Run(ctx)
	if ctx.Err() != nil && errors.Is(err, ctx.Err()) {
		return runner.Stop(context.WithoutCancel(ctx))
	}
	return workerError(err)
}

// Air and concurrently can forward more than one signal for one stop action.
// Keep the framework's traps active until the worker finishes its first drain.
func workerShutdownContext(parent context.Context, signals <-chan os.Signal) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(parent)
	if signals != nil {
		go func() {
			select {
			case <-signals:
				cancel()
			case <-ctx.Done():
			}
		}()
	}
	return ctx, cancel
}

func workerError(err error) error {
	var refusal *client.Error
	if !errors.As(err, &refusal) {
		return err
	}
	switch {
	case refusal.StatusCode == http.StatusUnauthorized || refusal.StatusCode == http.StatusForbidden:
		return fmt.Errorf("%w. Check %s or %s", err, workerTokenVariable, sharedTokenVariables[0])
	case refusal.Code == "request_failed":
		return fmt.Errorf("%w. Start dw server:start-dev or set %s", err, runtimeVariable)
	default:
		return err
	}
}

// pollTimeout converts the command's whole-second setting, where zero asks
// for an immediate poll, to the worker's duration.
func pollTimeout(seconds int) time.Duration {
	if seconds == 0 {
		return -1
	}
	return time.Duration(seconds) * time.Second
}
