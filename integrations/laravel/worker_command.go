package dwlaravel

import (
	"context"
	"crypto/rand"
	"errors"
	"flag"
	"fmt"
	"net/http"

	"go.durable-workflow.com/sdk/client"
	"go.durable-workflow.com/sdk/worker"
	"go.laravel.com/console"
)

type workCommand struct {
	cfg             Config
	registry        func() (*worker.Registry, error)
	blocked         bool
	localCredential bool
	queue           string
	workerID        string
}

func (*workCommand) Name() string { return "durable-workflow:work" }

func (*workCommand) Description() string { return "Run the Durable Workflow worker" }

func (*workCommand) LongRunning() bool { return true }

func (c *workCommand) Flags(flags *flag.FlagSet) {
	flags.StringVar(&c.queue, "queue", c.cfg.TaskQueue, "Durable Workflow task queue")
	flags.StringVar(&c.workerID, "worker-id", c.cfg.WorkerID, "Durable Workflow worker identifier")
}

func (c *workCommand) Run(ctx context.Context, terminal *console.Console) error {
	if c.blocked {
		return errTestRuntime
	}
	if !validName(c.queue) {
		return invalidName("--queue or " + queueVariable)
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
	if c.localCredential {
		terminal.Info("Using the Durable Workflow local development credential")
	}
	terminal.Infof("Starting Durable Workflow worker on queue %s in namespace %s", c.queue, c.cfg.Namespace)
	runner := worker.New(registry, worker.RegistrationConfig{
		Endpoint: c.cfg.RuntimeURL, Namespace: c.cfg.Namespace, TaskQueue: c.queue, WorkerID: workerID,
		Token: credential(c.cfg.WorkerToken, c.cfg.Token), HTTPClient: c.cfg.httpClient(),
	})
	err = runner.Run(ctx)
	if ctx.Err() != nil && errors.Is(err, ctx.Err()) {
		return runner.Stop(context.WithoutCancel(ctx))
	}
	return workerError(err)
}

func workerError(err error) error {
	var refusal *client.Error
	if !errors.As(err, &refusal) {
		return err
	}
	switch {
	case refusal.StatusCode == http.StatusUnauthorized || refusal.StatusCode == http.StatusForbidden:
		return fmt.Errorf("%w; check DURABLE_WORKFLOW_WORKER_TOKEN or DURABLE_WORKFLOW_TOKEN", err)
	case refusal.Code == "request_failed":
		return fmt.Errorf("%w; start dw server:start-dev or set %s", err, runtimeVariable)
	default:
		return err
	}
}
