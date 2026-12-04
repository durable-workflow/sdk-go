// Command failure-envelope runs the Go worker and client roles for the shared
// failure envelope matrix.
package main

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"syscall"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/worker"
)

var activity = dw.Activity[dw.Unit, dw.Unit]("conformance.failure.activity")

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string) error {
	if len(args) == 4 && args[0] == "run" {
		return startObserver(ctx, args[1], args[2], args[3])
	}
	if len(args) != 3 || args[0] != "worker" || (args[1] != "activity" && args[1] != "workflow") || args[2] == "" {
		return errors.New("usage: failure-envelope worker activity|workflow <queue> or run <workflow_queue> <activity_queue> <workflow_id>")
	}
	endpoint := os.Getenv("DW_REPLAY_ENDPOINT")
	if endpoint == "" {
		return errors.New("DW_REPLAY_ENDPOINT must name the isolated Server")
	}
	token, err := readToken(os.Getenv("DW_REPLAY_TOKEN_FILE"))
	if err != nil {
		return err
	}
	var registry worker.Registry
	switch args[1] {
	case "activity":
		err = worker.RegisterActivity(&registry, activity, failWithClassifiedError)
	case "workflow":
		err = worker.RegisterWorkflow(&registry, observer, observeFailure)
	}
	if err != nil {
		return err
	}
	runner := worker.New(&registry, worker.RegistrationConfig{
		Endpoint: endpoint, Token: token, TaskQueue: args[2], WorkerID: "go-failure-" + rand.Text(),
	})
	err = runner.Run(ctx)
	if ctx.Err() != nil && errors.Is(err, ctx.Err()) {
		return runner.Stop(context.WithoutCancel(ctx))
	}
	return err
}

func readToken(path string) (string, error) {
	file, err := os.Open(path)
	if err != nil {
		return "", errors.New("open DW_REPLAY_TOKEN_FILE")
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0o077 != 0 {
		return "", errors.New("DW_REPLAY_TOKEN_FILE must be a private regular file")
	}
	const maxTokenLength = 4096
	data, err := io.ReadAll(io.LimitReader(file, maxTokenLength+1))
	if err != nil || len(data) > maxTokenLength {
		return "", errors.New("read DW_REPLAY_TOKEN_FILE")
	}
	token := strings.TrimSpace(string(data))
	if token == "" {
		return "", errors.New("DW_REPLAY_TOKEN_FILE is empty")
	}
	return token, nil
}

func failWithClassifiedError(context.Context, dw.Unit) (dw.Unit, error) {
	inner := &dw.ApplicationError{
		Type: "ledger.period_closed", Message: "The ledger period is closed",
		NonRetryable: true, Details: int64(7),
	}
	return dw.Unit{}, &dw.ApplicationError{
		Type: "billing.invoice_error", Message: "The invoice could not be posted",
		Cause: fmt.Errorf("Failed to check ledger: %w", inner),
	}
}
