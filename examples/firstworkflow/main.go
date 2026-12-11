package main

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/client"
	"go.durable-workflow.com/sdk/worker"
	"go.durable-workflow.com/sdk/workflow"
)

type greetingInput struct {
	Name string
}

var greeting = dw.Workflow[greetingInput, string]("example.greeting")

func greet(_ workflow.Context, input greetingInput) (string, error) {
	return "Hello, " + input.Name + "!", nil
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	if err := run(ctx); err != nil {
		printFailure(err)
		os.Exit(1)
	}
}

func printFailure(err error) {
	log.Print(err)
	var request *client.Error
	if !errors.As(err, &request) {
		return
	}
	switch {
	case request.StatusCode == 0 && request.Code == "request_failed":
		log.Printf("Connection error. Check that dw server:start-dev is running at %s, or set DURABLE_WORKFLOW_SERVER_URL to its listening address.",
			request.Endpoint)
	case request.StatusCode == http.StatusUnauthorized:
		log.Print("Set DURABLE_WORKFLOW_AUTH_TOKEN to the contents of the dev server's token file.")
	}
}

// firstEnv returns the first non-empty variable. The canonical names are shared
// by every Durable Workflow SDK (durable-workflow/.github#621); DW_ENDPOINT and
// DW_AUTH_TOKEN are the names earlier versions of this sample read.
func firstEnv(names ...string) string {
	for _, name := range names {
		if value := os.Getenv(name); value != "" {
			return value
		}
	}
	return ""
}

func run(parent context.Context) (err error) {
	ctx, cancel := context.WithTimeout(parent, 30*time.Second)
	defer cancel()
	endpoint := firstEnv("DURABLE_WORKFLOW_SERVER_URL", "DW_ENDPOINT")
	if endpoint == "" {
		endpoint = "http://127.0.0.1:8080"
	}
	token := firstEnv("DURABLE_WORKFLOW_AUTH_TOKEN", "DW_AUTH_TOKEN")
	if token == "" {
		log.Print("DURABLE_WORKFLOW_AUTH_TOKEN is empty. The dev server expects the token from its token file.")
	}
	queue := "first-workflow-" + rand.Text()

	sdk, err := client.New(client.Config{Endpoint: endpoint, Token: token})
	if err != nil {
		return err
	}
	var registry worker.Registry
	if err := worker.RegisterWorkflow(&registry, greeting, greet); err != nil {
		return err
	}
	runner, err := worker.Register(ctx, &registry, worker.RegistrationConfig{
		Endpoint: endpoint, Token: token, TaskQueue: queue, WorkerID: queue,
	})
	if err != nil {
		return err
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(parent), 5*time.Second)
		defer cancel()
		err = errors.Join(err, runner.Deregister(cleanup))
	}()

	handle, err := client.Start(ctx, sdk, greeting, client.StartOptions{
		WorkflowID: queue, TaskQueue: queue,
	}, greetingInput{Name: "Durable Workflow"})
	if err != nil {
		return err
	}
	for {
		worked, err := runner.RunOneWorkflow(ctx)
		if err != nil {
			return err
		}
		if worked {
			break
		}
	}
	result, err := handle.Result(ctx)
	if err != nil {
		return err
	}
	fmt.Println(result)
	return nil
}
