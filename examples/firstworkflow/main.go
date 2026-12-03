package main

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"log"
	"os"
	"os/signal"
	"time"

	dw "github.com/durable-workflow/sdk-go"
	"github.com/durable-workflow/sdk-go/client"
	"github.com/durable-workflow/sdk-go/worker"
	"github.com/durable-workflow/sdk-go/workflow"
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
		log.Print(err)
		os.Exit(1)
	}
}

func run(parent context.Context) (err error) {
	ctx, cancel := context.WithTimeout(parent, 30*time.Second)
	defer cancel()
	endpoint := os.Getenv("DW_ENDPOINT")
	if endpoint == "" {
		endpoint = "http://127.0.0.1:8080"
	}
	token := os.Getenv("DW_AUTH_TOKEN")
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
