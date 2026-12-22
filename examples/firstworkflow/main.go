package main

import (
	"cmp"
	"context"
	"crypto/rand"
	"fmt"
	"log"
	"os"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/client"
	"go.durable-workflow.com/sdk/worker"
	"go.durable-workflow.com/sdk/workflow"
)

const taskQueue = "hello"

// person is the input of the workflow and of its activity. Inputs are structs, so
// that you can add fields later.
type person struct {
	Name string
}

// The workflow and the activity have names, and Go types for input and result.
var (
	hello = dw.Workflow[person, string]("hello.workflow")
	greet = dw.Activity[person, string]("hello.greet")
)

// An activity does the work that can fail: it calls APIs, databases and so on.
func greetActivity(_ context.Context, in person) (string, error) {
	return "Hello, " + in.Name + "!", nil
}

// A workflow calls activities. The Server records every result, so a restarted
// worker goes on where the workflow was.
func helloWorkflow(ctx workflow.Context, in person) (string, error) {
	return workflow.CallActivity(ctx, greet, in)
}

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	server := cmp.Or(os.Getenv("DURABLE_WORKFLOW_SERVER_URL"), "http://localhost:8080")
	token := cmp.Or(os.Getenv("DURABLE_WORKFLOW_AUTH_TOKEN"), "dev-token")

	var registry worker.Registry
	if err := worker.RegisterWorkflow(&registry, hello, helloWorkflow); err != nil {
		return err
	}
	if err := worker.RegisterActivity(&registry, greet, greetActivity); err != nil {
		return err
	}
	// Give every worker process an ID of its own.
	w := worker.New(&registry, worker.Config{
		Endpoint: server, Token: token, TaskQueue: taskQueue, WorkerID: "hello-" + rand.Text(),
	})
	go func() {
		if err := w.Run(ctx); err != nil && ctx.Err() == nil {
			log.Print(err)
			cancel()
		}
	}()
	defer func() { _ = w.Stop(context.Background()) }()

	c, err := client.New(client.Config{Endpoint: server, Token: token})
	if err != nil {
		return err
	}
	run, err := client.Start(ctx, c, hello, client.StartOptions{
		WorkflowID: "hello-" + rand.Text(), TaskQueue: taskQueue,
	}, person{Name: "Durable Workflow"})
	if err != nil {
		return err
	}
	log.Printf("started workflow %s", run.WorkflowID)
	result, err := run.Result(ctx)
	if err != nil {
		return err
	}
	fmt.Println(result)
	return nil
}
