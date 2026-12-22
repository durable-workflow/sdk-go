package main

import (
	"cmp"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"log"
	"os"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/client"
	"go.durable-workflow.com/sdk/worker"
	"go.durable-workflow.com/sdk/workflow"
)

type person struct{ Name string }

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
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	server := cmp.Or(os.Getenv("DURABLE_WORKFLOW_SERVER_URL"), "http://localhost:8080")
	token := cmp.Or(os.Getenv("DURABLE_WORKFLOW_AUTH_TOKEN"), "dev-token")

	var registry worker.Registry
	c, err := client.New(client.Config{Endpoint: server, Token: token})
	if err := errors.Join(err,
		worker.RegisterWorkflow(&registry, hello, helloWorkflow),
		worker.RegisterActivity(&registry, greet, greetActivity)); err != nil {
		log.Fatal(err)
	}
	w := worker.New(&registry, worker.Config{Endpoint: server, Token: token, TaskQueue: "hello", WorkerID: "hello-" + rand.Text()})
	go func() {
		if err := w.Run(ctx); err != nil && ctx.Err() == nil {
			log.Fatal(err)
		}
	}()

	run, err := client.Start(ctx, c, hello, client.StartOptions{WorkflowID: "hello-" + rand.Text(), TaskQueue: "hello"}, person{Name: "Durable Workflow"})
	if err != nil {
		log.Fatal(err)
	}
	result, err := run.Result(ctx)
	if err != nil {
		log.Fatal(err)
	}
	if err := w.Stop(ctx); err != nil {
		log.Fatal(err)
	}
	fmt.Println(result)
}
