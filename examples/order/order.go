// An order: charge it, wait, ship it.
//
// With a Server on port 8080, start the worker, and place an order in a second
// terminal:
//
//	go run ./examples/order
//	go run ./examples/order 1001
//
// Stop the worker during the wait and start it again: it ships the order, and it
// doesn't charge a second time.
package main

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/client"
	"go.durable-workflow.com/sdk/worker"
	"go.durable-workflow.com/sdk/workflow"
)

const (
	server = "http://localhost:8080"
	token  = "dev-token"
	queue  = "orders"
)

// Order is the input of the workflow and of its activities.
type Order struct{ ID string }

var (
	orders = dw.Workflow[Order, string]("order")
	charge = dw.Activity[Order, string]("charge")
	ship   = dw.Activity[Order, string]("ship")
)

// homepage:start
func order(ctx workflow.Context, o Order) (string, error) {
	// The Server records each finished step.
	// After a crash, the workflow goes on
	// from there.
	if _, err := workflow.CallActivity(ctx, charge, o); err != nil {
		return "", err
	}

	// 30 seconds or three days:
	// no process has to stay up.
	if err := workflow.Sleep(ctx, 30*time.Second); err != nil {
		return "", err
	}

	return workflow.CallActivity(ctx, ship, o)
}

// homepage:end

func chargeCard(_ context.Context, o Order) (string, error) {
	fmt.Println("Charging for order", o.ID)
	return "PAY-" + o.ID, nil
}

func shipParcel(_ context.Context, o Order) (string, error) {
	fmt.Println("Shipping order", o.ID)
	return "TRACK-" + o.ID, nil
}

func register(registry *worker.Registry) error {
	return errors.Join(
		worker.RegisterWorkflow(registry, orders, order),
		worker.RegisterActivity(registry, charge, chargeCard),
		worker.RegisterActivity(registry, ship, shipParcel))
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx); err != nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context) error {
	if len(os.Args) > 1 {
		id := os.Args[1]
		c, err := client.New(client.Config{Endpoint: server, Token: token})
		if err != nil {
			return err
		}
		_, err = client.Start(ctx, c, orders, client.StartOptions{WorkflowID: "order-" + id, TaskQueue: queue}, Order{ID: id})
		return err
	}
	var registry worker.Registry
	if err := register(&registry); err != nil {
		return err
	}
	w := worker.New(&registry, worker.Config{Endpoint: server, Token: token, TaskQueue: queue, WorkerID: "orders-" + rand.Text()})
	if err := w.Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
		return err
	}
	return nil
}
