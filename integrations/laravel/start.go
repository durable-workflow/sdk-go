package dwlaravel

import (
	"context"
	"crypto/rand"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/client"
	laravel "go.laravel.com"
)

// StartOption adjusts the options passed to the core client's Start.
type StartOption func(*client.StartOptions)

// ID sets the workflow instance ID.
func ID(id string) StartOption {
	return func(options *client.StartOptions) { options.WorkflowID = id }
}

// Queue selects a Durable Workflow task queue for this start.
func Queue(queue string) StartOption {
	return func(options *client.StartOptions) { options.TaskQueue = queue }
}

// Start uses the Laravel application's control-plane client and configured
// queue. It generates a workflow ID when the caller supplies no ID option.
func Start[In, Out any](ctx context.Context, ref dw.WorkflowRef[In, Out], input In, options ...StartOption) (*client.Handle[Out], error) {
	service := laravel.ServicesOf[*runtimeClient](ctx)
	control, err := service.resolve(ctx)
	if err != nil {
		return nil, err
	}
	config := client.StartOptions{WorkflowID: "laravel-go-" + rand.Text(), TaskQueue: service.taskQueue}
	for _, option := range options {
		option(&config)
	}
	return client.Start(ctx, control, ref, config, input)
}
