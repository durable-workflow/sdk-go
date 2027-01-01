package main

import (
	"time"

	"go.durable-workflow.com/sdk/workflow"
)

func awaitWithin(ctx workflow.Context, limit time.Duration, key string, predicate func() bool) (bool, error) {
	return workflow.AwaitConditionFor(ctx, limit, workflow.ConditionOptions{Key: key, Revision: "v1"}, predicate)
}

func prepared[T any](future *workflow.Future[T]) *workflow.Future[T] { return future }
