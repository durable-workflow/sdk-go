package workflow

import (
	"time"

	"go.durable-workflow.com/sdk/internal/workflowcontext"
)

type Context = workflowcontext.Context
type ReadOnlyContext = workflowcontext.ReadOnlyContext
type ConditionOptions struct{}
type Future[T any] struct{}

func (*Future[T]) Get(Context) (T, error) {
	var zero T
	return zero, nil
}

func All[T any](Context, ...*Future[T]) ([]T, error) { return nil, nil }

func Sleep(Context, time.Duration) error { return nil }
func RandomInt64(Context) (int64, error) { return 0, nil }
func RandomUUID(Context) (string, error) { return "", nil }
func SideEffect[T any](_ Context, callback func() (T, error)) (T, error) {
	return callback()
}
func AwaitCondition(_ Context, _ ConditionOptions, predicate func() bool) (bool, error) {
	return predicate(), nil
}
