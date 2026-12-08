package workflowcontext

import (
	"errors"
	"time"
)

type Selection struct {
	ActivityWon bool
	Failure     error
	Cancel      func(Source) error
}

type selectionRuntime func(string, string, ActivityOptions, time.Duration, any, Source) (Selection, error)

func WithSelectionRuntime(ctx Context, run selectionRuntime) Context {
	ctx.selection = run
	return ctx
}

func Select(ctx Context, name, arguments string, options ActivityOptions, delay time.Duration, destination any, source Source) (Selection, error) {
	if ctx.selection == nil {
		return Selection{}, errors.New("workflow selection requires an executing workflow")
	}
	ctx.observe()
	return ctx.selection(name, arguments, options, delay, destination, source)
}
