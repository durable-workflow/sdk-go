//go:build !dwapi_v1

package main

// The harness builds the same source against the predecessor and the
// candidate. This file adapts it to the v0.33 API; api_v1.go targets v0.34
// and later. run.sh selects the build tag from the SDK version.

import (
	"errors"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/worker"
	"go.durable-workflow.com/sdk/workflow"
)

type workerConfig = worker.RegistrationConfig

func pollImmediately(config *workerConfig) {
	noWait := 0
	config.PollTimeoutSeconds = &noWait
}

func prepareActivity[In, Out any](ref dw.ActivityRef[In, Out], arg In, options workflow.ActivityOptions) (*workflow.Future[Out], error) {
	return workflow.PrepareActivity(ref, arg, options)
}

type activityTimerSelection[T any] struct {
	selection workflow.Selection[T]
}

func selectActivityOrTimer[In, Out any](ctx workflow.Context, ref dw.ActivityRef[In, Out], arg In, delay time.Duration) (activityTimerSelection[Out], error) {
	selection, err := workflow.Select(ctx, ref, arg, delay)
	return activityTimerSelection[Out]{selection: selection}, err
}

func (s activityTimerSelection[T]) activityWon() bool { return s.selection.ActivityWon() }

func (s activityTimerSelection[T]) cancelLoser() error { return s.selection.CancelLoser() }

// result returns the activity outcome, or timerWon true when the timer won.
func (s activityTimerSelection[T]) result() (value T, timerWon bool, err error) {
	value, err = s.selection.Get()
	if !s.selection.ActivityWon() {
		return value, true, err
	}
	return value, false, err
}

func isLostSelection(err error) bool { return errors.Is(err, workflow.ErrSelectionTimerWon) }
