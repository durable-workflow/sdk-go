//go:build !dwapi_v0

package main

import (
	"errors"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/worker"
	"go.durable-workflow.com/sdk/workflow"
)

type workerConfig = worker.Config

func pollImmediately(config *workerConfig) {
	config.PollTimeout = -1
}

func prepareActivity[In, Out any](ref dw.ActivityRef[In, Out], arg In, options workflow.ActivityOptions) (*workflow.Future[Out], error) {
	return workflow.PrepareActivityWithOptions(ref, arg, options)
}

type activityTimerSelection[T any] struct {
	selection workflow.Selection
	activity  *workflow.Future[T]
	timer     *workflow.Future[dw.Unit]
	ctx       workflow.Context
}

func selectActivityOrTimer[In, Out any](ctx workflow.Context, ref dw.ActivityRef[In, Out], arg In, delay time.Duration) (activityTimerSelection[Out], error) {
	activity, err := workflow.PrepareActivity(ref, arg)
	if err != nil {
		return activityTimerSelection[Out]{}, err
	}
	timer := workflow.PrepareTimer(delay)
	selection, err := workflow.Select(ctx, activity, timer)
	return activityTimerSelection[Out]{selection: selection, activity: activity, timer: timer, ctx: ctx}, err
}

func (s activityTimerSelection[T]) activityWon() bool { return s.selection.Index() == 0 }

func (s activityTimerSelection[T]) cancelLoser() error { return s.selection.CancelLosers() }

// result returns the activity outcome, or timerWon true when the timer won.
func (s activityTimerSelection[T]) result() (value T, timerWon bool, err error) {
	if s.selection.Index() == 1 {
		if _, err := s.timer.Get(s.ctx); err != nil {
			return value, true, err
		}
		value, err = s.activity.Get(s.ctx)
		return value, true, err
	}
	value, err = s.activity.Get(s.ctx)
	return value, false, err
}

func isLostSelection(err error) bool { return errors.Is(err, workflow.ErrSelectionLost) }
