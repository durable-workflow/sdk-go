package worker

import (
	"context"
	"errors"
	"net/http"
	"sync"
	"time"

	"go.durable-workflow.com/sdk/internal/transport"
)

// ErrWorkerShutdown is the cancellation cause delivered to activity handlers
// when their worker stops.
var ErrWorkerShutdown = errors.New("worker shutdown")

var errActivitySlotRetired = errors.New("shutdown retired an activity slot with a running callback")

const (
	defaultShutdownTimeout = 20 * time.Second
	activityStopGrace      = 500 * time.Millisecond
	workerDeregisterBudget = 4 * time.Second
	defaultTaskSlots       = 10
)

// Worker runs Config.MaxConcurrentWorkflowTasks workflow slots and
// Config.MaxConcurrentActivityTasks activity slots, and one slot each for
// queries and update validation.
type Worker struct {
	registry *Registry
	config   Config

	mu       sync.Mutex
	done     chan struct{}
	stop     context.CancelCauseFunc
	started  bool
	stopped  bool
	drainErr error
}

// New constructs a worker. Run takes the registry snapshot and registers it.
func New(registry *Registry, config Config) *Worker {
	return &Worker{registry: registry, config: config, done: make(chan struct{})}
}

// Run serves the queue until stopped or ctx ends. It waits for in-flight
// reporting before deregistering the worker. A worker can be run once.
func (w *Worker) Run(ctx context.Context) error {
	pollContext, stop, err := w.begin(ctx)
	if err != nil {
		return err
	}
	defer stop(ErrWorkerShutdown)
	var drainError error
	defer func() {
		w.mu.Lock()
		w.drainErr = drainError
		close(w.done)
		w.mu.Unlock()
	}()

	if err := pollContext.Err(); err != nil {
		return ctx.Err()
	}
	// Receive the incarnation fence even if Stop races with registration.
	startContext, cancelStart := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	registration, err := Register(startContext, w.registry, w.config)
	cancelStart()
	if err != nil {
		return err
	}
	shutdownTimeout := w.config.ShutdownTimeout
	if shutdownTimeout == 0 {
		shutdownTimeout = defaultShutdownTimeout
	}
	pollFailure := serve(pollContext, stop, registration, shutdownTimeout)
	if registration.activityRetired.Load() {
		// The original callback may still have side effects. Leave the
		// claim until lease expiry, which fences any replacement attempt.
		drainError = errActivitySlotRetired
		return errors.Join(pollFailure, ctx.Err(), drainError)
	}
	closeContext, cancel := context.WithTimeout(context.WithoutCancel(ctx), workerDeregisterBudget)
	defer cancel()
	drainError = registration.Deregister(closeContext)
	return errors.Join(pollFailure, ctx.Err(), drainError)
}

func (w *Worker) begin(ctx context.Context) (context.Context, context.CancelCauseFunc, error) {
	if w == nil {
		return nil, nil, errors.New("worker requires a registry")
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.registry == nil || w.done == nil {
		return nil, nil, errors.New("worker requires a registry")
	}
	if w.started || w.stopped {
		return nil, nil, errors.New("worker has already been started or stopped")
	}
	if w.config.ShutdownTimeout < 0 {
		return nil, nil, errors.New("worker shutdown timeout cannot be negative")
	}
	pollContext, stop := context.WithCancelCause(ctx)
	w.stop = stop
	w.started = true
	return pollContext, stop, nil
}

// Stop stops new polls and waits for in-flight reports and deregistration.
// The worker's configured shutdown timeout governs callback cancellation.
// A later Stop may continue waiting after an earlier caller's deadline.
func (w *Worker) Stop(ctx context.Context) error {
	if w == nil {
		return errors.New("worker requires a registry")
	}
	w.mu.Lock()
	if !w.started {
		w.stopped = true
		w.mu.Unlock()
		return nil
	}
	w.stop(ErrWorkerShutdown)
	done := w.done
	w.mu.Unlock()

	select {
	case <-done:
		w.mu.Lock()
		defer w.mu.Unlock()
		return w.drainErr
	case <-ctx.Done():
		return ctx.Err()
	}
}

func serve(ctx context.Context, stop context.CancelCauseFunc, r *Registration, shutdownTimeout time.Duration) error {
	r.followToken(stop)
	taskContext, cancelTasks := context.WithCancelCause(context.WithoutCancel(ctx))
	defer cancelTasks(ErrWorkerShutdown)
	finished := make(chan struct{})
	drainDone := make(chan struct{})
	abandonActivity := make(chan struct{})
	stopDrain := context.AfterFunc(ctx, func() {
		defer close(drainDone)
		advanceWorkerDrain(finished, shutdownTimeout, cancelTasks, abandonActivity)
	})
	defer func() {
		close(finished)
		if !stopDrain() {
			<-drainDone
		}
	}()

	if r.heartbeatEvery > 0 {
		heartbeatCtx, cancelHeartbeat := context.WithCancel(ctx)
		heartbeatDone := make(chan struct{})
		go func() {
			defer close(heartbeatDone)
			r.runWorkerHeartbeats(heartbeatCtx)
		}()
		defer func() {
			cancelHeartbeat()
			<-heartbeatDone
		}()
	}

	if r.sessions != nil {
		renewalCtx, cancelRenewals := context.WithCancel(taskContext)
		renewalsDone := make(chan struct{})
		go func() {
			defer close(renewalsDone)
			r.runWorkerSessionRenewals(renewalCtx)
		}()
		defer func() {
			cancelRenewals()
			<-renewalsDone
		}()
	}

	results := make(chan error, cap(r.workflowSlot)+cap(r.activitySlot)+2)
	pollers := r.startPollers(ctx, taskContext, abandonActivity, results)
	if pollers == 0 {
		return errors.New("worker has no workflow or activity handlers")
	}

	var failure error
	for range pollers {
		if err := <-results; err != nil {
			failure = errors.Join(failure, err)
			stop(err)
		}
	}
	if refused := refusedTokenCause(ctx); refused != nil {
		return refused
	}
	if failure == nil && ctx.Err() == nil {
		return errors.New("worker has no remaining task slots")
	}
	return failure
}

// startPollers starts one poller per workflow and activity slot and one each
// for queries and update validation, and returns how many it started.
func (r *Registration) startPollers(ctx, taskContext context.Context, abandonActivity <-chan struct{}, results chan<- error) int {
	var families []func(context.Context, context.Context, *claimedTask) (bool, error)
	if len(r.workflows) > 0 {
		for range cap(r.workflowSlot) {
			families = append(families, r.runOneWorkflow)
		}
	}
	if len(r.activities) > 0 {
		runActivity := func(pollContext, taskContext context.Context, task *claimedTask) (bool, error) {
			return r.runOneActivity(pollContext, taskContext, abandonActivity, task)
		}
		for range cap(r.activitySlot) {
			families = append(families, runActivity)
		}
	}
	if len(r.queries) > 0 {
		families = append(families, r.runOneQuery)
	}
	if r.protectedSignals || r.protectedUpdates || len(r.validators) > 0 {
		families = append(families, r.runOneUpdateValidation)
	}
	for _, runOne := range families {
		go func() { results <- r.poll(ctx, taskContext, runOne) }()
	}
	return len(families)
}

func advanceWorkerDrain(finished <-chan struct{}, grace time.Duration, cancelTasks context.CancelCauseFunc, abandonActivity chan<- struct{}) {
	timer := time.NewTimer(grace)
	defer timer.Stop()
	select {
	case <-finished:
		return
	case <-timer.C:
		cancelTasks(ErrWorkerShutdown)
	}
	timer.Reset(activityStopGrace)
	select {
	case <-finished:
	case <-timer.C:
		close(abandonActivity)
	}
}

func (r *Registration) poll(pollContext, taskContext context.Context, runOne func(context.Context, context.Context, *claimedTask) (bool, error)) error {
	refusals := 0
	for pollContext.Err() == nil {
		var task claimedTask
		worked, err := runOne(pollContext, taskContext, &task)
		if task.retired {
			// This slot's callback may still be running. The other slots continue.
			return nil
		}
		if worked || err == nil {
			refusals = 0
		}
		if err == nil {
			if !worked && r.pollTimeoutSeconds() == 0 {
				waitBeforeNextPoll(pollContext)
			}
			continue
		}
		if pollContext.Err() != nil || errors.Is(err, errWorkflowSlotRetired) || errors.Is(err, errQuerySlotRetired) || errors.Is(err, errUpdateValidationSlotRetired) {
			return nil
		}
		if worked {
			// The error can quote callback or decoder text, including payload
			// values, so the record carries only identifiers and a typed code.
			attrs := append([]any{"worker_id", r.workerID}, task.attrs()...)
			r.logger.WarnContext(pollContext, "Go worker task failed", append(attrs, failureAttrs(err)...)...)
			continue
		}
		if r.ridesOutRefusal(err) {
			refusals++
			waitAfterRefusedToken(pollContext, refusals)
			continue
		}
		var request *transport.Error
		if !errors.As(err, &request) || (request.StatusCode != 0 && request.StatusCode != http.StatusTooManyRequests && request.StatusCode < http.StatusInternalServerError) {
			return err
		}
		waitBeforeNextPoll(pollContext)
	}
	return nil
}

func waitBeforeNextPoll(ctx context.Context) {
	select {
	case <-time.After(250 * time.Millisecond):
	case <-ctx.Done():
	}
}
