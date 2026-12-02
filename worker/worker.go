package worker

import (
	"context"
	"errors"
	"net/http"
	"sync"
	"time"

	"github.com/durable-workflow/sdk-go/internal/transport"
)

// ErrWorkerShutdown is the cancellation cause delivered to activity handlers
// when their worker stops.
var ErrWorkerShutdown = errors.New("worker shutdown")

// Worker runs one slot per registered workflow, activity, and query task family.
type Worker struct {
	registry *Registry
	config   RegistrationConfig

	mu       sync.Mutex
	done     chan struct{}
	stop     context.CancelCauseFunc
	started  bool
	stopped  bool
	drainErr error
}

// New constructs a worker. Run takes the registry snapshot and registers it.
func New(registry *Registry, config RegistrationConfig) *Worker {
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
	var deregistration error
	defer func() {
		w.mu.Lock()
		w.drainErr = deregistration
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
	pollFailure := serve(pollContext, stop, registration)
	closeContext, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	deregistration = registration.Deregister(closeContext)
	return errors.Join(pollFailure, ctx.Err(), deregistration)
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
	pollContext, stop := context.WithCancelCause(ctx)
	w.stop = stop
	w.started = true
	return pollContext, stop, nil
}

// Stop stops new polls and waits for in-flight reports and deregistration.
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

func serve(ctx context.Context, stop context.CancelCauseFunc, r *Registration) error {
	activityContext, cancelActivities := context.WithCancelCause(context.WithoutCancel(ctx))
	defer cancelActivities(ErrWorkerShutdown)
	stopActivities := context.AfterFunc(ctx, func() { cancelActivities(ErrWorkerShutdown) })
	defer stopActivities()

	results := make(chan error, 3)
	pollers := 0
	if len(r.workflows) > 0 {
		pollers++
		workflowContext := context.WithoutCancel(ctx)
		go func() { results <- r.poll(ctx, workflowContext, r.runOneWorkflow) }()
	}
	if len(r.activities) > 0 {
		pollers++
		go func() { results <- r.poll(ctx, activityContext, r.runOneActivity) }()
	}
	if len(r.queries) > 0 {
		pollers++
		go func() { results <- r.poll(ctx, ctx, r.runOneQuery) }()
	}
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
	if failure == nil && ctx.Err() == nil {
		return errors.New("worker has no remaining task slots")
	}
	return failure
}

func (r *Registration) poll(pollContext, taskContext context.Context, runOne func(context.Context, context.Context) (bool, error)) error {
	for pollContext.Err() == nil {
		worked, err := runOne(pollContext, taskContext)
		if err == nil {
			continue
		}
		if pollContext.Err() != nil || errors.Is(err, errWorkflowSlotRetired) || errors.Is(err, errQuerySlotRetired) {
			return nil
		}
		if worked {
			r.logger.WarnContext(pollContext, "Go worker task failed", "worker_id", r.workerID, "cause", err)
			continue
		}
		var request *transport.Error
		if !errors.As(err, &request) || (request.StatusCode != 0 && request.StatusCode != http.StatusTooManyRequests && request.StatusCode < http.StatusInternalServerError) {
			return err
		}
		select {
		case <-time.After(250 * time.Millisecond):
		case <-pollContext.Done():
		}
	}
	return nil
}
