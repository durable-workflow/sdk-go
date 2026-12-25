package worker

import (
	"context"
	"sync"
)

// openPolls keeps the polls of a stopping worker open for as long as the worker
// still runs a task. The Server may already have answered one with a task, which
// would otherwise wait until the worker signs off. When no task runs any more,
// the polls close, and the sign-off gives back what is still on its way.
//
// All registrations of a worker share it, because the worker signs off when the
// tasks of all of them have ended.
type openPolls struct {
	mu       sync.Mutex
	running  int
	stopping bool
	open     context.Context //nolint:containedctx // The polls outlive the context whose end stops the worker.
	close    context.CancelFunc
}

// newOpenPolls returns the polls of a worker that stops when ctx ends. Its
// second result frees it.
func newOpenPolls(ctx context.Context) (*openPolls, func()) {
	polls := &openPolls{}
	polls.open, polls.close = context.WithCancel(context.WithoutCancel(ctx))
	unwatch := context.AfterFunc(ctx, polls.stop)
	return polls, func() { unwatch(); polls.close() }
}

func (polls *openPolls) stop() {
	polls.mu.Lock()
	defer polls.mu.Unlock()
	polls.stopping = true
	if polls.running == 0 {
		polls.close()
	}
}

// taken counts a task until the returned function is called.
func (polls *openPolls) taken() func() {
	if polls == nil {
		return func() {}
	}
	polls.mu.Lock()
	defer polls.mu.Unlock()
	polls.running++
	return func() {
		polls.mu.Lock()
		defer polls.mu.Unlock()
		polls.running--
		if polls.stopping && polls.running == 0 {
			polls.close()
		}
	}
}

// pollRequest is the context of a poll's request. If the worker stops, it ends
// with the worker's last task. If only the polls stop, because the Server no
// longer knows the registration, it ends with them.
func (r *Registration) pollRequest(pollContext context.Context) (context.Context, context.CancelFunc) {
	if r.polls == nil {
		return pollContext, func() {}
	}
	request, cancel := context.WithCancelCause(context.WithoutCancel(pollContext))
	stopClosed := context.AfterFunc(r.polls.open, func() { cancel(ErrWorkerShutdown) })
	stopPolls := context.AfterFunc(pollContext, func() {
		if r.stopping.Err() == nil {
			cancel(context.Cause(pollContext))
		}
	})
	return request, func() { stopClosed(); stopPolls(); cancel(nil) }
}

// mayStart returns why a task that a poll brought can't run any more. A
// stopping worker still does it, until its shutdown timeout ends the tasks.
func (r *Registration) mayStart(pollContext, taskContext context.Context) error {
	if r.polls != nil && r.stopping.Err() != nil {
		return taskContext.Err()
	}
	return pollContext.Err()
}
