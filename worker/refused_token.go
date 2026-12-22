package worker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"strings"
	"sync"
	"time"

	"go.durable-workflow.com/sdk/internal/transport"
)

const (
	defaultRefusedTokenTimeout = 5 * time.Minute
	refusedTokenLogEvery       = time.Minute
	refusedTokenRetryLimit     = 10 * time.Second
)

// TokenRefusedError is the reason a running worker stops when the Server has
// refused one kind of its requests for longer than Config.RefusedTokenTimeout.
type TokenRefusedError struct {
	// Route is the kind of request, without the IDs in its path.
	Route string
	// StatusCode is the last answer: 401 or 403.
	StatusCode int
	// Duration is how long the refusals have lasted.
	Duration time.Duration
}

func (err *TokenRefusedError) Error() string {
	reason := "authentication failed"
	if err.StatusCode == http.StatusForbidden {
		reason = "authorization failed"
	}
	return fmt.Sprintf("the Server has refused this worker's requests to %s with HTTP %d (%s) for %s; check the worker's token and its permissions",
		err.Route, err.StatusCode, reason, err.Duration.Round(time.Second))
}

// refusedToken counts each kind of request by itself: a worker whose
// heartbeats are refused isn't well because its polls succeed. Any answer
// below 500 other than 401 and 403 comes from a Server that has accepted the
// token. A 5xx answer or a lost connection says nothing about the token.
type refusedToken struct {
	timeout  time.Duration
	workerID string
	logger   *slog.Logger
	now      func() time.Time

	mu    sync.Mutex
	kinds map[string]*refusedKind
}

type refusedKind struct {
	since, logged time.Time
}

func (refused *refusedToken) answered(ctx context.Context, path string, status int) *TokenRefusedError {
	route := workerRequestKind(path)
	refused.mu.Lock()
	defer refused.mu.Unlock()
	if !tokenRefusal(status) {
		if status < http.StatusInternalServerError {
			delete(refused.kinds, route)
		}
		return nil
	}
	now := refused.now()
	kind := refused.kinds[route]
	if kind == nil {
		kind = &refusedKind{since: now}
		refused.kinds[route] = kind
	}
	failure := &TokenRefusedError{Route: route, StatusCode: status, Duration: now.Sub(kind.since)}
	if failure.Duration >= refused.timeout {
		refused.logger.ErrorContext(ctx, "Go worker stops because the Server refuses its token",
			"worker_id", refused.workerID, "route", route, "status", status, "refused_for", failure.Duration)
		return failure
	}
	if kind.logged.IsZero() || now.Sub(kind.logged) >= refusedTokenLogEvery {
		kind.logged = now
		refused.logger.ErrorContext(ctx, "The Server refuses the Go worker's token; the worker tries again",
			"worker_id", refused.workerID, "route", route, "status", status, "refused_for", failure.Duration,
			"stops_after", refused.timeout)
	}
	return nil
}

func tokenRefusal(status int) bool {
	return status == http.StatusUnauthorized || status == http.StatusForbidden
}

// workerRequestKind is the request's path without /api and its IDs.
func workerRequestKind(path string) string {
	path, _, _ = strings.Cut(path, "?")
	parts := strings.Split(strings.TrimPrefix(path, "/api"), "/")
	for i := 1; i < len(parts); i++ {
		switch collection := parts[i-1]; {
		case strings.HasSuffix(collection, "-tasks") && parts[i] != "poll":
			parts[i] = "{task_id}"
		case collection == "registrations":
			parts[i] = "{worker_id}"
		case collection == "sessions":
			parts[i] = "{session_id}"
		case collection == "local-activities" && i < len(parts)-1:
			parts[i] = "{attempt_id}"
		}
	}
	return strings.Join(parts, "/")
}

// followToken stops the running worker once its token stays refused.
func (r *Registration) followToken(stop context.CancelCauseFunc) {
	r.followsToken = true
	timeout := r.refusedTokenTimeout
	if timeout == 0 {
		timeout = defaultRefusedTokenTimeout
	}
	refused := &refusedToken{timeout: timeout, workerID: r.workerID, logger: r.logger, now: time.Now, kinds: map[string]*refusedKind{}}
	observe := func(ctx context.Context, path string, status int) {
		if failure := refused.answered(ctx, path, status); failure != nil {
			stop(failure)
		}
	}
	for _, client := range []*transport.HTTP{r.http, r.pollHTTP} {
		if client != nil {
			client.ObserveWorkerAnswers(observe)
		}
	}
}

// refusedTokenCause is why the worker stopped, if its token was refused for
// too long.
func refusedTokenCause(ctx context.Context) error {
	var refused *TokenRefusedError
	if errors.As(context.Cause(ctx), &refused) {
		return refused
	}
	return nil
}

// ridesOut reports a refused token that this running worker tries to outlast.
// Claimed work goes on meanwhile, as long as its lease lasts.
func (r *Registration) ridesOut(refused *transport.Error) bool {
	return r.followsToken && tokenRefusal(refused.StatusCode)
}

func (r *Registration) ridesOutRefusal(err error) bool {
	var refused *transport.Error
	return errors.As(err, &refused) && r.ridesOut(refused)
}

// waitAfterRefusedToken waits longer after each refusal, up to ten seconds,
// and not in step with the other pollers.
func waitAfterRefusedToken(ctx context.Context, refusals int) {
	delay := min(refusedTokenRetryLimit, 250*time.Millisecond<<min(refusals-1, 6))
	timer := time.NewTimer(delay/2 + rand.N(delay/2))
	defer timer.Stop()
	select {
	case <-timer.C:
	case <-ctx.Done():
	}
}
