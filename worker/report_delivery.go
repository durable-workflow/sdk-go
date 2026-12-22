package worker

import (
	"context"
	"errors"
	"math/rand/v2"
	"net/http"
	"time"

	"go.durable-workflow.com/sdk/internal/transport"
)

const (
	// reportGrace is how long a report may still be sent once the worker's
	// shutdown time has run out, counted from the report's first request.
	reportGrace = 5 * time.Second
	// reportRequestBudget bounds one request, so a connection that stops
	// answering doesn't use up the whole claim.
	reportRequestBudget = 30 * time.Second

	firstReportRetryDelay = 250 * time.Millisecond
	maxReportRetryDelay   = 4 * time.Second
	maxReportRetryAfter   = 60 * time.Second
)

// reportContext bounds the report of a claimed task's outcome. It ends with
// the claim, because the Server refuses the outcome after that. It outlives
// taskContext, which ends when the worker's shutdown time runs out, but only
// until the report has had reportGrace.
func reportContext(taskContext context.Context, leaseExpires time.Time) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithDeadline(context.WithoutCancel(taskContext), leaseExpires)
	graceEnds := time.Now().Add(reportGrace)
	stop := context.AfterFunc(taskContext, func() {
		timer := time.NewTimer(time.Until(graceEnds))
		defer timer.Stop()
		select {
		case <-timer.C:
			cancel()
		case <-ctx.Done():
		}
	})
	return ctx, func() {
		stop()
		cancel()
	}
}

// deliverReport sends a report until the Server answers it or ctx ends. It
// repeats a request that got no answer or a transient refusal, and in a
// running worker one whose token was refused, so send must
// send the same report each time and accept the answer to a repeated one.
// repeated tells send that an earlier request may have been recorded.
func (r *Registration) deliverReport(ctx context.Context, operation string, attrs []any, send func(ctx context.Context, repeated bool) error) error {
	limit := firstReportRetryDelay
	for repeated := false; ; repeated = true {
		request, cancel := context.WithTimeout(ctx, reportRequestBudget)
		err := send(request, repeated)
		cancel()
		if err == nil || !transientReportFailure(err) && !r.ridesOutRefusal(err) {
			return err
		}
		attrs := append([]any{"worker_id", r.workerID, "operation", operation}, attrs...)
		if !waitForReportRetry(ctx, rand.N(limit), err) {
			if r.logger != nil {
				r.logger.ErrorContext(ctx, "Go worker gave up on a task report; the Server may not have the outcome",
					append(attrs, failureAttrs(err)...)...)
			}
			return err
		}
		if !repeated && r.logger != nil {
			r.logger.WarnContext(ctx, "Go worker could not deliver a task report; sending it again while the claim lasts",
				append(attrs, failureAttrs(err)...)...)
		}
		limit = min(2*limit, maxReportRetryDelay)
	}
}

// waitForReportRetry waits for delay, or for the Server's retry_after when
// that is longer. It returns false when ctx ends first.
func waitForReportRetry(ctx context.Context, delay time.Duration, failed error) bool {
	var refusal *transport.Error
	if errors.As(failed, &refusal) {
		after := time.Duration(min(refusal.RetryAfterSeconds, int(maxReportRetryAfter/time.Second))) * time.Second
		delay = max(delay, after)
	}
	if deadline, ok := ctx.Deadline(); ctx.Err() != nil || (ok && delay >= time.Until(deadline)) {
		return false
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-timer.C:
		return ctx.Err() == nil
	case <-ctx.Done():
		return false
	}
}

// transientReportFailure reports whether the same request can succeed later:
// it got no complete answer, or the Server or a proxy could not serve it.
func transientReportFailure(err error) bool {
	var failed *transport.Error
	if !errors.As(err, &failed) {
		return false
	}
	switch failed.Code {
	case "request_failed":
		if failed.StatusCode == 0 {
			return true
		}
	case "response_read_failed":
		return true
	}
	if failed.StatusCode != http.StatusTooManyRequests && failed.StatusCode < http.StatusInternalServerError {
		return false
	}
	if retryable, stated := failed.Retryable(); stated {
		return retryable
	}
	switch failed.StatusCode {
	case http.StatusServiceUnavailable:
		// Native marks a storage refusal that can pass as retryable.
		return failed.Code != "storage_pressure"
	case http.StatusInternalServerError, http.StatusBadGateway, http.StatusGatewayTimeout:
		switch failed.Code {
		case "request_refused", "server_error", "storage_unavailable", "backend_unavailable":
			return true
		}
	}
	return false
}
