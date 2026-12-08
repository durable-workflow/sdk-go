package client

import (
	"context"
	"errors"
	"fmt"

	"go.durable-workflow.com/sdk/internal/transport"
)

// Error reports a failed control-plane request or a failed result read.
type Error struct {
	// Operation is the SDK operation that failed.
	Operation string
	// Endpoint is the configured Server base URL.
	Endpoint string
	// Code is the Server's reason or a stable SDK code.
	Code string
	// StatusCode holds the HTTP status when available.
	StatusCode int
	// RetryAfterSeconds carries the Server's minimum retry delay when supplied.
	RetryAfterSeconds int
	cause             error
}

func (err *Error) Error() string {
	if err.StatusCode != 0 {
		return fmt.Sprintf("%s at %s: HTTP %d (%s)", err.Operation, err.Endpoint, err.StatusCode, err.Code)
	}
	return fmt.Sprintf("%s at %s: %s", err.Operation, err.Endpoint, err.Code)
}

// Unwrap exposes context cancellation, deadline expiration, or an SDK
// cause such as a payload decoding error.
func (err *Error) Unwrap() error {
	return err.cause
}

func clientRequestError(err error) error {
	var failure *transport.Error
	if !errors.As(err, &failure) {
		return err
	}
	var cause error
	switch {
	case errors.Is(failure, context.Canceled):
		cause = context.Canceled
	case errors.Is(failure, context.DeadlineExceeded):
		cause = context.DeadlineExceeded
	}
	return &Error{
		Operation: failure.Operation, Endpoint: failure.Endpoint, Code: failure.Code,
		StatusCode: failure.StatusCode, RetryAfterSeconds: failure.RetryAfterSeconds, cause: cause,
	}
}

func (c *Client) wrapError(operation, code string, cause error) *Error {
	return &Error{Operation: operation, Endpoint: c.http.Endpoint(), Code: code, cause: cause}
}
