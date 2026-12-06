package client

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"time"
	"unicode/utf8"

	"go.durable-workflow.com/sdk/internal/tracewire"
)

// CancellationOptions configures a cooperative cancellation request.
type CancellationOptions struct {
	Reason string
	// CleanupTimeout is the time allowed for cleanup, in whole seconds.
	// A zero value uses the Server default.
	CleanupTimeout time.Duration
}

// CancellationReceipt identifies an admitted cancellation request.
type CancellationReceipt struct {
	RequestID       string
	RequestedAt     time.Time
	CleanupDeadline time.Time
	Duplicate       bool
}

// RequestCancellation asks the Server to cancel this selected run.
// The receipt confirms admission. The workflow delivers the request at a
// durable operation as defined by the Server's cancellation contract.
func (h *Handle[Out]) RequestCancellation(ctx context.Context, options CancellationOptions) (CancellationReceipt, error) {
	const operation = "request workflow cancellation"
	if h == nil || h.client == nil || h.client.http == nil || !workflowIDPattern.MatchString(h.WorkflowID) || h.RunID == "" {
		return CancellationReceipt{}, errors.New("cancellation requires a selected workflow run")
	}
	if !utf8.ValidString(options.Reason) || utf8.RuneCountInString(options.Reason) > 1000 {
		return CancellationReceipt{}, errors.New("cancellation reason must be UTF-8 and at most 1000 characters")
	}
	if options.CleanupTimeout < 0 || options.CleanupTimeout%time.Second != 0 || options.CleanupTimeout > time.Hour {
		return CancellationReceipt{}, errors.New("cancellation cleanup timeout must be whole seconds within one hour")
	}
	request := struct {
		Reason         string              `json:"reason,omitempty"`
		CleanupSeconds int64               `json:"cleanup_timeout_seconds,omitempty"`
		Trace          *tracewire.Envelope `json:"observability_context,omitempty"`
	}{
		Reason: options.Reason, CleanupSeconds: int64(options.CleanupTimeout / time.Second),
		Trace: h.client.traceContext(ctx, "cancel"),
	}
	path := "/api/workflows/" + url.PathEscape(h.WorkflowID) + "/runs/" +
		url.PathEscape(h.RunID) + "/request-cancellation"
	var response struct {
		Accepted   bool   `json:"accepted"`
		Duplicate  bool   `json:"duplicate"`
		WorkflowID string `json:"workflow_id"`
		RunID      string `json:"run_id"`
		Request    struct {
			ID       string    `json:"request_id"`
			At       time.Time `json:"requested_at"`
			Deadline time.Time `json:"cleanup_deadline_at"`
		} `json:"cancellation_request"`
	}
	if err := h.client.request(ctx, operation, http.MethodPost, path, request, &response); err != nil {
		return CancellationReceipt{}, err
	}
	receipt := response.Request
	if !response.Accepted || response.WorkflowID != h.WorkflowID || response.RunID != h.RunID ||
		receipt.ID == "" || receipt.At.IsZero() || !receipt.Deadline.After(receipt.At) {
		return CancellationReceipt{}, &Error{
			Operation: operation, Endpoint: h.client.http.Endpoint(), Code: "invalid_cancellation_receipt",
		}
	}
	return CancellationReceipt{
		RequestID: receipt.ID, RequestedAt: receipt.At, CleanupDeadline: receipt.Deadline,
		Duplicate: response.Duplicate,
	}, nil
}
