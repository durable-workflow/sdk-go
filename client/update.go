package client

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"strings"
	"time"
	"unicode/utf8"

	"go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/internal/names"
	"go.durable-workflow.com/sdk/internal/tracewire"
	"go.durable-workflow.com/sdk/payload"
)

// UpdateOptions configures admission of a workflow update.
type UpdateOptions struct {
	// RequestID identifies the same submission across retries. When it is
	// empty, StartUpdate generates one and returns it with the outcome.
	RequestID string
}

// UpdateHandle identifies an admitted update. It can read its outcome after
// the update moves to a successor run.
type UpdateHandle[Out any] struct {
	WorkflowID string
	RunID      string
	UpdateID   string
	RequestID  string
	Retained   bool
	client     *Client
	completed  *payloadEnvelope
}

// UpdateRequestError preserves the submission identity when requesting an
// update returns an error.
type UpdateRequestError struct {
	RequestID string
	cause     error
}

func (err *UpdateRequestError) Error() string { return err.cause.Error() }
func (err *UpdateRequestError) Unwrap() error { return err.cause }

// UpdateFailedError identifies an admitted update that failed. FailureMessage
// contains application text supplied by the Server.
type UpdateFailedError struct {
	WorkflowID     string
	UpdateID       string
	FailureID      string
	FailureMessage string
}

// Error reports the outcome without rendering the application message.
func (err *UpdateFailedError) Error() string { return "workflow update failed" }

type updateReceipt struct {
	WorkflowID     string           `json:"workflow_id"`
	RunID          string           `json:"run_id"`
	RequestedRunID string           `json:"requested_run_id"`
	UpdateID       string           `json:"update_id"`
	Name           string           `json:"update_name"`
	Status         string           `json:"update_status"`
	RequestID      string           `json:"request_id"`
	Retained       bool             `json:"retained"`
	Result         *payloadEnvelope `json:"result_envelope"`
	FailureID      string           `json:"failure_id"`
	FailureMessage string           `json:"failure_message"`
}

// DecodeRefusal recognizes the terminal failure receipt returned with HTTP 422.
// Validation refusals still follow the normal transport error path.
func (r *updateReceipt) DecodeRefusal(status int, data []byte) {
	if status != http.StatusUnprocessableEntity {
		return
	}
	var receipt updateReceipt
	if json.Unmarshal(data, &receipt) == nil && receipt.Status == "failed" {
		*r = receipt
	}
}

func (c *Client) requestUpdate(ctx context.Context, operation, method, path string, body any, receipt *updateReceipt) error {
	err := c.request(ctx, operation, method, path, body, receipt)
	if receipt.Status == "failed" {
		var refusal *Error
		if errors.As(err, &refusal) && refusal.StatusCode == http.StatusUnprocessableEntity {
			return nil
		}
	}
	return err
}

// StartUpdate submits typed input to a named handler on the selected run and
// waits for admission. Result reads the admitted update without resubmission.
func StartUpdate[In, Out, RunOut any](ctx context.Context, h *Handle[RunOut], ref durableworkflow.UpdateRef[In, Out], input In, options UpdateOptions) (*UpdateHandle[Out], error) {
	const operation = "start workflow update"
	if h == nil || h.client == nil || h.client.http == nil || !workflowIDPattern.MatchString(h.WorkflowID) || h.RunID == "" {
		return nil, errors.New("start update requires a selected workflow run")
	}
	name := names.TrimWire(ref.Name())
	if !names.Valid(name) {
		return nil, errors.New("update name must be a valid UTF-8 wire name")
	}
	requestID := options.RequestID
	if requestID == "" {
		requestID = "sdk-go-update-" + rand.Text()
	}
	trimmed := strings.TrimSpace(requestID)
	if !utf8.ValidString(requestID) || utf8.RuneCountInString(requestID) > 255 ||
		trimmed == "" || strings.HasPrefix(strings.ToLower(trimmed), "dw-bridge:") {
		return nil, errors.New("update request ID must be a non-reserved UTF-8 identifier of at most 255 characters")
	}
	arguments, err := h.client.encodeArguments(payload.UpdateInput, []any{input})
	if err != nil {
		return nil, err
	}
	body := struct {
		RequestID string              `json:"request_id"`
		Input     payloadEnvelope     `json:"input"`
		Trace     *tracewire.Envelope `json:"observability_context,omitempty"`
	}{RequestID: requestID, Input: arguments, Trace: h.client.traceContext(ctx, "update")}
	path := "/api/workflows/" + url.PathEscape(h.WorkflowID) + "/runs/" + url.PathEscape(h.RunID) +
		"/update/" + url.PathEscape(name)
	var receipt updateReceipt
	if err := h.client.requestUpdate(ctx, operation, http.MethodPost, path, body, &receipt); err != nil {
		return nil, &UpdateRequestError{RequestID: requestID, cause: err}
	}
	target := receipt.RequestedRunID
	if target == "" {
		target = receipt.RunID
	}
	if receipt.WorkflowID != h.WorkflowID || target != h.RunID || receipt.RunID == "" ||
		receipt.UpdateID == "" || receipt.Name != name ||
		(receipt.RequestID != "" && receipt.RequestID != requestID) {
		return nil, &UpdateRequestError{RequestID: requestID, cause: &Error{
			Operation: operation, Endpoint: h.client.http.Endpoint(), Code: "invalid_update_receipt",
		}}
	}
	completed, err := updateOutput(h.client, operation, receipt)
	if err != nil {
		return nil, &UpdateRequestError{RequestID: requestID, cause: err}
	}
	return &UpdateHandle[Out]{
		WorkflowID: receipt.WorkflowID, RunID: receipt.RunID, UpdateID: receipt.UpdateID,
		RequestID: requestID, Retained: receipt.Retained, client: h.client, completed: completed,
	}, nil
}

// Result waits for the admitted update's typed result until ctx ends. It
// reports when the Server lacks the read-only outcome capability.
func (h *UpdateHandle[Out]) Result(ctx context.Context) (_ Out, err error) {
	const operation = "read workflow update"
	var zero Out
	if h == nil || h.client == nil || h.client.http == nil || !workflowIDPattern.MatchString(h.WorkflowID) || h.UpdateID == "" {
		return zero, errors.New("read update requires an admitted update handle")
	}
	if h.completed != nil {
		return h.decodeResult(ctx, operation, h.completed)
	}
	defer func() {
		if cause := ctx.Err(); cause != nil && errors.Is(err, cause) {
			err = h.client.http.WrapError(operation, "request_ended", err)
		}
	}()
	var discovery struct {
		Capabilities struct {
			UpdateOutcomeReads bool `json:"update_outcome_reads"`
		} `json:"capabilities"`
	}
	if err := h.client.request(ctx, "discover workflow update outcomes", http.MethodGet, "/api/cluster/info", nil, &discovery); err != nil {
		return zero, err
	}
	if !discovery.Capabilities.UpdateOutcomeReads {
		return zero, &Error{Operation: operation, Endpoint: h.client.http.Endpoint(), Code: "update_outcome_reads_unavailable"}
	}
	path := "/api/workflows/" + url.PathEscape(h.WorkflowID) + "/updates/" + url.PathEscape(h.UpdateID)
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
	for {
		var response updateReceipt
		if err := h.client.requestUpdate(ctx, operation, http.MethodGet, path, nil, &response); err != nil {
			return zero, err
		}
		if response.WorkflowID != h.WorkflowID || response.UpdateID != h.UpdateID || response.RunID == "" {
			return zero, &Error{Operation: operation, Endpoint: h.client.http.Endpoint(), Code: "invalid_update_receipt"}
		}
		output, err := updateOutput(h.client, operation, response)
		if err != nil {
			return zero, err
		}
		if output != nil {
			return h.decodeResult(ctx, operation, output)
		}
		select {
		case <-ctx.Done():
			return zero, ctx.Err()
		case <-ticker.C:
		}
	}
}

func (h *UpdateHandle[Out]) decodeResult(ctx context.Context, operation string, output *payloadEnvelope) (Out, error) {
	var result Out
	err := h.client.decodeOutput(ctx, operation, payload.UpdateResult, "", output, &result)
	return result, err
}

func updateOutput(client *Client, operation string, receipt updateReceipt) (*payloadEnvelope, error) {
	switch receipt.Status {
	case "accepted":
		if receipt.Result == nil {
			return nil, nil
		}
	case "completed":
		if receipt.Result != nil {
			return receipt.Result, nil
		}
	case "failed":
		if receipt.Result == nil && receipt.FailureID != "" && receipt.FailureMessage != "" {
			return nil, &UpdateFailedError{
				WorkflowID: receipt.WorkflowID, UpdateID: receipt.UpdateID,
				FailureID: receipt.FailureID, FailureMessage: receipt.FailureMessage,
			}
		}
	}
	return nil, &Error{Operation: operation, Endpoint: client.http.Endpoint(), Code: "invalid_update_receipt"}
}
