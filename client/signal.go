package client

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"reflect"
	"strings"
	"unicode/utf8"

	"go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/internal/names"
	"go.durable-workflow.com/sdk/internal/tracewire"
	"go.durable-workflow.com/sdk/payload"
)

// SignalReceipt identifies an admitted signal. Retained reports that the Server
// returned the original receipt for an earlier submission of the same request.
type SignalReceipt struct {
	CommandID string
	Retained  bool
}

// Signal submits one typed input to a signal on the selected run.
func Signal[In, Out any](ctx context.Context, h *Handle[Out], ref durableworkflow.SignalRef[In], input In) error {
	_, err := sendSignal(ctx, h, ref, input, "")
	return err
}

// SignalWithRequestID submits a typed signal with a caller-supplied command key.
// Reuse the key with the same selected run, signal and input after an uncertain
// outcome. A Server without command request keys receives no signal submission.
func SignalWithRequestID[In, Out any](ctx context.Context, h *Handle[Out], ref durableworkflow.SignalRef[In], input In, requestID string) (SignalReceipt, error) {
	trimmed := strings.TrimSpace(requestID)
	if !utf8.ValidString(requestID) || utf8.RuneCountInString(requestID) > 255 || trimmed == "" ||
		strings.HasPrefix(strings.ToLower(trimmed), "dw-bridge:") || strings.HasPrefix(requestID, "workflow-signal:") {
		return SignalReceipt{}, errors.New("signal request ID must be a non-reserved UTF-8 identifier of at most 255 characters")
	}
	return sendSignal(ctx, h, ref, input, requestID)
}

// SupportsCommandRequestKeys checks whether the Server durably retains caller
// keys for workflow commands.
func (c *Client) SupportsCommandRequestKeys(ctx context.Context) (bool, error) {
	if c == nil || c.http == nil {
		return false, errors.New("discovering command request keys requires a client")
	}
	var discovery struct {
		Capabilities struct {
			CommandRequestKeys bool `json:"command_request_keys"`
		} `json:"capabilities"`
	}
	if err := c.request(ctx, "discover command request keys", http.MethodGet, "/api/cluster/info", nil, &discovery); err != nil {
		return false, err
	}
	return discovery.Capabilities.CommandRequestKeys, nil
}

func sendSignal[In, Out any](ctx context.Context, h *Handle[Out], ref durableworkflow.SignalRef[In], input In, requestID string) (SignalReceipt, error) {
	const operation = "signal workflow"
	if h == nil || h.client == nil || h.client.http == nil || !workflowIDPattern.MatchString(h.WorkflowID) || h.RunID == "" {
		return SignalReceipt{}, errors.New("signal requires a selected workflow run")
	}
	name := names.TrimWire(ref.Name())
	if !names.Valid(name) || reflect.TypeFor[In]().Kind() != reflect.Struct {
		return SignalReceipt{}, errors.New("signal requires a valid wire name and one input struct")
	}
	arguments, err := h.client.encodeArguments(payload.SignalInput, []any{input})
	if err != nil {
		return SignalReceipt{}, err
	}
	if requestID != "" {
		supported, err := h.client.SupportsCommandRequestKeys(ctx)
		if err != nil {
			return SignalReceipt{}, err
		}
		if !supported {
			return SignalReceipt{}, &Error{Operation: operation, Endpoint: h.client.http.Endpoint(), Code: "command_request_keys_unavailable"}
		}
	}
	request := struct {
		Input     payloadEnvelope     `json:"input"`
		RequestID string              `json:"request_id,omitempty"`
		Trace     *tracewire.Envelope `json:"observability_context,omitempty"`
	}{Input: arguments, RequestID: requestID, Trace: h.client.traceContext(ctx, "signal")}
	path := "/api/workflows/" + url.PathEscape(h.WorkflowID) + "/runs/" + url.PathEscape(h.RunID) + "/signal/" + url.PathEscape(name)
	var receipt struct {
		CommandID      string `json:"command_id"`
		WorkflowID     string `json:"workflow_id"`
		RunID          string `json:"run_id"`
		SignalName     string `json:"signal_name"`
		RequestID      string `json:"request_id"`
		Retained       bool   `json:"retained"`
		IntentVerified bool   `json:"intent_verified"`
	}
	if err := h.client.request(ctx, operation, http.MethodPost, path, request, &receipt); err != nil {
		return SignalReceipt{}, err
	}
	if receipt.CommandID == "" || receipt.WorkflowID != h.WorkflowID || receipt.RunID != h.RunID || receipt.SignalName != name ||
		(requestID != "" && (receipt.RequestID != requestID || !receipt.IntentVerified)) {
		return SignalReceipt{}, &Error{Operation: operation, Endpoint: h.client.http.Endpoint(), Code: "invalid_signal_receipt"}
	}
	return SignalReceipt{CommandID: receipt.CommandID, Retained: receipt.Retained}, nil
}
