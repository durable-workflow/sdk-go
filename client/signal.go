package client

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"reflect"

	"go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/internal/names"
)

// Signal submits one typed input to a signal on the selected run.
func Signal[In, Out any](ctx context.Context, h *Handle[Out], ref durableworkflow.SignalRef[In], input In) error {
	const operation = "signal workflow"
	if h == nil || h.client == nil || h.client.http == nil || !workflowIDPattern.MatchString(h.WorkflowID) || h.RunID == "" {
		return errors.New("signal requires a selected workflow run")
	}
	name := names.TrimWire(ref.Name())
	if !names.Valid(name) || reflect.TypeFor[In]().Kind() != reflect.Struct {
		return errors.New("signal requires a valid wire name and one input struct")
	}
	payload, err := encodeArguments([]any{input})
	if err != nil {
		return err
	}
	request := struct {
		Input payloadEnvelope `json:"input"`
	}{Input: payload}
	path := "/api/workflows/" + url.PathEscape(h.WorkflowID) + "/runs/" + url.PathEscape(h.RunID) + "/signal/" + url.PathEscape(name)
	var receipt struct {
		CommandID  string `json:"command_id"`
		WorkflowID string `json:"workflow_id"`
		RunID      string `json:"run_id"`
		SignalName string `json:"signal_name"`
	}
	if err := h.client.request(ctx, operation, http.MethodPost, path, request, &receipt); err != nil {
		return err
	}
	if receipt.CommandID == "" || receipt.WorkflowID != h.WorkflowID || receipt.RunID != h.RunID || receipt.SignalName != name {
		return &Error{Operation: operation, Endpoint: h.client.http.Endpoint(), Code: "invalid_signal_receipt"}
	}
	return nil
}
