package client

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"reflect"

	"github.com/durable-workflow/sdk-go"
	"github.com/durable-workflow/sdk-go/avro"
	"github.com/durable-workflow/sdk-go/internal/names"
)

// Query asks a selected run for a typed observation.
func Query[In, Out, RunOut any](ctx context.Context, h *Handle[RunOut], ref durableworkflow.QueryRef[In, Out], input In) (Out, error) {
	const operation = "query workflow"
	var result Out
	if h == nil || h.client == nil || h.client.http == nil || !workflowIDPattern.MatchString(h.WorkflowID) || h.RunID == "" {
		return result, errors.New("query requires a selected workflow run")
	}
	name := ref.Name()
	if !names.Valid(name) || reflect.TypeFor[In]().Kind() != reflect.Struct {
		return result, errors.New("query requires a valid wire name and one input struct")
	}
	payload, err := encodeArguments([]any{input})
	if err != nil {
		return result, err
	}
	request := struct {
		Input payloadEnvelope `json:"input"`
	}{Input: payload}
	path := "/api/workflows/" + url.PathEscape(h.WorkflowID) + "/runs/" + url.PathEscape(h.RunID) + "/query/" + url.PathEscape(name)
	var response struct {
		WorkflowID string          `json:"workflow_id"`
		RunID      string          `json:"run_id"`
		QueryName  string          `json:"query_name"`
		Result     payloadEnvelope `json:"result_envelope"`
	}
	if err := h.client.request(ctx, operation, http.MethodPost, path, request, &response); err != nil {
		return result, err
	}
	if response.WorkflowID != h.WorkflowID || response.RunID != h.RunID || response.QueryName != name {
		return result, &Error{Operation: operation, Endpoint: h.client.http.Endpoint(), Code: "invalid_query_receipt"}
	}
	if response.Result.Codec != "avro" {
		return result, &Error{Operation: operation, Endpoint: h.client.http.Endpoint(), Code: "unsupported_payload_codec"}
	}
	value, err := avro.DecodeBlob(response.Result.Blob)
	if err == nil {
		err = value.Decode(&result)
	}
	if err != nil {
		return result, h.client.http.WrapError(operation, "invalid_query_result", err)
	}
	return result, nil
}
