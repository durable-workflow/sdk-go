package client

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"reflect"
	"regexp"
	"time"

	"go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/internal/names"
	"go.durable-workflow.com/sdk/internal/tracewire"
	"go.durable-workflow.com/sdk/internal/transport"
)

var workflowIDPattern = regexp.MustCompile(`^[A-Za-z0-9._:-]{1,128}$`)

// StartOptions identifies the new execution and the task queue that serves it.
type StartOptions struct {
	WorkflowID string
	TaskQueue  string
}

// Handle identifies a selected run whose successful result has type Out.
type Handle[Out any] struct {
	// WorkflowID is the external workflow instance ID.
	WorkflowID string
	// RunID identifies the selected run.
	RunID  string
	client *Client
}

type payloadEnvelope struct {
	Codec           string           `json:"codec"`
	Blob            string           `json:"blob,omitempty"`
	External        *json.RawMessage `json:"external_payload,omitempty"`
	ExternalStorage *struct{}        `json:"external_storage,omitempty"`
	reference       transport.ExternalPayloadReference
	referenceError  error
}

func (e *payloadEnvelope) UnmarshalJSON(raw []byte) error {
	type wire payloadEnvelope
	var decoded wire
	if err := json.Unmarshal(raw, &decoded); err != nil {
		return err
	}
	if decoded.External != nil {
		decoded.reference, decoded.referenceError = transport.ParseExternalPayloadEnvelope(raw)
	}
	*e = payloadEnvelope(decoded)
	return nil
}

// Start starts a typed workflow with one input struct.
func Start[In, Out any](ctx context.Context, c *Client, ref durableworkflow.WorkflowRef[In, Out], options StartOptions, input In) (*Handle[Out], error) {
	if reflect.TypeFor[In]().Kind() != reflect.Struct {
		return nil, errors.New("workflow input type must be a struct")
	}
	return start[Out](ctx, c, ref.Name(), options, []any{input})
}

// StartNamed starts a workflow by its wire name with positional arguments.
// It is intended for workflows whose definition lives outside the Go SDK.
func (c *Client) StartNamed(ctx context.Context, name string, options StartOptions, arguments ...any) (*Handle[any], error) {
	if arguments == nil {
		arguments = []any{}
	}
	return start[any](ctx, c, name, options, arguments)
}

// SelectRun binds the exact workflow and run IDs returned by the Server to c.
// It makes no request. Use the same Server and namespace that supplied the IDs.
func SelectRun[Out any](c *Client, workflowID, runID string) (*Handle[Out], error) {
	const operation = "select workflow run"
	if c == nil || c.http == nil {
		return nil, errors.New("select workflow run requires a configured client")
	}
	if !workflowIDPattern.MatchString(workflowID) || runID == "" || runID == "." || runID == ".." {
		return nil, &Error{Operation: operation, Endpoint: c.http.Endpoint(), Code: "invalid_execution_identity"}
	}
	return &Handle[Out]{WorkflowID: workflowID, RunID: runID, client: c}, nil
}

func start[Out any](ctx context.Context, c *Client, name string, options StartOptions, arguments []any) (*Handle[Out], error) {
	if c == nil || c.http == nil {
		return nil, errors.New("start workflow requires a configured client")
	}
	name = names.TrimWire(name)
	if !names.Valid(name) {
		return nil, errors.New("workflow type must be a UTF-8 wire name of 1 to 255 bytes")
	}
	if !workflowIDPattern.MatchString(options.WorkflowID) {
		return nil, errors.New("workflow ID must use 1 to 128 ASCII letters, digits, or ._:-")
	}
	options.TaskQueue = names.TrimWire(options.TaskQueue)
	if !names.Valid(options.TaskQueue) {
		return nil, errors.New("task queue must be a UTF-8 name of 1 to 255 bytes")
	}
	input, err := encodeArguments(arguments)
	if err != nil {
		return nil, err
	}
	body := struct {
		WorkflowID   string              `json:"workflow_id"`
		WorkflowType string              `json:"workflow_type"`
		TaskQueue    string              `json:"task_queue"`
		Input        payloadEnvelope     `json:"input"`
		Trace        *tracewire.Envelope `json:"observability_context,omitempty"`
	}{
		WorkflowID:   options.WorkflowID,
		WorkflowType: name,
		TaskQueue:    options.TaskQueue,
		Input:        input,
		Trace:        c.traceContext(ctx, "start"),
	}

	var result struct {
		WorkflowID string `json:"workflow_id"`
		RunID      string `json:"run_id"`
	}
	if err := c.request(ctx, "start workflow", http.MethodPost, "/api/workflows", body, &result); err != nil {
		return nil, err
	}
	if result.WorkflowID != options.WorkflowID || result.RunID == "" {
		return nil, &Error{Operation: "start workflow", Endpoint: c.http.Endpoint(), Code: "invalid_execution_identity"}
	}
	return &Handle[Out]{WorkflowID: result.WorkflowID, RunID: result.RunID, client: c}, nil
}

func encodeArguments(arguments []any) (payloadEnvelope, error) {
	value, err := avro.ValueOf(arguments)
	if err != nil {
		return payloadEnvelope{}, err
	}
	blob, err := avro.EncodeBlob(value)
	if err != nil {
		return payloadEnvelope{}, err
	}
	return payloadEnvelope{Codec: "avro", Blob: blob}, nil
}

// Result waits for the selected run's result until ctx ends. A closed run
// with a different outcome is reported as an error.
func (h *Handle[Out]) Result(ctx context.Context) (Out, error) {
	const operation = "read workflow result"
	var result Out
	if h == nil || h.client == nil || h.client.http == nil {
		return result, errors.New("read workflow result requires a configured handle")
	}
	if !workflowIDPattern.MatchString(h.WorkflowID) || h.RunID == "" {
		return result, &Error{Operation: operation, Endpoint: h.client.http.Endpoint(), Code: "invalid_execution_identity"}
	}
	path := "/api/workflows/" + url.PathEscape(h.WorkflowID) + "/runs/" + url.PathEscape(h.RunID)
	poll := time.NewTicker(250 * time.Millisecond)
	defer poll.Stop()

	for {
		var response struct {
			Status       string           `json:"status"`
			ClosedReason string           `json:"closed_reason"`
			Output       *payloadEnvelope `json:"output_envelope"`
		}
		if err := h.client.request(ctx, operation, http.MethodGet, path, nil, &response); err != nil {
			return result, err
		}
		switch response.Status {
		case "completed":
			err := h.decodeOutput(ctx, operation, response.ClosedReason, response.Output, &result)
			return result, err
		case "failed", "cancelled", "terminated":
			return result, &Error{Operation: operation, Endpoint: h.client.http.Endpoint(), Code: response.Status}
		case "pending", "running", "waiting":
			// The run can still produce a result.
		default:
			return result, &Error{Operation: operation, Endpoint: h.client.http.Endpoint(), Code: "invalid_execution_status"}
		}
		select {
		case <-ctx.Done():
			return result, h.client.http.WrapError(operation, "request_ended", ctx.Err())
		case <-poll.C:
		}
	}
}

func (h *Handle[Out]) decodeOutput(ctx context.Context, operation, closedReason string, output *payloadEnvelope, result *Out) error {
	failure := &Error{Operation: operation, Endpoint: h.client.http.Endpoint()}
	switch {
	case closedReason == "continued":
		failure.Code = "continued_as_new"
	case output == nil:
		failure.Code = "workflow_output_unavailable"
	case output.ExternalStorage != nil:
		failure.Code = "external_payload_unsupported"
	case output.referenceError != nil:
		return h.client.http.WrapError(operation, "external_payload_unsupported", output.referenceError)
	case output.Codec != "avro":
		failure.Code = "unsupported_payload_codec"
	default:
		blob := output.Blob
		if output.External != nil {
			data, err := h.client.fetchExternalOutput(ctx, output.reference)
			if err != nil {
				return err
			}
			blob = string(data)
		}
		value, err := avro.DecodeBlob(blob)
		if err == nil {
			err = value.Decode(result)
		}
		if err == nil {
			return nil
		}
		return h.client.http.WrapError(operation, "invalid_workflow_output", err)
	}
	return failure
}

func (c *Client) fetchExternalOutput(ctx context.Context, reference transport.ExternalPayloadReference) ([]byte, error) {
	var discovery struct {
		WorkerProtocol struct {
			ServerCapabilities struct {
				ExternalPayload transport.ExternalPayloadTransport `json:"runtime_external_payload_transport"`
			} `json:"server_capabilities"`
		} `json:"worker_protocol"`
	}
	if err := c.request(ctx, "discover external payload transport", http.MethodGet, "/api/cluster/info", nil, &discovery); err != nil {
		return nil, err
	}
	return c.http.FetchExternalPayload(ctx, discovery.WorkerProtocol.ServerCapabilities.ExternalPayload, reference)
}
