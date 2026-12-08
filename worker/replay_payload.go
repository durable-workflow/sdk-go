package worker

import (
	"context"
	"encoding/json"
	"errors"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/internal/transport"
	"go.durable-workflow.com/sdk/payload"
)

// replayPayloadReader reads recorded values without altering their envelopes.
// The namespace comes from the registration or trusted offline caller.
type replayPayloadReader struct {
	codec         payload.Codec
	namespace     string
	fetchExternal externalPayloadFetch
}

func (r *Registration) payloadReader() replayPayloadReader {
	return replayPayloadReader{codec: r.payloadCodec, namespace: r.namespace, fetchExternal: r.fetchExternalPayload}
}

func (r replayPayloadReader) read(boundary payload.Boundary, blob string) (avro.Value, error) {
	return r.codec.Decode(payload.Context{Namespace: r.namespace, Boundary: boundary}, blob)
}

func unsupportedFailureDetails() error {
	return &avro.Error{Code: avro.CodePayloadEnvelopeUnsupported, Message: "protected payload replay does not support failure details"}
}

func (r replayPayloadReader) handlerArgument(ctx context.Context, boundary payload.Boundary, codec string, arguments json.RawMessage, allowEmptyUnit bool) ([]byte, error) {
	if codec != "avro" {
		return nil, errors.New("Go handlers require Avro arguments")
	}
	var blob string
	if err := json.Unmarshal(arguments, &blob); err == nil {
		return r.argument(boundary, blob, allowEmptyUnit)
	}
	value, err := r.readEnvelope(ctx, boundary, arguments)
	if err != nil {
		return nil, err
	}
	return handlerArgumentFrame(value, allowEmptyUnit)
}

func (r replayPayloadReader) argument(boundary payload.Boundary, blob string, allowEmptyUnit bool) ([]byte, error) {
	value, err := r.read(boundary, blob)
	if err != nil {
		return nil, err
	}
	return handlerArgumentFrame(value, allowEmptyUnit)
}

func handlerArgumentFrame(value avro.Value, allowEmptyUnit bool) ([]byte, error) {
	items, ok := value.Items()
	if ok && len(items) == 0 && allowEmptyUnit {
		return avro.Marshal(dw.Unit{})
	}
	if !ok || len(items) != 1 {
		return nil, errors.New("Go handlers require exactly one input argument")
	}
	return avro.EncodeValue(items[0])
}

// externalPayloadFetch verifies the declared size and digest before returning
// the exact stored bytes.
type externalPayloadFetch func(context.Context, transport.ExternalPayloadReference) ([]byte, error)

// payloadReferenceReadError identifies a no-outcome failure while resolving or
// opening a referenced object. The attempt can be retried with the original input.
type payloadReferenceReadError struct{ cause error }

func (err *payloadReferenceReadError) Error() string { return err.cause.Error() }
func (err *payloadReferenceReadError) Unwrap() error { return err.cause }

func (r replayPayloadReader) readEnvelope(ctx context.Context, boundary payload.Boundary, raw json.RawMessage) (avro.Value, error) {
	var envelope struct {
		avroEnvelope
		External json.RawMessage `json:"external_payload"`
		Provider json.RawMessage `json:"external_storage"`
	}
	if json.Unmarshal(raw, &envelope) != nil || envelope.Codec != "avro" {
		return avro.Value{}, errors.New("payload envelope requires the Avro codec")
	}
	if len(envelope.Provider) != 0 {
		return avro.Value{}, &payloadReferenceReadError{cause: errors.New("external_payload_unsupported")}
	}
	if len(envelope.External) == 0 {
		return r.read(boundary, envelope.Blob)
	}
	if r.fetchExternal == nil {
		return avro.Value{}, &payloadReferenceReadError{cause: errors.New("external_payload_unsupported")}
	}
	ref, err := transport.ParseExternalPayloadEnvelope(raw)
	if err != nil {
		return avro.Value{}, &payloadReferenceReadError{cause: err}
	}
	body, err := r.fetchExternal(ctx, ref)
	if err != nil {
		return avro.Value{}, &payloadReferenceReadError{cause: err}
	}
	value, err := r.read(boundary, string(body))
	if err != nil {
		return avro.Value{}, &payloadReferenceReadError{cause: err}
	}
	return value, nil
}
