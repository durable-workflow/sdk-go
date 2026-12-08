package transport

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"math"
	"mime"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"
)

const (
	externalReferenceSchema = "durable-workflow.v2.runtime-external-payload-reference.v1"
	externalTransportSchema = "durable-workflow.v2.runtime-external-payload-transport.v1"
	externalUploadSchema    = "durable-workflow.v2.runtime-external-payload-upload.v1"
	externalUploadPath      = "/api/external-payloads/v1"
	externalFetchBase       = externalUploadPath + "/"
	externalContentType     = "application/octet-stream"
	externalCodecHeader     = "X-Durable-Workflow-Payload-Codec"
	externalSizeHeader      = "X-Durable-Workflow-Payload-Size"
	externalDigestHeader    = "X-Durable-Workflow-Payload-SHA256"
	externalIntegrityCode   = "external_payload_integrity_mismatch"
)

var externalReferenceID = regexp.MustCompile(`^ep_[0123456789ABCDEFGHJKMNPQRSTVWXYZ]{26}$`)

// ExternalPayloadReference is the validated identity of a runtime-owned payload.
type ExternalPayloadReference struct {
	ID     string
	Size   int64
	Digest string
}

// ParseExternalPayloadEnvelope accepts the runtime's two-field Avro envelope.
func ParseExternalPayloadEnvelope(raw json.RawMessage) (ExternalPayloadReference, error) {
	var envelope map[string]json.RawMessage
	var codec string
	if json.Unmarshal(raw, &envelope) != nil || len(envelope) != 2 ||
		json.Unmarshal(envelope["codec"], &codec) != nil || codec != "avro" {
		return ExternalPayloadReference{}, errors.New("external_payload_unsupported")
	}
	return ParseExternalPayloadReference(envelope["external_payload"])
}

func ParseExternalPayloadReference(raw json.RawMessage) (ExternalPayloadReference, error) {
	var ref struct {
		Schema string `json:"schema"`
		ID     string `json:"reference_id"`
		Codec  string `json:"codec"`
		Size   *int64 `json:"size_bytes"`
		Digest string `json:"sha256"`
	}
	var fields map[string]json.RawMessage
	if json.Unmarshal(raw, &fields) != nil || len(fields) != 5 {
		return ExternalPayloadReference{}, errors.New("external_payload_unsupported")
	}
	for _, field := range []string{"schema", "reference_id", "codec", "size_bytes", "sha256"} {
		if _, found := fields[field]; !found {
			return ExternalPayloadReference{}, errors.New("external_payload_unsupported")
		}
	}
	if json.Unmarshal(raw, &ref) != nil || ref.Schema != externalReferenceSchema ||
		!externalReferenceID.MatchString(ref.ID) || (ref.Codec != "" && ref.Codec != "avro") ||
		ref.Size == nil || *ref.Size < 0 || len(ref.Digest) != sha256.Size*2 {
		return ExternalPayloadReference{}, errors.New("external_payload_unsupported")
	}
	if _, err := hex.DecodeString(ref.Digest); err != nil {
		return ExternalPayloadReference{}, errors.New("external_payload_unsupported")
	}
	return ExternalPayloadReference{ID: ref.ID, Size: *ref.Size, Digest: strings.ToLower(ref.Digest)}, nil
}

// Verify checks the exact stored bytes before any Avro decoding.
func (ref ExternalPayloadReference) Verify(body []byte) error {
	if int64(len(body)) != ref.Size {
		return errors.New(externalIntegrityCode)
	}
	digest := sha256.Sum256(body)
	if hex.EncodeToString(digest[:]) != ref.Digest {
		return errors.New(externalIntegrityCode)
	}
	return nil
}

// ExternalPayloadTransport is the Server's advertised namespace byte transport.
type ExternalPayloadTransport struct {
	Schema          string `json:"schema"`
	Version         int    `json:"version"`
	ReferenceSchema string `json:"reference_schema"`
	Upload          struct {
		Method      string `json:"method"`
		Path        string `json:"path"`
		ContentType string `json:"content_type"`
	} `json:"upload"`
	Fetch struct {
		Method       string `json:"method"`
		PathTemplate string `json:"path_template"`
		ContentType  string `json:"content_type"`
	} `json:"fetch"`
	Limits struct {
		MaxBytes       int64 `json:"max_payload_bytes"`
		TimeoutSeconds int64 `json:"request_timeout_seconds"`
	} `json:"limits"`
}

func (capability ExternalPayloadTransport) validLimits() bool {
	return capability.Limits.MaxBytes > 0 && capability.Limits.TimeoutSeconds > 0 &&
		capability.Limits.TimeoutSeconds <= int64(math.MaxInt64/time.Second)
}

// UploadExternalPayload sends one previously encoded Avro blob. The returned
// wire reference is bound to the exact bytes sent in the request.
func (c *HTTP) UploadExternalPayload(ctx context.Context, capability ExternalPayloadTransport, blob string) (ref ExternalPayloadReference, wire json.RawMessage, err error) {
	const operation = "upload external payload"
	if capability.Schema != externalTransportSchema || capability.Version != 1 || capability.ReferenceSchema != externalReferenceSchema ||
		capability.Upload.Method != http.MethodPost || capability.Upload.Path != externalUploadPath ||
		capability.Upload.ContentType != externalContentType || !capability.validLimits() {
		return ref, nil, c.WrapError(operation, "external_payload_unsupported", nil)
	}
	if len(blob) == 0 || int64(len(blob)) > capability.Limits.MaxBytes {
		return ref, nil, c.WrapError(operation, "external_payload_oversized", nil)
	}
	ctx, cancel := context.WithTimeout(ctx, time.Duration(capability.Limits.TimeoutSeconds)*time.Second)
	defer cancel()
	var status int
	if c.metrics != nil {
		start := time.Now()
		defer func() { c.recordRequest(ctx, http.MethodPost, externalUploadPath, status, time.Since(start), err) }()
	}
	request, err := c.newRequest(ctx, http.MethodPost, externalUploadPath, strings.NewReader(blob))
	if err != nil {
		return ref, nil, c.WrapError(operation, "invalid_request", err)
	}
	digest := sha256.Sum256([]byte(blob))
	checksum := hex.EncodeToString(digest[:])
	request.Header.Set("Accept", "application/json")
	request.Header.Set("Content-Type", externalContentType)
	request.Header.Set(externalCodecHeader, "avro")
	request.Header.Set(externalSizeHeader, strconv.Itoa(len(blob)))
	request.Header.Set(externalDigestHeader, checksum)

	client := *c.http
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	response, err := client.Do(request)
	if err != nil {
		return ref, nil, c.WrapError(operation, "request_failed", err)
	}
	defer response.Body.Close()
	status = response.StatusCode
	if status < 200 || status >= 300 {
		return ref, nil, c.decodeResponse(operation, response, nil)
	}
	invalid := &Error{Operation: operation, Endpoint: c.endpoint, StatusCode: status, Code: "invalid_external_payload_receipt"}
	contentType, _, err := mime.ParseMediaType(response.Header.Get("Content-Type"))
	if status != http.StatusCreated || err != nil || contentType != "application/json" {
		return ref, nil, invalid
	}
	var receipt struct {
		Schema    string          `json:"schema"`
		Version   int             `json:"transport_version"`
		Reference json.RawMessage `json:"reference"`
	}
	if err := c.decodeResponse(operation, response, &receipt); err != nil {
		return ref, nil, err
	}
	if receipt.Schema != externalUploadSchema || receipt.Version != 1 {
		return ref, nil, invalid
	}
	verified, err := ParseExternalPayloadReference(receipt.Reference)
	if err != nil {
		invalid.cause = err
		return ref, nil, invalid
	}
	var identity struct {
		Codec string `json:"codec"`
	}
	if err := json.Unmarshal(receipt.Reference, &identity); err != nil || identity.Codec != "avro" {
		return ref, nil, invalid
	}
	if verified.Size != int64(len(blob)) || verified.Digest != checksum {
		return ref, nil, &Error{Operation: operation, Endpoint: c.endpoint, StatusCode: status, Code: externalIntegrityCode}
	}
	return verified, receipt.Reference, nil
}

// FetchExternalPayload fetches an Avro blob from the client's own namespace.
func (c *HTTP) FetchExternalPayload(ctx context.Context, capability ExternalPayloadTransport, ref ExternalPayloadReference) (data []byte, err error) {
	const operation = "fetch external payload"
	if capability.Schema != externalTransportSchema || capability.ReferenceSchema != externalReferenceSchema ||
		capability.Fetch.Method != http.MethodGet || capability.Fetch.PathTemplate != externalFetchBase+"{referenceId}" ||
		capability.Fetch.ContentType != externalContentType || !capability.validLimits() {
		return nil, c.WrapError(operation, "external_payload_unsupported", nil)
	}
	if !externalReferenceID.MatchString(ref.ID) || ref.Size < 0 || ref.Size == math.MaxInt64 || ref.Size > capability.Limits.MaxBytes {
		return nil, c.WrapError(operation, "external_payload_oversized", nil)
	}
	ctx, cancel := context.WithTimeout(ctx, time.Duration(capability.Limits.TimeoutSeconds)*time.Second)
	defer cancel()
	path := externalFetchBase + ref.ID
	var status int
	if c.metrics != nil {
		start := time.Now()
		defer func() { c.recordRequest(ctx, http.MethodGet, path, status, time.Since(start), err) }()
	}
	request, err := c.newRequest(ctx, http.MethodGet, path, nil)
	if err != nil {
		return nil, c.WrapError(operation, "invalid_request", err)
	}
	size := strconv.FormatInt(ref.Size, 10)
	request.Header.Set("Accept", externalContentType)
	request.Header.Set(externalCodecHeader, "avro")
	request.Header.Set(externalSizeHeader, size)
	request.Header.Set(externalDigestHeader, ref.Digest)

	// A runtime reference may never redirect the request or its credentials.
	client := *c.http
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	response, err := client.Do(request)
	if err != nil {
		return nil, c.WrapError(operation, "request_failed", err)
	}
	defer response.Body.Close()
	status = response.StatusCode
	if status < 200 || status >= 300 {
		return nil, c.decodeResponse(operation, response, nil)
	}
	failure := &Error{Operation: operation, Endpoint: c.endpoint, StatusCode: status, Code: externalIntegrityCode}
	contentType, _, err := mime.ParseMediaType(response.Header.Get("Content-Type"))
	if status != http.StatusOK || err != nil || contentType != externalContentType ||
		response.Header.Get(externalCodecHeader) != "avro" || response.Header.Get(externalSizeHeader) != size ||
		response.Header.Get(externalDigestHeader) != ref.Digest ||
		(response.ContentLength >= 0 && response.ContentLength != ref.Size) {
		return nil, failure
	}
	body, err := io.ReadAll(io.LimitReader(response.Body, ref.Size+1))
	if err != nil {
		return nil, &Error{Operation: operation, Endpoint: c.endpoint, StatusCode: status, Code: "response_read_failed", cause: err}
	}
	if err := ref.Verify(body); err != nil {
		return nil, failure
	}
	return body, nil
}
