// Package transport sends versioned Durable Workflow HTTP requests.
package transport

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"time"

	"go.durable-workflow.com/sdk/metrics"
)

// Config configures an HTTP client for one endpoint and namespace.
type Config struct {
	Endpoint   string
	Namespace  string
	Token      string
	HTTPClient *http.Client
	Logger     *slog.Logger
	Metrics    metrics.Recorder
	Plane      string
}

// HTTP sends requests for one namespace.
type HTTP struct {
	endpoint    string
	namespace   string
	token       string
	http        *http.Client
	logger      *slog.Logger
	metrics     metrics.Recorder
	metricPlane string
	// leaseToken is the worker's registration token, attached to its lease
	// requests when the server advertises lease_registration_token.
	leaseToken string
}

// leaseRequestPath matches the worker lease requests that prove the lease
// with the owner's registration token.
var leaseRequestPath = regexp.MustCompile(`^/api/worker/(?:workflow|activity|query|update-validation)-tasks/[^/]+/` +
	`(?:complete|fail|heartbeat|history|deliver-cancellation|cancellation-scopes/(?:open|prepare|deliver|checkpoint)` +
	`|renew-lease|acknowledge-cancellation|continuation/(?:history|complete)|approve|reject)$`)

// workerHeartbeatPath is the fleet heartbeat, which proves the worker's
// registration with the same token.
const workerHeartbeatPath = "/api/worker/heartbeat"

// SetLeaseRegistrationToken attaches token to every later lease request this
// client sends, or stops attaching one when token is empty. A lease owner and
// attempt are visible to other workers; the token proves the request comes
// from the registration that holds the lease.
func (c *HTTP) SetLeaseRegistrationToken(token string) {
	c.leaseToken = token
}

// withLeaseCredential adds registration_token to a lease request or fleet
// heartbeat body that does not already carry one.
func (c *HTTP) withLeaseCredential(method, path string, data []byte) ([]byte, error) {
	if c.leaseToken == "" || method != http.MethodPost || (!leaseRequestPath.MatchString(path) && path != workerHeartbeatPath) {
		return data, nil
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(data, &fields); err != nil || fields == nil {
		return data, nil
	}
	if _, present := fields["registration_token"]; present {
		return data, nil
	}
	token, err := json.Marshal(c.leaseToken)
	if err != nil {
		return nil, err
	}
	fields["registration_token"] = token
	return json.Marshal(fields)
}

// New constructs a client without sending a request. Endpoint is the Server
// base URL, before the SDK-owned /api suffix.
func New(config Config) (*HTTP, error) {
	endpoint, err := url.Parse(config.Endpoint)
	if err != nil || (endpoint.Scheme != "http" && endpoint.Scheme != "https") ||
		endpoint.Hostname() == "" || endpoint.User != nil ||
		endpoint.RawQuery != "" || endpoint.ForceQuery || endpoint.Fragment != "" {
		return nil, errors.New("Durable Workflow endpoint must be an HTTP or HTTPS base URL")
	}
	if strings.HasSuffix(strings.TrimRight(endpoint.Path, "/"), "/api") {
		return nil, errors.New("Durable Workflow endpoint must omit the SDK-owned /api suffix")
	}
	if config.Namespace == "" {
		config.Namespace = "default"
	}
	if config.Plane == "" {
		config.Plane = "control"
	}
	if config.HTTPClient == nil {
		config.HTTPClient = &http.Client{
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		}
	}
	return &HTTP{
		endpoint:    strings.TrimRight(endpoint.String(), "/"),
		namespace:   config.Namespace,
		token:       config.Token,
		http:        config.HTTPClient,
		logger:      config.Logger,
		metrics:     config.Metrics,
		metricPlane: config.Plane,
	}, nil
}

// Error reports a failed HTTP request. Code is the server's reason
// when one is available. StatusCode is zero when the Server sent no response.
type Error struct {
	// Operation is the request operation that failed.
	Operation string
	// Endpoint is the configured Server base URL.
	Endpoint string
	// Code is the server's reason or a stable SDK code.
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

// Unwrap returns the retained cause.
func (err *Error) Unwrap() error {
	return err.cause
}

// Public converts an Error for an errors.As target declared in a public
// package. The client package installs it, so a worker request failure also
// matches *client.Error.
var Public func(*Error, any) bool

// As lets errors.As match the public client error type.
func (err *Error) As(target any) bool {
	return Public != nil && Public(err, target)
}

// ClientError copies the HTTP failure's SDK fields and context cause. Other
// errors pass through unchanged.
func ClientError(err error) error {
	var request *Error
	if !errors.As(err, &request) {
		return err
	}
	failure := *request
	failure.cause = nil
	switch {
	case errors.Is(request.cause, context.Canceled):
		failure.cause = context.Canceled
	case errors.Is(request.cause, context.DeadlineExceeded):
		failure.cause = context.DeadlineExceeded
	}
	return &failure
}

// Endpoint is the Server base URL.
func (c *HTTP) Endpoint() string {
	return c.endpoint
}

// Namespace is the namespace on each request.
func (c *HTTP) Namespace() string {
	return c.namespace
}

// WithMinimumTimeout returns a transport whose finite HTTP timeout is at least
// minimum. It preserves the original transport's timeout for other requests.
func (c *HTTP) WithMinimumTimeout(minimum time.Duration) *HTTP {
	if c.http.Timeout <= 0 || c.http.Timeout >= minimum {
		return c
	}
	copyClient := *c.http
	copyClient.Timeout = minimum
	copyTransport := *c
	copyTransport.http = &copyClient
	return &copyTransport
}

// WrapError returns a transport error that retains the underlying cause.
func (c *HTTP) WrapError(operation, code string, cause error) *Error {
	return &Error{Operation: operation, Endpoint: c.endpoint, Code: code, cause: cause}
}

// Request sends a JSON request. The caller selects the protocol header and version.
// An output with DecodeRefusal(int, []byte) can receive a bounded JSON refusal
// body before Request returns the transport error.
func (c *HTTP) Request(ctx context.Context, operation, method, path, header, version string, body, output any, extras ...Header) (err error) {
	var status int
	if c.metrics != nil {
		start := time.Now()
		defer func() { c.recordRequest(ctx, method, path, status, time.Since(start), err) }()
	}
	if c.logger != nil && c.logger.Enabled(ctx, slog.LevelDebug) {
		start := time.Now()
		defer func() {
			c.logger.DebugContext(ctx, "Durable Workflow HTTP request",
				"operation", operation, "method", method, "status", status,
				"duration", time.Since(start), "failed", err != nil)
		}()
	}
	var input *bytes.Reader
	if body != nil {
		data, err := json.Marshal(body)
		if err != nil {
			return err
		}
		if data, err = c.withLeaseCredential(method, path, data); err != nil {
			return err
		}
		input = bytes.NewReader(data)
	} else {
		input = bytes.NewReader(nil)
	}
	request, err := c.newRequest(ctx, method, path, input)
	if err != nil {
		return &Error{Operation: operation, Endpoint: c.endpoint, Code: "invalid_request", cause: err}
	}
	request.Header.Set("Accept", "application/json")
	if header != "" {
		request.Header.Set(header, version)
	}
	for _, extra := range extras {
		request.Header.Set(extra.Name, extra.Value)
	}
	if body != nil {
		request.Header.Set("Content-Type", "application/json")
	}

	response, err := c.http.Do(request)
	if err != nil {
		return &Error{Operation: operation, Endpoint: c.endpoint, Code: "request_failed", cause: err}
	}
	status = response.StatusCode
	defer response.Body.Close()
	return c.decodeResponse(operation, response, output)
}

// Header adds a header to one request.
type Header struct {
	Name  string
	Value string
}

func (c *HTTP) newRequest(ctx context.Context, method, path string, body io.Reader) (*http.Request, error) {
	request, err := http.NewRequestWithContext(ctx, method, c.endpoint+path, body)
	if err != nil {
		return nil, err
	}
	request.Header.Set("X-Namespace", c.namespace)
	if c.token != "" {
		request.Header.Set("Authorization", "Bearer "+c.token)
	}
	return request, nil
}

const (
	maxResponseBytes = 16 << 20
	maxErrorBytes    = 64 << 10
)

func (c *HTTP) decodeResponse(operation string, response *http.Response, output any) error {
	refused := response.StatusCode < 200 || response.StatusCode >= 300
	limit := maxResponseBytes
	if refused {
		limit = maxErrorBytes
	}
	failure := &Error{Operation: operation, Endpoint: c.endpoint, StatusCode: response.StatusCode}
	body, err := io.ReadAll(io.LimitReader(response.Body, int64(limit)+1))
	if len(body) > limit {
		failure.Code = "response_too_large"
		failure.cause = err
		return failure
	}
	if err != nil {
		failure.Code = "response_read_failed"
		failure.cause = err
		return failure
	}
	if refused {
		var refusal struct {
			Reason            string          `json:"reason"`
			Code              string          `json:"code"`
			RetryAfterSeconds json.RawMessage `json:"retry_after_seconds"`
		}
		failure.Code = "request_refused"
		if err := json.Unmarshal(body, &refusal); err == nil {
			var delay int
			if json.Unmarshal(refusal.RetryAfterSeconds, &delay) == nil && delay > 0 {
				failure.RetryAfterSeconds = delay
			}
			switch {
			case refusal.Reason != "":
				failure.Code = refusal.Reason
			case refusal.Code != "":
				failure.Code = refusal.Code
			}
			if receiver, ok := output.(interface{ DecodeRefusal(int, []byte) }); ok {
				receiver.DecodeRefusal(response.StatusCode, body)
			}
		} else {
			failure.cause = err
		}
		return failure
	}
	if err := json.Unmarshal(body, output); err != nil {
		failure.Code = "invalid_response"
		failure.cause = err
		return failure
	}
	return nil
}
