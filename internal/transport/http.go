// Package transport sends versioned Durable Workflow HTTP requests.
package transport

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
)

// Config configures an HTTP client for one endpoint and namespace.
type Config struct {
	Endpoint   string
	Namespace  string
	Token      string
	HTTPClient *http.Client
}

// HTTP sends requests for one namespace.
type HTTP struct {
	endpoint  string
	namespace string
	token     string
	http      *http.Client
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
	if config.HTTPClient == nil {
		config.HTTPClient = &http.Client{
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		}
	}
	return &HTTP{
		endpoint:  strings.TrimRight(endpoint.String(), "/"),
		namespace: config.Namespace,
		token:     config.Token,
		http:      config.HTTPClient,
	}, nil
}

// Error reports a failed HTTP request. Code is the server's reason
// when one is available. StatusCode is zero when the Server sent no response.
type Error struct {
	Operation  string
	Endpoint   string
	Code       string
	StatusCode int
	cause      error
}

func (err *Error) Error() string {
	if err.StatusCode != 0 {
		return fmt.Sprintf("%s at %s: HTTP %d (%s)", err.Operation, err.Endpoint, err.StatusCode, err.Code)
	}
	return fmt.Sprintf("%s at %s: %s", err.Operation, err.Endpoint, err.Code)
}

// Unwrap exposes context cancellation or deadline errors.
func (err *Error) Unwrap() error {
	return err.cause
}

// Endpoint is the Server base URL.
func (c *HTTP) Endpoint() string {
	return c.endpoint
}

// Namespace is the namespace on each request.
func (c *HTTP) Namespace() string {
	return c.namespace
}

// WrapContext returns a transport error that retains a context error.
func (c *HTTP) WrapContext(operation, code string, cause error) *Error {
	return &Error{Operation: operation, Endpoint: c.endpoint, Code: code, cause: cause}
}

// Request sends a JSON request. The caller selects the protocol header and version.
func (c *HTTP) Request(ctx context.Context, operation, method, path, header, version string, body, output any) error {
	var input *bytes.Reader
	if body != nil {
		data, err := json.Marshal(body)
		if err != nil {
			return err
		}
		input = bytes.NewReader(data)
	} else {
		input = bytes.NewReader(nil)
	}
	request, err := http.NewRequestWithContext(ctx, method, c.endpoint+path, input)
	if err != nil {
		return &Error{Operation: operation, Endpoint: c.endpoint, Code: "invalid_request"}
	}
	request.Header.Set("Accept", "application/json")
	request.Header.Set("X-Namespace", c.namespace)
	if header != "" {
		request.Header.Set(header, version)
	}
	if c.token != "" {
		request.Header.Set("Authorization", "Bearer "+c.token)
	}
	if body != nil {
		request.Header.Set("Content-Type", "application/json")
	}

	response, err := c.http.Do(request)
	if err != nil {
		cause := ctx.Err()
		if cause == nil && errors.Is(err, context.DeadlineExceeded) {
			cause = context.DeadlineExceeded
		}
		return c.WrapContext(operation, "request_failed", cause)
	}
	defer response.Body.Close()
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		var refusal struct {
			Reason string `json:"reason"`
			Code   string `json:"code"`
		}
		code := "request_refused"
		if err := json.NewDecoder(response.Body).Decode(&refusal); err == nil {
			switch {
			case refusal.Reason != "":
				code = refusal.Reason
			case refusal.Code != "":
				code = refusal.Code
			}
		}
		return &Error{Operation: operation, Endpoint: c.endpoint, Code: code, StatusCode: response.StatusCode}
	}
	if err := json.NewDecoder(response.Body).Decode(output); err != nil {
		return &Error{Operation: operation, Endpoint: c.endpoint, Code: "invalid_response", StatusCode: response.StatusCode, cause: ctx.Err()}
	}
	return nil
}
