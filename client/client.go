// Package client provides the control-plane client for Durable Workflow.
package client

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

// Config configures a client for a Server endpoint and namespace.
type Config struct {
	Endpoint   string
	Namespace  string
	Token      string
	HTTPClient *http.Client
}

// Client sends control-plane requests for one namespace.
type Client struct {
	endpoint  string
	namespace string
	token     string
	http      *http.Client
}

// New constructs a client without sending a request. Endpoint is the Server
// base URL, before the SDK-owned /api suffix.
func New(config Config) (*Client, error) {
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
	return &Client{
		endpoint:  strings.TrimRight(endpoint.String(), "/"),
		namespace: config.Namespace,
		token:     config.Token,
		http:      config.HTTPClient,
	}, nil
}

// Error reports a failed control-plane request. Code is the server's reason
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

func (c *Client) request(ctx context.Context, operation, method, path string, body any, output any) error {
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
	request.Header.Set("X-Durable-Workflow-Control-Plane-Version", "2")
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
		return &Error{Operation: operation, Endpoint: c.endpoint, Code: "request_failed", cause: cause}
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
