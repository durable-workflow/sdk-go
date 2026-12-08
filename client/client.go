// Package client provides the control-plane client for Durable Workflow.
package client

import (
	"context"
	"log/slog"
	"net/http"

	"go.durable-workflow.com/sdk/internal/transport"
	"go.durable-workflow.com/sdk/metrics"
	"go.durable-workflow.com/sdk/payload"
)

// Config configures a client for a Server endpoint and namespace.
type Config struct {
	// Endpoint is the Server base URL before the /api path.
	Endpoint string
	// Namespace defaults to "default".
	Namespace string
	// Token authenticates requests in the HTTP Authorization header using Bearer.
	Token string
	// HTTPClient controls transport and redirects. When omitted, redirects
	// are refused. A supplied client's redirect policy applies.
	HTTPClient *http.Client
	// Logger receives request diagnostics at debug level. Nil disables them.
	Logger *slog.Logger
	// Metrics receives shared SDK instruments. Leave the interface nil to disable observations.
	// A typed nil still implements the recorder interface.
	Metrics metrics.Recorder
	// PayloadCodec protects new business payloads and opens recorded values.
	// Its zero value uses ordinary Avro. With a Protector, Namespace must
	// use the exact spelling registered on the Server.
	PayloadCodec payload.Codec
}

// Client sends control-plane requests for one namespace.
type Client struct {
	http         *transport.HTTP
	payloadCodec payload.Codec
}

// New constructs a client without sending a request. Endpoint is the Server
// base URL, before the SDK-owned /api suffix.
func New(config Config) (*Client, error) {
	http, err := transport.New(transport.Config{
		Endpoint: config.Endpoint, Namespace: config.Namespace, Token: config.Token,
		HTTPClient: config.HTTPClient, Logger: config.Logger, Metrics: config.Metrics,
	})
	if err != nil {
		return nil, err
	}
	return &Client{http: http, payloadCodec: config.PayloadCodec}, nil
}

// Error reports a failed control-plane request. Client HTTP failures expose
// context cancellation and deadlines through errors.Is and include the
// Server's status, reason, and retry hint when available.
type Error = transport.Error

func (c *Client) request(ctx context.Context, operation, method, path string, body, output any) error {
	return transport.ClientError(c.http.Request(ctx, operation, method, path, "X-Durable-Workflow-Control-Plane-Version", "2", body, output))
}
