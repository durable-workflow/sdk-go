package client

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
)

// ClusterInfo describes the Server's identity, protocol versions, capabilities
// and discovery paths returned by GET /api/cluster/info.
type ClusterInfo struct {
	// Version is the Server's reported release version (for example "3.73.0").
	Version string
	// Implementation names the Server runtime (for example "rust").
	Implementation string
	// Development reports whether the Server is a development build.
	Development bool
	// ServerID identifies the answering Server instance when advertised.
	ServerID string
	// DefaultNamespace is the Server's default namespace name.
	DefaultNamespace string
	// PayloadCodec is the advertised wire payload codec (for example "avro").
	PayloadCodec string
	// ControlPlaneVersion is the advertised control-plane API version.
	ControlPlaneVersion string
	// WorkerProtocolVersion is the advertised worker-protocol version.
	WorkerProtocolVersion string
	// Capabilities holds the raw JSON descriptors under the top-level
	// capabilities object (booleans, structured descriptors such as
	// timeout_cleanup, or lists such as payload_codecs). Use HasCapability
	// for boolean and {"supported": true} checks.
	Capabilities map[string]json.RawMessage
	// Discovery maps named discovery document keys to their Server paths.
	Discovery map[string]string
	// WorkerCapabilities holds the raw JSON descriptors under
	// worker_protocol.server_capabilities, keyed by capability name.
	WorkerCapabilities map[string]json.RawMessage
	// Raw holds the complete JSON body returned by GET /api/cluster/info.
	Raw json.RawMessage
}

// HasCapability reports whether the Server advertised capability name as
// supported in ClusterInfo.Capabilities, accepting either JSON true or an
// object with {"supported": true}.
func (i ClusterInfo) HasCapability(name string) bool {
	raw, ok := i.Capabilities[name]
	if !ok || len(raw) == 0 {
		return false
	}
	var flag bool
	if json.Unmarshal(raw, &flag) == nil {
		return flag
	}
	var descriptor struct {
		Supported bool `json:"supported"`
	}
	return json.Unmarshal(raw, &descriptor) == nil && descriptor.Supported
}

// ClusterInfo reads the Server's discovery document from GET /api/cluster/info
// for the client's namespace. Callers and agent tooling use it to inspect the
// Server version, protocol versions, control-plane and worker capabilities, and
// discovery links before running or repairing workflows.
//
// A response that isn't a JSON object naming a version returns an *Error with
// Code "invalid_cluster_info".
func (c *Client) ClusterInfo(ctx context.Context) (ClusterInfo, error) {
	const operation = "read cluster info"
	if c == nil || c.http == nil {
		return ClusterInfo{}, errors.New("cluster info requires a configured client")
	}
	var raw json.RawMessage
	if err := c.request(ctx, operation, http.MethodGet, "/api/cluster/info", nil, &raw); err != nil {
		return ClusterInfo{}, err
	}
	var parsed struct {
		Version          string                     `json:"version"`
		Implementation   string                     `json:"implementation"`
		Development      bool                       `json:"development"`
		ServerID         string                     `json:"server_id"`
		DefaultNamespace string                     `json:"default_namespace"`
		PayloadCodec     string                     `json:"payload_codec"`
		Capabilities     map[string]json.RawMessage `json:"capabilities"`
		Discovery        json.RawMessage            `json:"discovery"`
		ControlPlane     struct {
			Version string `json:"version"`
		} `json:"control_plane"`
		WorkerProtocol struct {
			Version            string                     `json:"version"`
			ServerCapabilities map[string]json.RawMessage `json:"server_capabilities"`
		} `json:"worker_protocol"`
	}
	invalid := &Error{Operation: operation, Endpoint: c.http.Endpoint(), Code: "invalid_cluster_info"}
	if err := json.Unmarshal(raw, &parsed); err != nil || parsed.Version == "" {
		return ClusterInfo{}, invalid
	}
	var discovery map[string]string
	if len(parsed.Discovery) > 0 && string(parsed.Discovery) != "null" {
		var rawDiscovery map[string]json.RawMessage
		if json.Unmarshal(parsed.Discovery, &rawDiscovery) == nil && len(rawDiscovery) > 0 {
			discovery = make(map[string]string, len(rawDiscovery))
			for key, value := range rawDiscovery {
				var text string
				if json.Unmarshal(value, &text) == nil {
					discovery[key] = text
				}
			}
		}
	}
	var capabilities map[string]json.RawMessage
	if len(parsed.Capabilities) > 0 {
		capabilities = make(map[string]json.RawMessage, len(parsed.Capabilities))
		for key, value := range parsed.Capabilities {
			capabilities[key] = append(json.RawMessage(nil), value...)
		}
	}
	var workerCaps map[string]json.RawMessage
	if len(parsed.WorkerProtocol.ServerCapabilities) > 0 {
		workerCaps = make(map[string]json.RawMessage, len(parsed.WorkerProtocol.ServerCapabilities))
		for key, value := range parsed.WorkerProtocol.ServerCapabilities {
			workerCaps[key] = append(json.RawMessage(nil), value...)
		}
	}
	return ClusterInfo{
		Version:               parsed.Version,
		Implementation:        parsed.Implementation,
		Development:           parsed.Development,
		ServerID:              parsed.ServerID,
		DefaultNamespace:      parsed.DefaultNamespace,
		PayloadCodec:          parsed.PayloadCodec,
		ControlPlaneVersion:   parsed.ControlPlane.Version,
		WorkerProtocolVersion: parsed.WorkerProtocol.Version,
		Capabilities:          capabilities,
		Discovery:             discovery,
		WorkerCapabilities:    workerCaps,
		Raw:                   append(json.RawMessage(nil), raw...),
	}, nil
}
