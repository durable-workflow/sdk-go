package transport

import (
	"net/http"
	"sync/atomic"
)

// CapabilitiesDigestHeader names the Server's capabilities that a worker has
// already seen (server#1262; Server docs/contracts/server-capabilities-digest.md).
//
// Every worker answer repeats the Server's capabilities, which are most of its
// bytes. If the request names their current digest, the Server sends only that
// digest instead. The worker reads the capabilities from its registration and
// from discovery, and from no other answer, so it never puts them back.
const CapabilitiesDigestHeader = "X-Durable-Workflow-Server-Capabilities-Digest"

const (
	// workerProtocolHeader marks a worker-plane request.
	workerProtocolHeader = "X-Durable-Workflow-Protocol-Version"
	registerPath         = "/api/worker/register"
)

// capabilitiesDigest is the digest that the Server's last worker answer named.
type capabilitiesDigest struct{ current atomic.Value }

// ask sets the header of a worker request to path. A registration needs the full
// capabilities, and so does a worker that knows no digest yet.
func (d *capabilitiesDigest) ask(request *http.Request, path string) {
	digest, known := d.current.Load().(string)
	if !known || path == registerPath {
		digest = "none"
	}
	request.Header.Set(CapabilitiesDigestHeader, digest)
}

// learn keeps the digest that an answer names.
func (d *capabilitiesDigest) learn(response *http.Response) {
	if digest := response.Header.Get(CapabilitiesDigestHeader); digest != "" {
		d.current.Store(digest)
	}
}
