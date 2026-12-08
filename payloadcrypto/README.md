# Optional Go payload keyring

`go.durable-workflow.com/sdk/payloadcrypto` supplies an XChaCha20-Poly1305
keyring for the core SDK's `payload.Codec`. The keyring uses
`golang.org/x/crypto/chacha20poly1305` and gives each seal operation a random
24-byte nonce. The core module has no third-party dependency.

Provide 32-byte keys from your application's secret storage and give each key
a unique, stable ID. To rotate, build a new keyring with the old read keys and
select a new writer ID. An empty writer ID creates a read-only keyring.
The namespace and logical operation passed to `payload.Codec` must match the
destination that owns the original payload.

The Go client, worker and public offline replayer currently use ordinary Avro.
The keyring can be used directly with the standalone codec. Strict FIPS-only
mode refuses XChaCha20-Poly1305 when the keyring is constructed.
