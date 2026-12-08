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

For offline replay, use a read-only keyring with the keys that were active
when the history was written. Supply the exact namespace spelling from your
deployment configuration and provide any stored objects referenced by the
export.

```go
keyring, err := payloadcrypto.NewKeyring("", historyKeys)
if err != nil {
    return err
}
return worker.ReplayExport(ctx, registry, history, worker.ReplayOptions{
    PayloadCodec:     payload.Codec{Protector: keyring},
    PayloadNamespace: "payments",
    ExternalPayloads: storedObjects,
})
```

`worker.ReplayDirectory` and `worker.ReplayContinuation` accept the same
options. For histories that mix ordinary and protected frames during a
migration, set `AllowPlainRead` on the payload codec.

The public Go client and live worker use ordinary Avro. The keyring also works
directly with the standalone codec. Strict FIPS-only mode refuses
XChaCha20-Poly1305 when the keyring is constructed.
