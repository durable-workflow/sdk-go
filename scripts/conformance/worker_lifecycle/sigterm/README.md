# SIGTERM drain

Run this scenario on Linux with a disposable Native Server using SQLite and a
loopback endpoint. Set `DW_ENDPOINT` to the Server URL and supply its development
credential through `DW_AUTH_TOKEN` when authentication is enabled.

```sh
go run ./scripts/conformance/worker_lifecycle/sigterm > sigterm-drain.json
```

The driver starts a workflow on a fresh queue and lets its activity-only child
process take the first attempt. The child reports when the callback starts and
when its signal context begins draining. Only then does the driver let the
callback complete. The scenario measures process exit with a monotonic clock,
counts poll requests at the SDK's HTTP boundary, and checks the original
attempt's completion against the selected run's complete Native export.

The JSON is the `cases.sigterm_drain` value for the [shared lifecycle
receipt](https://github.com/durable-workflow/.github/tree/fe82fd46f1c8b10652d28a1e067d2f2a67995631/conformance/lifecycle).
It carries synthetic run and attempt identities, timestamps, and counts.
Running from this checkout is a source preflight. The installed job must build
the scenario against an exact published Go module version, record the artifact
tuple and validate the receipt with the shared verifier.
