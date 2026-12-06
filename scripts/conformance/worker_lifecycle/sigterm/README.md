# SIGTERM drain

Run this scenario on Linux with a disposable Native Server using SQLite and a
loopback endpoint. Set `DW_ENDPOINT` to the Server URL and supply its development
credential through `DW_AUTH_TOKEN` when authentication is enabled. Set
`DW_LIFECYCLE_FIXTURE` to the local `worker-lifecycle-v1.json` from the pinned
[shared lifecycle contract](https://github.com/durable-workflow/.github/tree/fe82fd46f1c8b10652d28a1e067d2f2a67995631/conformance/lifecycle).
The driver verifies the fixture digest before reading the exit limit.

```sh
go run ./scripts/conformance/worker_lifecycle/sigterm > sigterm-drain.json
```

The driver starts a workflow on a fresh queue and lets its activity-only child
process take the first attempt. The child reports when the callback starts and
when its signal context begins draining. Only then does the driver let the
callback complete. The scenario measures process exit with a monotonic clock,
counts poll requests at the SDK's HTTP boundary, and checks the original
attempt's completion against the selected run's complete Native export.

The managed worker uses its [Go defaults](../../../../worker/worker.go)
of 20 seconds to drain, a further 500 ms of activity grace after cancellation,
and a 4-second budget for deregistration.

The JSON is the `cases.sigterm_drain` value for the shared lifecycle receipt.
It carries synthetic run and attempt identities, timestamps, and counts.
Running from this checkout is a source preflight. The installed job must build
the scenario against an exact published Go module version, record the artifact
tuple and validate the receipt with the shared verifier.

Run the same installed scenario executable with `--sdk-build-info` to obtain
the receipt's `sdk_build` value. It reports the compiled SDK dependency's
module path, version, checksum, and whether a replacement was used. A binary
built with the SDK as its main module has no installed dependency to report.

The `terminal-report` argument runs the terminal failure control. Keep
`DW_LIFECYCLE_FIXTURE` in the shared checkout with its sibling
`../failures/failure-envelope-v1.json`. The driver holds the selected SDK report
at the HTTP transport, signals the worker, and releases the report once the
worker begins draining. It reads the attempt, terminal failure, and effective
retry policy from Native history, then writes the `cases.terminal_report`
value. For a focused receipt, run the shared
`conformance/lifecycle/check_receipts.py` with
`--case sigterm_drain --case terminal_report`.
