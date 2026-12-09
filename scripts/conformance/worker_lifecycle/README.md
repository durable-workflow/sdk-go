# Go worker lifecycle evidence

Use Go 1.26 or 1.27 and Python 3.11 or newer. The verifier downloads the
exact `go.durable-workflow.com/sdk` module into a fresh cache using the public Go proxy and checksum
database. It reports the authenticated Go module sum and the SHA-256 of the
downloaded module ZIP. The test receipt carries that identity in `sdk`.
Build the scenario in a separate module that requires the exact SDK version.
From the same executable that emits the observations, record the JSON output
of `"$SCENARIO_BINARY" --sdk-build-info` in `sdk_build`. The verifier checks
the build's dependency path, version and authenticated sum, and rejects a
local module replacement or workspace build.

For a published preview or stable tag, check the final seven-cell receipt
against the shared corpus checkout at
`fe82fd46f1c8b10652d28a1e067d2f2a67995631`.

```sh
python3 scripts/conformance/worker_lifecycle/verify.py published "$GO_RELEASE_TAG" \
  --corpus "$CORPUS_CHECKOUT" --receipt "$LIFECYCLE_RECEIPT"
```

For source preflight, use the public proxy's exact pseudo-version for the
source revision. Its receipt version starts with `source-`. A source
preflight can validate selected cells with repeated `--case` options.

```sh
python3 scripts/conformance/worker_lifecycle/verify.py source-preflight "$GO_PSEUDO_VERSION"
```

Either mode can print the module identity before a receipt exists. Validation
of a finished published receipt always requires all seven cells. The worker
scenarios and the first published repeat are tracked in Go #7 and #1.

The [installed lifecycle workflow](../../../.github/workflows/worker-drain.yml)
runs all seven cases on each core version tag and on pull requests that
change these drivers. You can also dispatch it from main with a published SDK
tag. It retains `go-worker-lifecycle.json` after the shared checker accepts all
seven cases. The receipt identifies the public module ZIP, the compiled SDK
dependency and the Native 3.50.1 index
`sha256:4848b3cf3a9a1e9b6bef29ac8c0c2cc723c23821dd670e5761134eaa83816ec7`,
which runs with its default lease credential setting and a 4-second activity
lease so the recovery cases wait out one lease.

| Case | Driver | What it proves |
| --- | --- | --- |
| `sigterm_drain` | `sigterm` | A running callback finishes, nothing new is polled after drain starts, and the worker exits within the budget. |
| `terminal_report` | `sigterm` | A non-retryable failure selected before SIGTERM is recorded once and not retried. |
| `shutdown_deregistration` | `recovery` | A claim held across SIGTERM never runs; deregistration retries it with `worker_deregistered`. |
| `shutdown_expiry` | `recovery` | A claim held by a killed worker is retried after `lease_expired`. |
| `fenced_worker_release` | `recovery` | A bounded drain releases a running callback as `worker_lost` under its own fence. |
| `stale_report` | `recovery` | A completion delayed past lease expiry and the retry is refused (`409 stale_attempt`, `recorded: false`); the replacement's outcome stands. |
| `cancellation_latency` | `recovery` | After canonical cancellation delivery, the callback stops within the SDK's observation interval, status request timeout and stop grace. |

To run them locally, use Docker, jq, OpenSSL and Python with the pinned corpus
checkout above.

```sh
bash scripts/conformance/worker_lifecycle/run-lifecycle.sh \
  go-worker-lifecycle.json "$CORPUS_CHECKOUT" "$GO_RELEASE_TAG"
```

Then check the published receipt and module identity together:

```sh
python3 scripts/conformance/worker_lifecycle/verify.py published "$GO_RELEASE_TAG" \
  --corpus "$CORPUS_CHECKOUT" --receipt go-worker-lifecycle.json
```
