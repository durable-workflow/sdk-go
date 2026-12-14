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

For a published tag, check the final seven-cell receipt
against the shared corpus checkout at
`6a0e1b21c558ef14ea3f81d8cd3ac66f1867955e`.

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
of a finished published receipt always requires all seven cells. A receipt
with the provisional delivery cells is checked as the provisional matrix
(`check_receipts.py --provisional-matrix`). The worker
scenarios and the first published repeat are tracked in Go #7 and #1.

The [installed lifecycle workflow](../../../.github/workflows/worker-drain.yml)
runs all seven cases on each core version tag and on pull requests that
change these drivers. A pull request also runs them on its own commit, which
`run-lifecycle.sh` takes as a public Go pseudo-version and records as
`source-<pseudo-version>`. You can also dispatch it from main with a published
SDK tag. It retains `go-worker-lifecycle.json` after the shared checker
accepts all seven cases. The receipt identifies the public module ZIP, the
compiled SDK dependency and the Native 3.57.0 index
`sha256:50e353f1dc3b243867200b2573fffe047c2b567655e2dc2e57d8ab94175fd3ac`,
which runs with its default lease credential setting and a 4-second activity
lease so the recovery cases wait out one lease.

Before the cases, the recovery driver registers an activity worker and reads
whether it negotiated provisional activity delivery
(`activity_delivery_release_v1`, Go v1.4.0 and later). Such a worker never
starts an attempt for a held delivery, so its matrix replaces
`shutdown_deregistration` and `shutdown_expiry` with the two provisional cells
below, and the receipt is checked with `--provisional-matrix`.

| Case | Driver | What it proves |
| --- | --- | --- |
| `sigterm_drain` | `sigterm` | A running callback finishes, nothing new is polled after drain starts, and the worker exits within the budget. |
| `terminal_report` | `sigterm` | A non-retryable failure selected before SIGTERM is recorded once and not retried. |
| `shutdown_deregistration` | `recovery` | A claim held across SIGTERM never runs; deregistration retries it with `worker_deregistered`. |
| `shutdown_expiry` | `recovery` | A claim held by a killed worker is retried after `lease_expired`. |
| `shutdown_provisional_delivery` | `recovery` | A provisional delivery held across SIGTERM is released, never admitted; the replacement runs it as attempt 1 with one `ActivityStarted` and no retry. |
| `shutdown_provisional_expiry` | `recovery` | A provisional delivery held by a killed worker expires back to the queue; the replacement runs it as attempt 1 with no retry. |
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
