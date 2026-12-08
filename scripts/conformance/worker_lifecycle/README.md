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

The [installed drain workflow](../../../.github/workflows/worker-drain.yml)
runs the SIGTERM drain and terminal report cases on each core version tag.
You can also dispatch the workflow from main with a published SDK tag. It
retains `go-worker-drain.json` after validating both cases with the shared
checker. The receipt identifies the public module ZIP, compiled SDK dependency,
and Native 3.49.0 amd64 image.

To run those two cases locally, use Docker, jq, OpenSSL, and Python with the
pinned corpus checkout above.

```sh
bash scripts/conformance/worker_lifecycle/run-drain.sh \
  go-worker-drain.json "$CORPUS_CHECKOUT" "$GO_RELEASE_TAG"
```

For the Go SIGTERM driver's single observation, put the emitted object at
`cases.sigterm_drain` in the shared receipt, copy the module identity into
`sdk`, and supply the observed Native artifact identity in `runtime`.
The supported runtime for this receipt is published Native 3.35.0 at index
`sha256:c23dd7b7e288fab2c69d04e6e837998d3f4684e4140a02247d8db16aa5097ec0`.
Validate the focused receipt with `source-preflight --case sigterm_drain`
and the same corpus and receipt arguments shown above.
