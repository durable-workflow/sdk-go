# Go worker lifecycle evidence

Use Go 1.26 or 1.27 and Python 3.11 or newer. The verifier downloads the
exact SDK module into a fresh cache using the public Go proxy and checksum
database. It reports the authenticated Go module sum and the SHA-256 of the
downloaded module ZIP. Copy its `sdk` object into the lifecycle receipt
produced by the installed test.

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

For the Go SIGTERM driver's single observation, put the emitted object at
`cases.sigterm_drain` in the shared receipt, copy the module identity into
`sdk`, and supply the observed Native artifact identity in `runtime`.
Validate that receipt with `source-preflight --case sigterm_drain` and the
same corpus and receipt arguments shown above.
