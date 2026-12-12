# Standalone workflow replay

Run the Go reader against the original PHP 3.47.0, Python 2.39.0, and Rust
5.6.0 SQLite version markers and the Python 2.39.0 compensation saga. Use
the `conformance/cross-release-replay/sets`
directory at the [signed corpus revision](https://github.com/durable-workflow/.github/tree/0bab6b9e35e0af2fc9b24abdd34ff824091b3f32/conformance/cross-release-replay/sets).
The driver checks each history's SHA-256 before replaying it.

Against the published SDK pinned in `go.mod`:

```sh
cd scripts/conformance/embedded_replay
go run -buildvcs=false ./cmd/standalone_replay /path/to/conformance/cross-release-replay/sets
```

Against a checkout of the SDK source:

```sh
cd scripts/conformance/embedded_replay
candidate_mod=$(mktemp --suffix=.mod)
cp go.mod "$candidate_mod"
go mod edit -modfile="$candidate_mod" -replace="go.durable-workflow.com/sdk=$(git rev-parse --show-toplevel)"
GOWORK=off GOPROXY=off go run -modfile="$candidate_mod" \
  -buildvcs=false ./cmd/standalone_replay /path/to/conformance/cross-release-replay/sets
```

The adapters read the recorded numeric decision and reproduce each runtime's
resume boundary and terminal result. The Python activity call uses its
original empty argument list.

The saga validates the two authored child arguments against the signed
fixture manifest, then uses the parent's recorded child failure to replay
compensation, the resume condition, and the terminal result.
