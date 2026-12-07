# Standalone version marker replay

Run the Go reader against the original PHP 3.47.0, Python 2.39.0, and Rust
5.6.0 SQLite histories. Use the `conformance/cross-release-replay/sets`
directory at the [signed corpus revision](https://github.com/durable-workflow/.github/tree/0bab6b9e35e0af2fc9b24abdd34ff824091b3f32/conformance/cross-release-replay/sets).
The driver checks each history's SHA-256 before replaying it.

```sh
cd scripts/conformance/standalone_markers
GOWORK=off GOPROXY=off go run -buildvcs=false . /path/to/conformance/cross-release-replay/sets
```

The adapters read the recorded numeric decision and reproduce each runtime's
resume boundary and terminal result. The Python activity call uses its
original empty argument list.
