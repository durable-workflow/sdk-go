# Durable Workflow Go SDK

[![Quality Gate](https://sonarcloud.io/api/project_badges/measure?project=durable-workflow_sdk-go&metric=alert_status)](https://sonarcloud.io/summary/new_code?id=durable-workflow_sdk-go)
[![CI](https://github.com/durable-workflow/sdk-go/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/durable-workflow/sdk-go/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

> **Pre-release prototype.** This repository is a design prototype of a Go SDK
> for [Durable Workflow](https://durable-workflow.com/), written against the
> published protocol. It has no release, its API will change without notice,
> and it must not be used in production. The first-party service-mode SDKs
> are [PHP](https://github.com/durable-workflow/sdk-php),
> [Python](https://github.com/durable-workflow/sdk-python) and
> [Rust](https://github.com/durable-workflow/sdk-rust).

The module path is `go.durable-workflow.com/sdk`.

## Run your first workflow

Use Go 1.26 or 1.27 and [Durable Workflow CLI 2.15.0](https://github.com/durable-workflow/cli/releases/tag/2.15.0).
On Linux x86-64, download and verify the CLI in one command.

```sh
curl -fsSLo dw https://github.com/durable-workflow/cli/releases/download/2.15.0/dw-linux-x86_64 && printf '%s  dw\n' 25429832996332d2e9cf15be084cc15156ab8afca878bbdeb33eb6197d77f221 | sha256sum -c - && chmod +x dw
```

In a Bash terminal, start the development server with a private token file
and let it choose a free loopback port.

```sh
workdir=$(mktemp -d)
printf '%s\n' "$workdir"
(umask 077; openssl rand -hex 24 > "$workdir/token")
./dw server:start-dev --host=127.0.0.1 --port=0 --db=sqlite \
  --data-dir="$workdir/data" --token-file="$workdir/token"
```

From this checkout in a second terminal, run the sample. Substitute the path
printed in the first terminal for `/path/to/workdir`. Set `DW_ENDPOINT` to
the listening address shown by the server.

```sh
DW_ENDPOINT="http://127.0.0.1:PORT" DW_AUTH_TOKEN="$(cat /path/to/workdir/token)" go run ./examples/firstworkflow
```

The program registers a Go worker, starts a selected run, completes its
workflow task and prints `Hello, Durable Workflow!`. An unavailable server
returns an error that includes its address. Stop the development server with
Ctrl+C when finished.

To use the sample from a separate module, copy
[`examples/firstworkflow/main.go`](examples/firstworkflow/main.go)
into an empty directory. Use a local SDK checkout until the first preview tag
is published. The preview will be installable with
`go get go.durable-workflow.com/sdk@latest`.
[Preview installation plan](https://github.com/durable-workflow/sdk-go/issues/8#issuecomment-7371914385)

```sh
go mod init hello-workflow
go mod edit -require=go.durable-workflow.com/sdk@v0.0.0
go mod edit -replace=go.durable-workflow.com/sdk=/path/to/sdk-go
DW_ENDPOINT="http://127.0.0.1:PORT" DW_AUTH_TOKEN="$(cat /path/to/workdir/token)" go run .
```

## Documentation

- [Durable Workflow documentation](https://durable-workflow.com/docs/2.0/)
- [Capability matrix](https://durable-workflow.com/docs/2.0/capabilities/)
- [Compatibility guide](https://durable-workflow.com/docs/2.0/compatibility/)

### Update input and replay failures

If the worker cannot decode the arguments of a newly claimed update or bind
them to the handler's input type, it fails the update before calling the
handler. The worker reports `update_argument_decode_failed` with a fixed
message and the run continues. The client exposes failure information through
`*client.UpdateFailedError`, including `FailureID` and `FailureMessage`.

On Native Server 3.35.0 the caller receives a failure ID and message. The
exception type appears in the unprotected `UpdateCompleted` history event
only. With payload protection, Native records `ProtectedUpdateFailed` and
returns “Protected update execution failed.” [Server #1508](https://github.com/durable-workflow/server/issues/1508)
tracks preserving the fixed code for protected failures.

When replay cannot decode or bind a committed update, the worker faults the
workflow task with `payload_type_mismatch` and the recorded history sequence.
A missing handler produces `update_handler_unavailable`. A compatible worker
can resume the same run in either case. During replay of a recorded success,
a handler error or panic, a result encoding failure or a changed result
produces `recorded_command_detail_mismatch`, which blocks replay and requires
repair.

[Prototype qualification on Native 3.33.2](https://github.com/durable-workflow/sdk-go/pull/44#issuecomment-7372306827)
· [Shared recovery fixture](https://github.com/durable-workflow/.github/blob/afec7cb95c7221f576f566da006c22a60ac82bdb/conformance/payloads/update-argument-decode-recovery-v1.json)

## Goals

The prototype is built around these rules. Each one is proved by a test or a
CI check before the prototype can become a preview release.

**Names and types are the contract.**

- Every workflow, activity, signal, query and update is bound to an explicit
  wire name through a typed reference, `Ref[In, Out]`, with one input struct
  and one result.
- Registration goes through a per-worker registry. Duplicates, alias
  collisions, unnamed closures and generic functions are refused with an error
  that names both registration sites, before the worker polls.
- Names are never derived from Go function symbols, and definition identity is
  never a binary hash.

**Determinism is the SDK's own job, and fixtures prove it.**

- Workflow tasks replay cold. The SDK owns the start and teardown of each
  task's goroutines, and tests run under `-race` with leak checks.
- Every runtime ordering is specified and fixture-tested.
- Runtime behaviour changes are recorded in history and gated across releases.
- `Patched` and `DeprecatePatch` handle code changes. The live worker and the
  offline replayer share one matcher and one registry.
- Payload decode failures, replay drift and workflow panics are recoverable
  task failures.

**Go-native and light.**

- The core package imports only the Go standard library and a hand-written
  Avro `Value` codec. CI enforces this dependency budget with `go list -deps`.
- A `client` package never imports worker code.
- APIs use `context`, `errors.As` targets, `log/slog`, and `Run(ctx)` and
  `Stop(ctx)`, which return once the worker has drained.
- Errors cross process boundaries as data: type, message, non-retryable flag
  and details. Go errors retain a local cause. Non-retryable is honoured
  anywhere in a wrap chain.
- Concrete client and handle types. Interfaces exist only for extension points.
- Testing helpers, the static analyzer and OpenTelemetry live in separate
  modules.
- No protobuf, gRPC or MD5.
- Tests run on the worker's own engine and against `dw server:start-dev`, not
  on a separate simulator.

## Payloads

Workflow payloads use the shared Durable Workflow Avro `Value` schema with
single-object framing, the same wire format as the PHP, Python and Rust SDKs.
The Go codec in the `avro` package is hand-written, matches the shared golden
vectors and malformed frames byte for byte, and maps Go values to and from the
eight schema branches. See the [mapping design note](docs/design/avro-value-mapping.md).

## Metrics

Set `client.Config.Metrics` or `worker.RegistrationConfig.Metrics` to a
`metrics.Recorder` to receive the shared client and worker counters and
seconds histograms. The recorder receives bounded route templates such as
`/workflows/{workflow_id}/runs/{run_id}`. Use a bounded set of worker queue
names to control label cardinality. Schedule-to-start samples come from the
Server's negotiated ready age at workflow or activity dispatch.
Configure the worker's recorder on its own registration. Omit the recorder
to disable recording. An interface holding a typed nil still counts as configured.
[Shared metric names and labels](https://github.com/durable-workflow/.github/blob/3b27830994a501fff53439436ab40c8affdce6e4/sdk-metrics/contract.json)

## Supported Go versions

The SDK supports the two most recent major Go releases, matching the Go
project's own [release policy](https://go.dev/doc/devel/release#policy).
Today that is Go 1.26 and Go 1.27.

- `go.mod` declares the older supported release (`go 1.26`). The SDK does not
  use language features or standard-library APIs newer than that release.
- CI runs vet, the race-enabled tests and the golden vectors on both supported
  releases.
- When a new major Go release ships, CI adds it, and a later SDK release raises
  the `go` directive to drop the release that left Go's support window. That
  change is recorded in the changelog.
- The Go version floor follows this policy, never a dependency: the core
  module has no third-party dependencies.

## Development

```sh
gofmt -l .
go vet ./...
go test -race ./...
scripts/ci/check-dependency-budget.sh
```

See [CONTRIBUTING.md](CONTRIBUTING.md) for the review and fixture rules.

## Security

See [SECURITY.md](SECURITY.md).

## License

[MIT](LICENSE)
