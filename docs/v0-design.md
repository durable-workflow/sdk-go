# Go SDK v0 design

Status: historical. This record describes the v0 preview design. Go SDK
v1.0.0 is stable; see [Upgrading to v1](upgrading-to-v1.md) and the
[v1.0.0 plan](https://github.com/durable-workflow/sdk-go/issues/245).

This record defines the proposed v0 API and replay boundaries for [the prototype qualification
plan](https://github.com/durable-workflow/sdk-go/issues/1). Shared contract additions need review in
their owning repositories before v0 advertises them. The qualification plan tracks the evidence
required for preview.

## 1. Product posture and ownership

Record Go as an approved SDK with an owned, pre-release prototype and conformance coverage pending.
The sdk-go repository agent owns qualification, conformance, the protocol catalog entries, and the
release record. The recorded adoption signal is Laravel Go's addition of durable workflows. This
gives Go applications a reason to host workflow code in their own language. Preview status follows
the qualification plan. The breadth-policy update belongs in the shared manifest and its public
mirror. [Breadth policy change](https://github.com/durable-workflow/workflow/issues/1377)

## 2. Execution model

Replay every task from the start with a fresh dispatcher. The dispatcher owns a workflow coroutine
and the coroutines for SDK-controlled combinators. Expose typed futures with `Get`, `Select`, `All`,
and `Parallel` in v0. Defer a general workflow goroutine API. The dispatcher controls when each
branch runs and gives each branch an identity based on its authored order. History determines
recorded winners and cancellations. At a task boundary, suspended coroutines unwind at SDK yield
points and the dispatcher joins them. The event sequence orders recorded events within a run.
Tracked histories retain turn boundaries. When the history records an input application, replay
uses its recorded turn. [Dispatcher and replay](https://github.com/durable-workflow/sdk-go/issues/4)

### Activity and timer selection

`workflow.Select(ctx, futures...)` takes prepared futures of any result type through the sealed
`workflow.Awaitable` interface and reports the winner's position. This release accepts one activity
future followed by one timer future, so the member index on the wire equals the argument position.
Later releases can accept child, condition and nested members without a new signature. The
activity and timer are submitted together. Native records the winner when it
records the activity's terminal outcome or the timer firing, whichever comes first in history.
The history sequence breaks a tie when both outcomes have the same timestamp. An activity retry
leaves the selection pending. The worker resumes on the recorded winner and advances the workflow
clock to that event. The winner's `Get` returns its result or failure, and a loser's `Get` returns
`ErrSelectionLost`. `CancelLosers` targets the exact recorded operations and repeated calls emit
at most one cancellation. Replay preserves the winner and its applying turn.
[Selection fixture](../worker/selection_test.go)

### Parallel completion

`workflow.Parallel` groups sibling activities, sibling timers, or sibling condition waits. The
dispatcher starts and resumes successful branches in authored order, and the result slice follows
that order even when work finishes in reverse. Timer groups wait for every firing. Tracked timer
groups resume on the turn that applies the final firing.

An activity group wakes on the first terminal failure in history or the final success. A retry
leaves the barrier pending. On failure the dispatcher unwinds its parked branches and returns the
recorded activity error. On Native's legacy tracked activity path, the first later turn whose
history cut includes the qualifying outcome can resume the group. Offline replay also requires
evidence of the next authored command on that turn. A marked history requires its recorded input
application. [Activity barrier fixture](../worker/parallel_activity_test.go) ·
[Timer barrier fixture](../worker/parallel_test.go)

`workflow.PrepareActivity` snapshots arguments, and `PrepareActivityWithOptions` also snapshots
options, for a typed future. `workflow.PrepareTimer` prepares a timer future.
Its first `Get` schedules one operation. `workflow.All` schedules pending futures
as one activity or timer barrier and returns results in the order of its arguments.
Repeating a future in `All` repeats its output in that position and schedules
one activity. A terminal group failure is returned by each future scheduled by
that `All` call. A workflow can catch the group failure and complete. Offline
replay preserves that failure and treats the terminal cleanup of pending siblings
as part of closing the run. Create futures inside the workflow and return
suspension errors to the worker. [Activity future fixture](../worker/parallel_activity_test.go)

### Child cancellation

By default, `try_cancel` requests cancellation of an active child and lets the parent resume cleanup
once the request is recorded. `abandon` lets the parent enter cancellation cleanup while the child
continues. The command always names the policy, because a Server takes a missing one for `abandon`.
Both also apply to a child in a group or a race. `wait_cancellation_completed` waits for the recorded child resolution
before delivering cancellation at the parent's call. Replay binds the resolution to the child run
and the parent cancellation request. If the child finishes while the parent cancellation request
is pending, the child's result stays recorded and the parent still enters cancellation cleanup.
A cancellation delivered at the call before scheduling leaves the child unstarted.
[Child cancellation fixtures](../worker/workflow_child_cancellation_test.go) ·
[Installed cancellation evidence](https://github.com/durable-workflow/sdk-go/issues/7#issuecomment-7471981871)

### Condition waits

`workflow.AwaitCondition` checks the predicate before opening a wait. A signal wake runs the
matching signal handler before reevaluating the predicate. An update wake applies the committed
updates first. On a Native timeout, the dispatcher advances the workflow clock to the recorded
timeout and evaluates the predicate once more. A false signal wake can reopen a physical wait
under the same logical occurrence. With the occurrence deadline policy, it uses the remaining
budget from the original deadline. [Condition fixtures](../worker/condition_wait_test.go)

Condition groups take the next recorded wake in history order. They apply a shared signal once
and reevaluate its affected predicates in authored order. Reopened waits retain their sibling
identities. [Condition group fixture](../worker/parallel_condition_test.go)

On Native 3.46.0, a worker with a different authored revision can still claim a task from the
same queue. Use separate task queues while incompatible revisions coexist, and keep compatible
workers available for runs already on the old queue.

## 3. Context

Give workflow code a distinct `workflow.Context` with a replay-safe clock, durable cancellation, and
workflow-scoped values. Activities and external client calls use the standard library's
`context.Context`. Signal and update handlers inherit workflow values. Query handlers and update
validators receive read-only context types that expose observations and values without command
methods. A compile-time test should show that a read-only context cannot be passed to an operation
that emits commands. The distinct types prevent passing the workflow context to an ambient-clock API
by accident. [Replay-safe clock](https://github.com/durable-workflow/.github/issues/215)

Use `workflow.RandomInt64` and `workflow.RandomUUID` for values that must survive
replay. Each call records a side-effect result in workflow history. A retry of
an uncommitted task can generate a fresh value. For deterministic map traversal,
use `slices.Sorted(maps.Keys(values))` for ordered keys, then read the map in
that order.

## 4. Watchdog

Measure the time spent running workflow code between SDK yield points, excluding codec work. After
the diagnostic threshold, report the workflow and branch with the available stack. While a task
still has time to report safely under a healthy lease, the threshold only produces diagnostics.
Fence the stuck attempt against completion before its reporting budget expires. Report a
recoverable task failure when possible, or let the lease expire so the Server can redeliver the
task. The worker continues serving other tasks and can retire the stuck slot. A retired slot is
bounded, counted, and logged until process restart. Debugger mode may suppress watchdog diagnostics
while lease fencing remains in force.

The development worker warns after five seconds in workflow code by default.
Set `Config.WorkflowWarningAfter` to adjust the threshold, or
`Config.WorkflowDebugger` to suppress warnings when using a debugger.
An expired claim still retires its workflow slot in debugger mode. The warning
includes the workflow, run, branch and available Go stack.

Preview qualification needs separate fixtures for cooperative teardown and permanent non-yielding
code. The non-yielding fixture proves that another task can continue and that the original run
completes after deploying fixed workflow code. [Dispatcher and watchdog](https://github.com/durable-workflow/sdk-go/issues/4)

## 5. Typed references and registration

Give workflows, activities, signals, queries, and updates kind-specific typed references built
around `Ref[In, Out]`. Require an explicit wire name, a single input struct, and a result type. Use
a unit type for operations without a result. Methods, closures, and instantiated generic functions
can register with an explicit name. A per-worker registry rejects missing names and collisions,
preserves the original registration on failure, and prevents a worker with a failed registration
from polling. Collision errors report both registration sites. Separate dynamic string calls let Go
orchestrate an operation whose type lives in another SDK. Wire names remain stable across Go package
renames and compiler changes. [Typed
registration](https://github.com/durable-workflow/sdk-go/issues/3)

## 6. Patching

Expose `Patched` and `DeprecatePatch` as the versioning API. Reuse `record_version_marker` with the
existing frozen shape. Decide once per change ID and keep that decision on later calls. Use the
legacy branch when replay reaches a pre-marker history. Replay-aware logging covers the common
reason to inspect replay status. Stage activation so that compatible workers can understand the new
path before any worker authors it. The shared contract must preserve a legacy decision made while
activation was off, including when a later task revisits the patch after activation. An unknown
marker should produce a recoverable task failure so a compatible worker can resume it. These cases
need shared rolling-deploy fixtures before a preview ships. [Marker
contract](https://github.com/durable-workflow/workflow/blob/29a4ff543c695fa1881ed68fefbd44034598e78a/docs/api-stability.md#versionmarkerrecorded)
· [Staged activation](https://github.com/durable-workflow/workflow/issues/1379)

## 7. Payload mapping

Use the shared Avro `Value` schema and single-object framing for every durable value. Encode nil
slices, maps, and byte slices as null. Encode a non-nil empty `[]byte{}` as empty bytes, with empty
lists and empty maps using their respective branches. Sort map keys by their UTF-8 bytes for stable
Go output. Accept valid maps in any wire order. Preserve negative zero and the signed 64-bit range.
Reject non-finite floats, invalid UTF-8, non-string map keys, and unsigned values above
`math.MaxInt64` at the call site. Decode integers into `any` as `int64`. Use `json` field names for
structs, with unknown fields ignored by default and a strict mode for tests. These distinctions
matter when another SDK consumes the value or when serialized bytes are compared.

Keep time values explicit at the portable boundary. Supply a Go adapter that converts `time.Time` to
RFC 3339 text with its offset and available fractional-second precision and back. Reject implicit
encoding of `time.Duration`, even though its Go representation is an integer. For fields that need
portable durations, use an explicitly named signed int64 nanosecond value with checked conversion on
both ends, or an application-defined adapter if the consumer needs a different range or precision.
This makes the unit visible and avoids silently truncating a duration in a runtime with lower
precision. [Go mapping contract](https://github.com/durable-workflow/workflow/issues/1380) · [Avro
Value policy](https://durable-workflow.com/docs/polyglot/avro-value-protocol/)

Go implements the pinned, closed Avro `Value` schema with the standard library. Apache Avro's
supported language APIs do not include Go, and the core dependency budget excludes third-party
imports. The approved exception requires shared golden vectors and malformed frames to verify the
wire contract byte for byte. The shared mapping and cross-language cases remain part of preview
qualification. [Organization engineering
rules](https://github.com/durable-workflow/.github/blob/main/AGENTS.md#engineering-rules) · [Apache
Avro language APIs](https://avro.apache.org/docs/1.12.0/) · [Go codec
issue](https://github.com/durable-workflow/sdk-go/issues/6)

## 8. Errors, cancellation, and shutdown

Transport application failures as data. Give `*ApplicationError` a stable wire type, message,
non-retryable flag, and details. The cause stays local to the Go process and remains available
through `errors.Is` and `errors.As`. Report the innermost classified error's type, message, and details.
Use `durableworkflow.IsApplicationErrorType` to match the type of the application error exposed by
`errors.As`, including through an activity or child-workflow error. Matching is case-sensitive
and uses the full recorded type. Read `ActivityError.TimeoutKind` for a recorded activity timeout.
Honor non-retryable if any classified layer sets it. Use `context.Cause` to distinguish user cancellation, attempt timeout,
heartbeat timeout, shutdown, and `worker_lost`. An error returned from workflow code fails the run,
as in the Python and Rust SDKs. Its innermost `*ApplicationError` supplies the run failure's type,
message, and details, and a non-retryable decision anywhere in the chain is kept. Any other error
fails the run as `GoWorkflowFailure` with its error text. An unclassified activity timeout reports
`ActivityTimedOut`, and a child that closed without an application failure reports
`ChildWorkflowFailed`, `ChildWorkflowCancelled`, `ChildWorkflowTerminated` or
`ChildWorkflowTimedOut`. A workflow panic, a payload decode failure, and replay drift
(`ShapeMismatch`, `payload_type_mismatch`) stay recoverable task failures.
An activity panic becomes an activity failure with stack details. Stop polling when shutdown begins,
drain using `Stop(ctx)`, and report known outcomes on a separate budget while the worker still owns
the lease. This lets the caller distinguish local interruption from the remote result and protects
outcomes at the completion boundary. [Failure and lifecycle
issue](https://github.com/durable-workflow/sdk-go/issues/7) · [Shared failure
fixtures](https://github.com/durable-workflow/.github/issues/535) · [Shared lifecycle
fixtures](https://github.com/durable-workflow/.github/issues/536)

## 9. Definition identity

Use `worker.RegisterWorkflowWithOptions` with `WorkflowRegistrationOptions.Revision` to opt in to an authored definition revision for a
workflow type. The SDK sends `revision:v1:<revision>` in `workflow_definition_fingerprints` and
uses the same registration for offline replay. Keep the revision across equivalent builds, package
moves, and comment edits. Change it when the workflow's replay contract changes. A revision is
1 to 128 case-sensitive ASCII letters, digits, dots, underscores, or hyphens and starts with a letter
or digit.

Native can record a definition pin in `WorkflowStarted` when eligible registrations agree. A
matching live poller takes precedence for a pinned run. When none is live, an eligible replacement
that can validate the entry arguments may claim the task and attempt replay. A start with
disagreeing eligible registrations has no pin. See the [execution model](#2-execution-model)
for running incompatible revisions on separate queues.

A durable condition wait has an authored label and predicate revision. Go allocates its logical
occurrence from the branch path and branch-local wait ordinal. Parallel siblings with the same label
have distinct occurrences based on their authored positions, and repeated waits on one branch get
distinct ordinals. Reopening after a false wake keeps the occurrence and its recorded deadline.
Before reopening during replay, Go verifies the label and predicate revision against the recorded
values for that occurrence. The server's physical wait ID identifies an individual open.

See the [compiled SDK identity contract](https://github.com/durable-workflow/workflow/blob/04f330a1d9b6967c42fed884f5963f91ee8c7905/docs/architecture/compiled-workflow-identity.md)
for the wire fields, Native import and export behavior, and conformance cases.

## 10. SDK behavior flags

Record SDK runtime changes that affect replay using the shared history mechanism from the first
preview. A namespaced flag takes effect at its documented task boundary and remains active for later
tasks in that run. Replay selects the behavior recorded for each task. A worker that sees an unknown
flag leaves the run recoverable. Roll out readers before authoring a flag. Each preview release
qualifies rollback to the immediately preceding published core SDK release. While rollback depends
on that predecessor, author histories using behavior and payload formats that both releases can
read. This makes a replay-affecting SDK fix an explicit history decision. [Shared behavior
flags](https://github.com/durable-workflow/workflow/issues/1378) · [Upgrade
fixtures](https://github.com/durable-workflow/.github/issues/533)

The `go.timer-ceil-v1` reader is the timer fixture for this contract. On a turn
that inherits the flag, `Sleep` rounds a positive fractional duration up to a
whole-second delay. The emitting turn and earlier turns use the original timer
validation. Both live execution and offline replay read the recorded logical
turn boundary. Native authoring remains gated on the installed compatibility
check.

## 11. Testing

Use the worker's own replay engine for in-process tests, with isolated registrations and activity
fakes that can run in parallel. Keep time skipping in-process for v0. Dev-server tests use real time
and a pinned, checksum-verified `dw server:start-dev` binary. The harness requests an available port
with `--port=0`, reads the bound loopback address from startup output, and waits for `/api/ready`.
It can export histories that the offline replayer consumes. The two paths prove different parts of the
same behavior. In-process tests can advance durable timers cheaply. Dev-server tests prove that a
released client and worker reach the server, obey its leases, and exchange portable histories. [Go
test harness](https://github.com/durable-workflow/sdk-go/issues/8) · [Development
server](https://github.com/durable-workflow/cli/issues/160)

## 12. Packaging and publishing

Keep the root module at `go.durable-workflow.com/sdk` with a standard-library and in-module
dependency budget. Support the two active Go major releases with a `go` directive for the older one.
Keep the client independent of worker packages, checked through `go list -deps`. Put test helpers,
the analyzer, and OpenTelemetry in separate modules. Favor concrete client and handle types, with
interfaces for extension points and documented experimental APIs.
The client, workflow handles, and update handles are concrete types. Custom metric
recorders can embed `metrics.NoopRecorder` and implement the methods they use.
Mark an experimental API with an `Experimental:` paragraph in its Go doc. The
`worker/interop` replay adapters, `ErrSelectionLost`, `Config.StartWorkflowTrace` and the
shape-mismatch conformance report carry the marker.
This gives callers who only need client operations a small dependency graph and lets tooling evolve
on its own schedule. [Module layout](https://github.com/durable-workflow/sdk-go/issues/9) · [Go
release policy](https://go.dev/doc/devel/release#policy)

After preview qualification, tag the root module's release commit with a new semantic version, then
request that version through `proxy.golang.org` and install it from a clean consumer module. Verify
the public package documentation and run the first-hour sample against the pinned development
server. A public Git repository with the matching module path is enough for Go's proxy to fetch the
tag. [Go module publishing](https://go.dev/doc/modules/publishing) · [Go package
indexing](https://pkg.go.dev/about#adding-a-package)

### Versioned module paths

The root module is `go.durable-workflow.com/sdk` for v0 and v1. The stable
release uses the root `v1.0.0` tag and the same import paths as the preview.
A later breaking public API release uses the next Go major version suffix,
such as `go.durable-workflow.com/sdk/v2` with tag `v2.0.0`. Packages in that
module use the matching prefix, such as `go.durable-workflow.com/sdk/v2/client`.
The Go toolchain can resolve the two major versions independently.

Companion modules keep their own version sequences. Their release tags use
the module directory followed by its version, such as `analyzer/v0.1.0`.
Add a major version suffix to a companion module path when that module
reaches v2, regardless of the core SDK version.

Go API versioning and durable history compatibility have separate checks.
A release that changes the Go API or import path still needs the supported
upgrade and rollback replay qualification for existing histories.
[Go module path and tag rules](https://go.dev/ref/mod#major-version-suffixes)

## Deferred work

Benchmark cold replay before revisiting any cache beyond bounded history bytes. Defer transactional
start and any outbox helper until a concrete adoption case identifies the desired delivery and
recovery semantics.

## Protocol neutrality audit scope

Use the common published worker protocol 1.20 subset for the prototype. Choose capabilities from
the discovery response. Workflow declares 1.23 for its own worker API on the pinned revision.
A Go author should be able to start, signal, query, update, and cancel a run using
the control plane's HTTP/JSON documents, with the same Avro envelopes as a PHP, Python, or Rust
caller. The worker should be able to register, poll, renew a lease, replay task history, complete or
fail the attempt, and deregister using the public worker contract. The worker's commands cover an
activity, timer, workflow result, continue-as-new, side effect, and version marker. The public
history and export schemas should be sufficient for the same matcher to replay an exported run
offline. Go reference types and coroutine scheduling stay local to the SDK. The payload mappings,
staged activation, compiled identity, and behavior flags are the contract checks tracked above. This
is the audit scope. Qualification needs a reproducible run against the published tuple. [Workflow
version
declaration](https://github.com/durable-workflow/workflow/blob/29a4ff543c695fa1881ed68fefbd44034598e78a/src/V2/Support/WorkerProtocolVersion.php#L33)
· [Public protocol catalog](https://durable-workflow.github.io/platform-protocol-specs.json)

The published CLI 2.14.0 Linux x86-64 binary bundles Native Server commit
`da655a8500691d6ce8e018d1552801491a696135`. After verifying the binary and dependency manifest
against the release's `SHA256SUMS`, start it with `dw server:start-dev --port=0`. On the assigned
loopback address, `GET /api/ready` returns HTTP 200 with `development: true`, and authenticated
`GET /api/cluster/info` advertises `worker_protocol.version` 1.20. Its worker capabilities include
query tasks, workflow updates, cooperative cancellation, and deregistration fencing. Its workflow
task commands include scheduled activities, timers, version markers, side effects, and
continue-as-new. Server maintainers verified the published Native Server 3.33.2 OCI index
`sha256:80d675ac565658b2c1ea823151186cdf8a78479517fa2d54ab6f981fda1a1c95`.
Go worker registration returned 201 at 1.20 and 400 `unsupported_protocol_version` at 1.23.
The worker sends the negotiated version header and declares the supported capability manifest
entries explicitly.
[CLI release assets](https://github.com/durable-workflow/cli/releases/tag/2.14.0) ·
[Server 3.33.2 worker protocol specification](https://github.com/durable-workflow/server/blob/3.33.2/resources/platform-protocol-specs/worker-protocol-api.openapi.yaml#L15-L21) ·
[Published Native Server evidence](https://github.com/durable-workflow/server/issues/1476#issuecomment-7354862783)

Preview qualification still requires Go golden histories and agreement between a live worker and
the offline replayer on the published tuple selected for that qualification.
[Replay qualification](https://github.com/durable-workflow/server/issues/1476)
