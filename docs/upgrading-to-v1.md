# Upgrading to v1

This guide collects the changes between v0.33 and v1.0.0 that
need action in application code or operations. Each entry links to its
[CHANGELOG](../CHANGELOG.md) entry. The core module path stays
`go.durable-workflow.com/sdk`.

Histories recorded by earlier releases keep replaying. Every release still
runs the cross-release replay qualification for upgrade and rollback.

## A returned workflow error fails the run

*Changed in v0.34.0.*

An error returned from a workflow function now fails the run, as in the
Python and Rust SDKs. Before, only a returned `*dw.ApplicationError` failed
the run. Any other error failed the workflow task, and the Server retried the
task until a worker completed it.

| Returned from workflow code | v0.33 | v0.34 and later |
| --- | --- | --- |
| `*dw.ApplicationError`, or an error that wraps one | Run fails with its type, message, details and retry decision | Unchanged |
| An `ActivityError` or `ChildWorkflowError` with an application cause | Run fails with the cause's type | Unchanged |
| Any other error | Task fails and is retried | Run fails with type `GoWorkflowFailure` and the error text |
| An activity timeout (`ActivityError` with `TimeoutKind`) | Task fails and is retried | Run fails with type `ActivityTimedOut` |
| A child closed without an application failure | Task fails and is retried | Run fails with `ChildWorkflowFailed`, `ChildWorkflowCancelled`, `ChildWorkflowTerminated` or `ChildWorkflowTimedOut` |
| `ApplicationError` with an empty type or message, or unencodable details | Task fails and is retried | Run fails with type `GoWorkflowFailure`, keeping `NonRetryable` |
| A panic | Task fails and is retried | Unchanged |
| Payload decode failure or replay drift (`ShapeMismatch`, `payload_type_mismatch`) | Task fails and is retried | Unchanged |

A `NonRetryable` decision anywhere in the wrap chain is kept, and details stay
Avro-encoded in the portable failure envelope.

**Runs that are open when you upgrade.** A run whose workflow returned a plain
error on v0.33 or earlier stayed open, with its workflow task failing on each
attempt. Its history has no failure event, so it replays on the new release.
When a v0.34 worker claims the task, the workflow returns the same error and
the run fails with `GoWorkflowFailure`. Before upgrading, look for runs with
repeated workflow task failures. Fix and redeploy the workflow first if they
should continue instead.

**Keep a retry for a fault you expect to fix.** If an error means "this
worker build is wrong, retry once it is fixed", panic instead of returning it.
A panic remains a recoverable task failure.

**Tests.** `worker.RunWorkflowInProcess` now returns the history of the failed
run for any returned error, not only for an `ApplicationError`. The offline
replayer accepts a recorded `GoWorkflowFailure` the same way.

## API freeze

*Changed in v0.34.0.*

v0.34.0 settles the signatures that can't change after v1. Behaviour is
unchanged; update the calls below. The compiler reports each one.

| v0.33 | v0.34 and later |
| --- | --- |
| `worker.RegistrationConfig{...}` | `worker.Config{...}` |
| `PollTimeoutSeconds: &n` | `PollTimeout: n * time.Second` |
| `PollTimeoutSeconds: &zero` | `PollTimeout: -1` (immediate poll) |
| `worker.RegisterWorkflow(r, ref, h, "alias")` | `worker.RegisterWorkflowWithOptions(r, ref, h, worker.WorkflowRegistrationOptions{Aliases: []string{"alias"}})` |
| `worker.RegisterWorkflowWithRevision(r, ref, rev, h)` | `worker.RegisterWorkflowWithOptions(r, ref, h, worker.WorkflowRegistrationOptions{Revision: rev})` |
| `worker.RegisterActivity(r, ref, h, "alias")` | `worker.RegisterActivityWithOptions(r, ref, h, worker.ActivityRegistrationOptions{Aliases: []string{"alias"}})` |
| `worker.ReplayExport(ctx, r, data, opts)` | `worker.ReplayExportWithOptions(ctx, r, data, opts)` |
| `worker.ReplayDirectory(ctx, r, dir, opts)` | `worker.ReplayDirectoryWithOptions(ctx, r, dir, opts)` |
| `worker.ReplayContinuation(ctx, r, a, b, opts)` | `worker.ReplayContinuationWithOptions(ctx, r, a, b, opts)` |
| `workflow.PrepareActivity(ref, in, opts)` | `workflow.PrepareActivityWithOptions(ref, in, opts)` |
| `s, err := workflow.Select(ctx, ref, in, d)` | `a, err := workflow.PrepareActivity(ref, in)`, then `s, err := workflow.Select(ctx, a, workflow.PrepareTimer(d))` |
| `s.ActivityWon()` | `s.Index() == 0` |
| `s.Get()` | `a.Get(ctx)` |
| `s.CancelLoser()` | `s.CancelLosers()` |
| `workflow.ErrSelectionTimerWon` | `workflow.ErrSelectionLost`, returned by the losing future's `Get` |
| `worker.ReplayActivity`, `worker.ReplayChildWorkflow`, `worker.RecordedVersion` | `interop.ReplayActivity`, `interop.ReplayChildWorkflow`, `interop.RecordedVersion` from `go.durable-workflow.com/sdk/worker/interop` |
| `worker.ReplayConditionBinding` | nothing; `interop.ConditionBinding` was removed after v1.27.0 |
| `string` status, close reason and timeout kind fields | `dw.RunStatus`, `dw.ClosedReason` and `dw.TimeoutKind`; compare with the constants or convert with `string(...)` |

`workflow.Context` is now a defined type. Code that converted it to or from an
internal type doesn't exist outside the SDK, so ordinary workflow code is
unaffected. `client.Error` is now a struct defined in package client;
`errors.As(err, &target)` with a `*client.Error` target matches as before.

The calls that took a variadic options list now have a short form with no
options and a `WithOptions` form with one options struct. New settings in v1
arrive as new struct fields, so this rule keeps both forms stable.

`Select` accepts any `*workflow.Future` through `workflow.Awaitable`. This
release still selects one activity future followed by one timer future; later
releases accept more members without changing the signature. Identifiers whose
documentation has an `Experimental:` paragraph can still change in a v1 minor
release. Everything else keeps its meaning throughout v1.

## Workers run tasks concurrently

*Changed in v0.34.0.*

A worker now runs up to 10 workflow tasks and 10 activity tasks at once, as
the PHP, Python and Rust SDKs do. v0.33 and earlier ran one task of each kind.
Workflow code is unaffected because each run replays in its own coroutine.
Activity handlers, and any metrics recorder, logger or payload protector you
configure, must be safe for concurrent use.

To keep serial execution, set both limits to 1:

```go
worker.Config{
    // ...
    MaxConcurrentWorkflowTasks: 1,
    MaxConcurrentActivityTasks: 1,
}
```
