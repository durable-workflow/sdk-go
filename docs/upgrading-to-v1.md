# Upgrading to v1

This guide collects the changes between the v0.33 preview and v1.0.0 that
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
