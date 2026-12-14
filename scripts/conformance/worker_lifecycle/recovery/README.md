# Activity recovery when a worker stops

Use a disposable Native Server with SQLite and a 4-second activity-task
lease (`DW_ACTIVITY_TASK_TIMEOUT=4`). Set `DW_ENDPOINT` to the fixture
server's loopback URL and put its fixture token in `DW_AUTH_TOKEN`.

```sh
go run ./scripts/conformance/worker_lifecycle/recovery shutdown_deregistration
go run ./scripts/conformance/worker_lifecycle/recovery shutdown_expiry
go run ./scripts/conformance/worker_lifecycle/recovery shutdown_provisional_delivery
go run ./scripts/conformance/worker_lifecycle/recovery shutdown_provisional_expiry
go run ./scripts/conformance/worker_lifecycle/recovery negotiation
go run ./scripts/conformance/worker_lifecycle/recovery fenced_worker_release
go run ./scripts/conformance/worker_lifecycle/recovery stale_report
go run ./scripts/conformance/worker_lifecycle/recovery cancellation_latency
```

The deregistration driver starts an original Go worker and holds its
already assigned activity poll response. After SIGTERM starts its drain, the
driver releases the response and observes ordinary deregistration. The expiry
driver stops that worker process before releasing the response and waits out
the initial lease. For the fenced release case, the callback starts, SIGTERM
begins a bounded drain, and the server must accept the worker's own
`worker_lost` report under the original attempt.

A worker that negotiates provisional activity delivery admits each delivery
before its callback runs, so a held delivery never starts an attempt. In the
provisional delivery case, SIGTERM arrives while the reply is held, and the
draining worker releases the delivery when the reply arrives. The driver
records the Server's release receipt, the worker's exit and a replacement
that runs the activity as attempt 1, with one `ActivityStarted` and no
`ActivityRetryScheduled`. The provisional expiry case kills the worker with
the reply still held; the reservation expires and the replacement runs the
activity as attempt 1. `negotiation` prints whether a registration offered the
capability and the Server confirmed it, which selects the matrix.

For the stale report case, the driver relays the original worker through a
loopback proxy that holds its first completion. Once the worker has selected
that outcome, the driver kills it, waits for the `lease_expired` retry, and
then delivers the held completion. The Server must refuse it (`409
stale_attempt`, `recorded: false`) and keep the replacement's completion as the
only terminal outcome.

The cancellation latency case runs a workflow worker and an activity worker in
one process. The workflow waits for its activity's cancellation to complete.
After the cancellation request, the driver records the workflow worker's
canonical delivery, the activity worker's stopping status observation and the
moment the callback returns. The budget is the SDK's activity observation
interval (250 ms), status request timeout (1 s) and stop grace (500 ms).

Each recovery case waits for the original attempt's retry record before polling with a
replacement registration. The completed history must identify the same
activity and exactly one terminal completion on attempt two. Callback counts
come from the worker processes and callbacks.

The driver prints one case object for the shared worker lifecycle receipt.
For installed qualification, build these sources from a separate module that
uses the exact published Go SDK. Record the built dependency identity and
the digest-pinned Native server, then validate the receipt with the pinned
shared lifecycle checker.
