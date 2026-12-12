# Go failure envelope adapter

Build this standalone module against published Go SDK v0.33.1 using the public
proxy and checksum database:

```sh
GOPROXY=https://proxy.golang.org GOSUMDB=sum.golang.org GOWORK=off go build -mod=readonly -o failure-envelope .
```

Set `DW_REPLAY_ENDPOINT` to the isolated Native origin and
`DW_REPLAY_TOKEN_FILE` to the path of a private token file. Run
`./failure-envelope worker activity QUEUE` with the queue the observer picks.
The process handles `conformance.failure.activity` and stops on SIGTERM.
Pass one empty Avro map as the activity's argument list `[{}]`.

The handler exercises the
[`retryable_outer_classification_keeps_inner_stop` shared case](https://github.com/durable-workflow/.github/blob/59198b493af1450f54a3dbc0650c6a029f4be9d4/conformance/failures/failure-envelope-v1.json).
An observing SDK schedules two attempts and reads the one terminal
`ledger.period_closed` application failure with Avro long details `7`.

To observe a failure from any producer on `ACTIVITY_QUEUE`, run these commands
in separate terminals with the same endpoint and token file:

```sh
./failure-envelope worker workflow WORKFLOW_QUEUE
./failure-envelope run WORKFLOW_QUEUE ACTIVITY_QUEUE WORKFLOW_ID
```

The second command starts `conformance.failure.workflow` and prints the workflow
ID, run ID and observed application error as JSON. The `observed` object
contains `exception_type`, `message`, `non_retryable` and `details_value`.

The earlier producer-only matrix remains reproducible from its pinned Go
v0.1.0 adapter source. See the [shared matrix](https://github.com/durable-workflow/.github/tree/e57651a34417dc4e96a5fb1f484f619475f42251/conformance/failures/pairwise).
