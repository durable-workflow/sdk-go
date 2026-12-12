# Go activity failure cause adapter

The Go roles for the cross-SDK qualification of portable activity failure
causes ([Server #1477](https://github.com/durable-workflow/server/issues/1477)).
The commands match the PHP, Python and Rust adapters at
`scripts/conformance/activity_failure_causes` in each SDK repository.

Build it against this checkout. The module replaces the SDK with the
repository root until a release carries `FailureCause` and
`client.Handle.ExportPortableHistory`:

```sh
GOWORK=off go build -o activity-failure-causes .
```

Set `DW_REPLAY_ENDPOINT` to the isolated Native origin and
`DW_REPLAY_TOKEN_FILE` to the path of a private token file. Set
`DW_HISTORY_SIGNING_KEY` when the Server signs history exports.

| Command | Role |
| --- | --- |
| `worker activity QUEUE` | Producer. `conformance.failure.causes.activity` reports `ledger.limit_exceeded` with Avro details 7 and the two causes of the [shared fixture](../../../testdata/failures/activity-failure-causes-v1.json). Attempt 1 is retryable and later attempts are not. |
| `worker workflow QUEUE` | Reader. `conformance.failure.causes.workflow` schedules the activity with three attempts, one zero backoff interval, a 10-second start-to-close timeout and `ledger.storage_busy` as a non-retryable type, then returns what it observed. |
| `run WORKFLOW_QUEUE ACTIVITY_QUEUE WORKFLOW_ID` | Starts the workflow with `[{"activity_queue": ACTIVITY_QUEUE}]` and prints the workflow ID, run ID and the observed `exception_type`, `message`, `non_retryable`, `details_value` and `causes`. |
| `export WORKFLOW_ID RUN_ID OUT_FILE` | Writes the verified portable history envelope. |
| `replay ENVELOPE_FILE` | Cold-replays an envelope from any SDK and prints the observation. |
| `fail-invalid ACTIVITY_QUEUE` | Live 422 control. The worker's transport blanks the first cause type of its first cause-bearing report. The SDK logs `rule=blank` and `path=failure.causes.0.type` and reports the failure again without causes. It handles one attempt. |

Workers log to stderr and stop on SIGTERM.
