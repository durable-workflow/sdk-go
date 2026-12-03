# Go failure envelope producer

Build this standalone module from the public SDK and Go checksum database:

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

The Go v0.1.0 observer lane is pending. It needs per-call activity queue and
retry options and catchable terminal activity failures in workflow code.
Track these capabilities on [sdk-go #7](https://github.com/durable-workflow/sdk-go/issues/7).
