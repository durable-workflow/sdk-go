# Full workflow example

One workflow definition runs an activity, waits on a timer, answers a query,
applies an update, and continues as new after a signal. It records a staged patch
and a side effect. A separate run of the same definition demonstrates cooperative
cancellation.

From the SDK repository root, start a disposable Native Server in a terminal.

```sh
docker run --rm --name dw-go-full-workflow -p 127.0.0.1:8080:8080 \
  -e DW_BIND_ADDRESS=0.0.0.0:8080 \
  -e DB_CONNECTION=sqlite -e DB_DATABASE=/tmp/full-workflow.sqlite \
  -e DW_AUTH_TOKEN=example-client-token \
  -e DW_WORKER_TOKEN=example-worker-token \
  -e DW_OPERATOR_TOKEN=example-operator-token \
  -e DW_WORKFLOW_TURN_ENROLLMENT=true \
  ghcr.io/durable-workflow/server:3.45.0
```

With Go 1.26 or later, run the example from another terminal.

```sh
DW_ENDPOINT=http://127.0.0.1:8080 \
DW_AUTH_TOKEN=example-client-token \
DW_WORKER_TOKEN=example-worker-token \
DW_OPERATOR_TOKEN=example-operator-token \
go run ./examples/fullworkflow
```

The program stages and activates its patch on a unique task queue. It verifies
that the successor receives the updated total and that the original history
records the continuation. It replays the completed and cancelled histories
offline and checks that the side-effect callback ran exactly once. Stop the
disposable server with Ctrl-C after the example exits.
