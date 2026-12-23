# Full workflow example

One workflow definition runs an activity, waits on a timer, answers a query,
applies an update, and continues as new after a signal. It records a staged patch
and a side effect. A separate run of the same definition demonstrates cooperative
cancellation.

Start a Server for the example. Staged patches need its setting
`DW_WORKFLOW_TURN_ENROLLMENT`.

```sh
docker run -d --name dw-go-full-workflow -p 127.0.0.1:8080:8080 \
  -e DW_AUTH_TOKEN=dev-token -e DW_WORKFLOW_TURN_ENROLLMENT=true durableworkflow/server:3 &&
until curl -sf http://localhost:8080/api/ready >/dev/null; do sleep 1; done &&
echo "The Server is ready."
```

With Go 1.26 or later, get the SDK's repository and run the example.

```sh
git clone https://github.com/durable-workflow/sdk-go.git && cd sdk-go
go run ./examples/fullworkflow
```

For another Server, set `DURABLE_WORKFLOW_SERVER_URL` and
`DURABLE_WORKFLOW_AUTH_TOKEN`. If it has separate tokens for its roles, set
`DURABLE_WORKFLOW_WORKER_TOKEN` and `DW_OPERATOR_TOKEN` too.

The program stages and activates its patch on a unique task queue. It verifies
that the successor receives the updated total and that the original history
records the continuation. It replays the completed and cancelled histories
offline and checks that the side-effect callback ran exactly once. `docker rm -f dw-go-full-workflow`
removes the Server.
