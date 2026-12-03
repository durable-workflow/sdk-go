# Laravel Go approval workflow

This example starts an approval in one Laravel request, sets its amount with
a typed update, then sends a signal to approve it. Each request uses the
returned workflow and run IDs. The application can restart between requests.

Run these commands from `integrations/laravel`. Leave the three workflow token
variables unset to use the local development credential.

```sh
dw server:start-dev
```

In two other terminals, start the worker and the example's loopback web app.
Wait for the worker to print `Registered and polling` before sending requests.

```sh
APP_ENV=local go run ./examples/approval durable-workflow:work
```

```sh
APP_ENV=local go run ./examples/approval serve --host=127.0.0.1 --port=8094
```

In another terminal, start a run and keep both IDs. Send the amount and approve
the selected run.

```sh
approvals=http://127.0.0.1:8094/api/approvals
started=$(curl -fsS -X POST "$approvals")
workflow_id=$(printf '%s' "$started" | jq -er .workflow_id)
run_id=$(printf '%s' "$started" | jq -er .run_id)
run="$approvals/$workflow_id/$run_id"
curl -fsS -X POST -H 'Content-Type: application/json' -d '{"cents":1200}' "$run/amount"
curl -fsS -X POST "$run/approve"
curl -fsS "$run"
```

The final response is `{"amount":1200,"approved":true}`. These routes are for
the local example. In an application, authorize access to the approval
before submitting commands or reading its result.
