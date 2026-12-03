# Durable Workflow for Laravel Go

This module connects a Laravel Go application to the service-mode Go SDK. It
uses Laravel Go `v0.1.2` and the published Durable Workflow Go SDK `v0.1.0`.
The integration requires Go 1.27.

Once the integration has a preview tag, install it in the Laravel application's
Go module with `go get go.durable-workflow.com/sdk/integrations/laravel@v0.1.0`.

Add the integration package to your application's bootstrap options, passing a
function that registers its durable workflows and activities.

```go
laravel.Options{
    Packages: []laravel.Package{
        dwlaravel.New(durable.Register),
    },
}
```

Import `dwlaravel` from `go.durable-workflow.com/sdk/integrations/laravel`.
The `durable.Register` function accepts `*worker.Registry` and returns an error.
In a request or a Laravel command, `dwlaravel.Client(ctx)` returns the scoped
control-plane client.

Use `dwlaravel.Start(ctx, ref, input)` to start on the package's configured
queue. It returns both workflow and run IDs. Save those IDs if a later
request will send a signal or update. Bind them to that request's client
with `client.SelectRun[Result](sdk, workflowID, runID)` to address the same run.
See the [approval example](examples/approval) for the full request flow.

For local development, start `dw server:start-dev` on the default loopback
address. With `APP_ENV=local`, the integration can use its development
credential when all credential settings are empty. Start the worker from your
Laravel application:

```sh
laravel durable-workflow:work
```

The command also accepts `--queue` and `--worker-id`. When Laravel cancels the
command context during shutdown, the Go SDK stops polling and gives accepted
work time to report its outcome before deregistering. Wait for the old command
to exit before starting a replacement.

| Setting | Default |
| --- | --- |
| `DURABLE_WORKFLOW_RUNTIME_URL` | `http://localhost:8080` |
| `DURABLE_WORKFLOW_NAMESPACE` | `default` |
| `DURABLE_WORKFLOW_TASK_QUEUE` | `default` |
| `DURABLE_WORKFLOW_TOKEN` | Shared credential |
| `DURABLE_WORKFLOW_CLIENT_TOKEN` | Overrides the shared credential for the application client |
| `DURABLE_WORKFLOW_WORKER_TOKEN` | Overrides the shared credential for the worker |
| `DURABLE_WORKFLOW_REQUEST_TIMEOUT_SECONDS` | `60` |
| `DURABLE_WORKFLOW_WORKER_ID` | Generated per worker process |

Server policy controls the worker's poll duration. Tests can opt in to their
own development Server through `Config.AllowRuntimeInTests`. Run
`DW_TEST_DEV_SERVER=1 go test -race ./...` to exercise the Laravel command and
the published core together on the pinned development Server.
