# Durable Workflow for Laravel Go

This module connects a Laravel Go application to the service-mode Go SDK. It
uses Laravel Go `v0.1.2` and the published Durable Workflow Go SDK `v0.2.0`.
The integration requires Go 1.27.

### Optional installer

From the root of a Laravel Go application, preview the changes before running
the installer. Use an integration release that includes the install command.

```sh
go run go.durable-workflow.com/sdk/integrations/laravel/cmd/install@latest --dry-run
go run go.durable-workflow.com/sdk/integrations/laravel/cmd/install@latest
```

The installer registers the provider, creates an empty `durable.Register`
function when needed, documents the environment defaults, and adds the worker
to the standard `laravel dev` process list. It reuses the scaffold's Air
version and file watches in a separate worker build directory. Define and
register your workflows in `durable.Register` before starting a worker.
Rerunning the installer keeps existing settings and provider registrations.
Use the manual steps for a custom `Packages` declaration or development command.
The generated worker command keeps draining when its development supervisor
forwards more than one shutdown signal.

### Manual setup

Install the preview in the Laravel application's Go module:

```sh
go get go.durable-workflow.com/sdk/integrations/laravel@v0.2.0
```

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

The command also accepts `--queue`, `--poll-timeout` and `--worker-id`. It prints
`Registered and polling` with the advertised handler names once the Server
accepts registration. The command runs the application's scheduled ticks. When
Laravel cancels the command context, the Go SDK stops polling and gives accepted
work up to `SERVER_SHUTDOWN_TIMEOUT` to finish before deregistering. Wait for the
old command to exit before starting a replacement.

| Setting | Default |
| --- | --- |
| `DURABLE_WORKFLOW_RUNTIME_URL` | `http://localhost:8080` |
| `DURABLE_WORKFLOW_NAMESPACE` | `default` |
| `DURABLE_WORKFLOW_TASK_QUEUE` | `default` |
| `DURABLE_WORKFLOW_TOKEN` | Shared credential |
| `DURABLE_WORKFLOW_CLIENT_TOKEN` | Overrides the shared credential for the application client |
| `DURABLE_WORKFLOW_WORKER_TOKEN` | Overrides the shared credential for the worker |
| `DURABLE_WORKFLOW_REQUEST_TIMEOUT_SECONDS` | `60` |
| `DURABLE_WORKFLOW_POLL_TIMEOUT_SECONDS` | `5`, from `0` (immediate poll) to `60` |
| `DURABLE_WORKFLOW_WORKER_ID` | Generated per worker process |

The worker requests the configured poll timeout within Server limits and keeps
at least five extra seconds to receive the response. Tests can opt in to their
own development Server through `Config.AllowRuntimeInTests`. Run
`DW_TEST_DEV_SERVER=1 go test -race ./...` to exercise the Laravel command and
the published core together on the pinned development Server.
