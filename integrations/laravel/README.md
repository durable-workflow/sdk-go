# Durable Workflow for Laravel Go

This module connects a Laravel Go application to the service-mode Go SDK. It
uses Laravel Go `v0.3.0` and the published Durable Workflow Go SDK pinned in
[`go.mod`](go.mod).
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

Install the integration in the Laravel application's Go module:

```sh
go get go.durable-workflow.com/sdk/integrations/laravel@latest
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
queue. It returns both workflow and run IDs. With Go SDK v0.33.0 or later, a
later request can address the workflow's current run by its ID alone with
`client.SelectWorkflow[Result](ctx, sdk, workflowID)`, and `handle.Describe(ctx)`
reports the run's status without waiting for it to close. To keep addressing
one exact run, save both IDs and bind them with
`client.SelectRun[Result](sdk, workflowID, runID)`.
See the [approval example](examples/approval) for the full request flow.
The [PHP activity example](examples/php-activity) runs a Laravel Go workflow
and a Laravel PHP activity worker together on the default queue.

### Signed signal links

Create a confirmation link in a Laravel request, activity, or command using
the exact workflow and run IDs. Set `APP_KEY` for signing and `APP_URL` for
links created outside an HTTP request.

```go
link, err := dwlaravel.SignalURL(ctx, workflowID, runID, approve, input,
    dwlaravel.Expires(48*time.Hour))
```

Opening the link displays a confirmation form. Submitting the form twice
uses the same request ID and records one signal on the selected run. A Server
that lacks command request keys returns HTTP 501 on submission. Use
`SignalURLsSupported(ctx)` to check support before generating links.

Anyone with the link can read its input and confirm the signal before expiry.
Use `ExpiresAt` for an absolute deadline. The input is limited to 2 KiB of
JSON. Override the confirmation view at
`resources/views/vendor/durable-workflow/confirm.html`. Set `Config.SignalRoutes`
to `false` or `DURABLE_WORKFLOW_SIGNAL_ROUTES=false` to disable the routes.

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

### Configuration

The integration reads these variables from the process environment and the
application's `.env` file, with the process environment taking precedence.
The canonical names are shared by every Durable Workflow SDK. Aliases are
read in the order listed, and a canonical name wins over its aliases. An
empty value counts as unset.

| Setting | Aliases, in order | Default |
| --- | --- | --- |
| `DURABLE_WORKFLOW_SERVER_URL` | `DURABLE_WORKFLOW_RUNTIME_URL` | `http://localhost:8080` |
| `DURABLE_WORKFLOW_NAMESPACE` | `DURABLE_WORKFLOW_RUNTIME_NAMESPACE` | `default` |
| `DURABLE_WORKFLOW_TASK_QUEUE` | | `default` |
| `DURABLE_WORKFLOW_AUTH_TOKEN` | `DURABLE_WORKFLOW_TOKEN` | Credential shared by the client and the worker |
| `DURABLE_WORKFLOW_CLIENT_TOKEN` | | Overrides the shared credential for the application client |
| `DURABLE_WORKFLOW_WORKER_TOKEN` | | Overrides the shared credential for the worker |
| `DURABLE_WORKFLOW_REQUEST_TIMEOUT_SECONDS` | | `60` |
| `DURABLE_WORKFLOW_POLL_TIMEOUT_SECONDS` | | `5`, from `0` (immediate poll) to `60` |
| `DURABLE_WORKFLOW_WORKER_ID` | | Generated per worker process |

The client therefore uses `DURABLE_WORKFLOW_CLIENT_TOKEN`, then
`DURABLE_WORKFLOW_AUTH_TOKEN`, then `DURABLE_WORKFLOW_TOKEN`, and the worker
uses `DURABLE_WORKFLOW_WORKER_TOKEN` in place of the first.
The worker requests the configured poll timeout within Server limits and keeps
at least five extra seconds to receive the response.

Functions passed to `dwlaravel.New` run after the environment is read, so a
value set in code takes precedence. They run before Laravel copies `.env` into
the process environment, so read your own variables through `cfg.Env()`
rather than `os.Getenv`:

```go
dwlaravel.New(durable.Register, func(cfg *dwlaravel.Config) {
    cfg.TaskQueue = cfg.Env().String("ORDERS_TASK_QUEUE", cfg.TaskQueue)
})
```

### Test workflow starts in Laravel requests

Install `go.durable-workflow.com/sdk/integrations/laravel/dwlaraveltest` with
an integration version containing the fake. Give it the Laravel test client
for an app that registers `dwlaravel.New`.

```go
app := laraveltest.New(t, bootstrap.Options())
workflows := dwlaraveltest.New(t, app)
workflows.SetResult(durable.Checkout, durable.Receipt{OrderID: 42})

app.PostJSON("/api/orders/42/checkout", nil).AssertCreated()
workflows.AssertStarted(durable.Checkout, func(input durable.CheckoutInput) bool {
    return input.OrderID == 42
})
```

The fake records starts, signals, queries, updates, and cancellation requests. It serves configured results
to the app's typed client. Use `AssertSignalSent` with an optional typed input
predicate, `AssertSignalNotSent`, or `Signals` to inspect the selected run.
Start a run with the fake before testing its signals. Signed confirmation routes
record one signal after repeated submissions of the same link.

Configure a query answer with `SetQueryResult`. Use `AssertQueried` to check
the typed input or `Queries` to inspect the target. Queries use the current
run and return an error when the fake has no answer configured for the query.

Configure an update answer with `SetUpdateResult` and use `AssertUpdated` or
`Updates` to inspect the admission. The fake stores the answer at admission.
Repeating the same request key and input returns the same update ID and result.

For `run.RequestCancellation`, use `AssertCancellationRequested` or
`AssertCancellationNotRequested` with the workflow and run IDs. Use `Cancellations`
to inspect the reason, cleanup timeout, and receipt. Duplicate requests to the
current run retain the first receipt. The fake records admission only.

Other SDK operations return an error. Use `Config.AllowRuntimeInTests` with a test Server to
exercise the worker or other control-plane operations. Run
`DW_TEST_DEV_SERVER=1 go test -race ./...` to exercise the Laravel command and
the published core together on the pinned development Server.

### Test workflow code in process

Give `dwlaraveltest.Run` a Laravel test app that registers the workflow. The
worker's in-process engine uses a virtual clock beginning at the Unix epoch.
App-registered activities receive the test app's context. Use `WithActivity`
to supply a handler for an activity that the app leaves unregistered.

```go
run := dwlaraveltest.Run(t, app, durable.Checkout, durable.CheckoutInput{OrderID: 42},
    dwlaraveltest.WithActivity(durable.RenderInvoice,
        func(ctx context.Context, in durable.Invoice) (durable.RenderedInvoice, error) {
            return durable.RenderedInvoice{Path: "invoices/42.pdf"}, nil
        }),
)
run.AssertCompletedWith(durable.Receipt{Path: "invoices/42.pdf"})
```

The engine runs default-option activities and advances sequential timers
immediately. `run.History` contains the portable export or, if execution
stopped early, the recorded history prefix. Use a test Server for workflow
commands the engine does not yet implement, including signals and updates.
