# Durable Workflow OpenTelemetry adapter

Create a recorder from your application's OpenTelemetry `MeterProvider`.
Pass it to `client.Config.Metrics` and `worker.RegistrationConfig.Metrics`.

```go
recorder, err := dwotel.NewRecorder(provider.Meter("durable-workflow"))
if err != nil {
    return err
}
clientConfig.Metrics = recorder
workerConfig.Metrics = recorder
```

The example uses the import alias `dwotel` for
`go.durable-workflow.com/sdk/otel`. The application chooses its
exporter and configures the provider's lifecycle. The adapter preserves
the [shared instrument names and label keys](https://github.com/durable-workflow/.github/blob/3b27830994a501fff53439436ab40c8affdce6e4/sdk-metrics/contract.json).
Counters use unit `1` and all four histograms use seconds.
The histograms suggest boundaries from 5 milliseconds through 10 minutes.
An application can override the boundaries through an OpenTelemetry SDK View.

## Metric labels

| Instrument | Unit | Labels |
| --- | --- | --- |
| `durable_workflow_client_requests` | Count | `method`, `route`, `plane`, `status_code`, `outcome` |
| `durable_workflow_client_request_duration_seconds` | Seconds | `method`, `route`, `plane`, `status_code`, `outcome` |
| `durable_workflow_worker_polls` | Count | `task_kind`, `task_queue`, `outcome` |
| `durable_workflow_worker_poll_duration_seconds` | Seconds | `task_kind`, `task_queue`, `outcome` |
| `durable_workflow_worker_tasks` | Count | `task_kind`, `task_queue`, `outcome` |
| `durable_workflow_worker_task_duration_seconds` | Seconds | `task_kind`, `task_queue`, `outcome` |
| `durable_workflow_worker_task_schedule_to_start_seconds` | Seconds | `task_kind`, `task_queue` |

Changing an instrument's label names or set of labels is a breaking change
for dashboards and alert queries. The `route` label uses a route template.

Run `go test -race ./...` in this module to verify instrument registration
and context propagation. See the
[OpenTelemetry Go instrumentation guide](https://opentelemetry.io/docs/languages/go/instrumentation/).

The adapter depends on the published Go SDK preview `v0.1.0`.
