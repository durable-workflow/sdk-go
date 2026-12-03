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

Run `go test -race ./...` in this module to verify instrument registration
and context propagation. See the
[OpenTelemetry Go instrumentation guide](https://opentelemetry.io/docs/languages/go/instrumentation/).

The adapter uses the core checkout during prerelease development. Before
tagging `otel/v0.1.0`, require the published core `v0.1.0` and remove the local
module replacement.
