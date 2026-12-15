# Durable Workflow test helpers

`StartDevServer(t)` starts a copy of the published `dw` development runtime.
Each test gets a free loopback port, its own SQLite data directory, and a fresh
credential passed to the CLI on standard input. The helper waits for
`/api/ready` and stops the process during test
cleanup.

```go
server := workflowtest.StartDevServer(t)
cfg := client.Config{Endpoint: server.Endpoint(), Token: server.Token()}
```

Use `server.ExportHistory(ctx, handle.WorkflowID, handle.RunID)` to capture the
selected run as a Native v2 history bundle. The bundle limit is 64 MiB.

The first use downloads the platform executable for [CLI 2.22.0](https://github.com/durable-workflow/cli/releases/tag/2.22.0)
from its GitHub release. The helper checks length and SHA-256 before caching
the file and verifies it again on each use. The cache lives under
`durable-workflow/sdk-go/cli/2.22.0` in the OS user cache directory. It can be
populated ahead of time with the original release executable. Supported
platforms match the published assets for Linux and macOS amd64 and arm64, and
Windows amd64.

Run `go test -race ./...` from this directory. The tests use local fixtures.
CLI 2.22.0's development server embeds Native Server 3.58.0, so tests can use
`workflow.Select` (Native 3.49.0) and workflow cancellation (Native 3.42.0).
Activity failure causes (Native 3.54.0) and Avro JSON (Native 3.55.0 and
later) stay off, as on the published Server.
Run `DW_TEST_DEV_SERVER=1 go test -race ./...` to include a live check of the
pinned binary with the published Go SDK `v1.8.0`, including a selection, a
workflow cancellation, a saga, a redrive, a version usage report,
cancellation delivered at a parallel group and a selection, an update
applied at a parallel group, and large payloads stored in the dev server's
local external payload storage. The check that large update and side-effect
results are stored by reference skips while the dev server reports a
version below Native 3.58.0. CLI 2.22.0 reports `0.0.0`
([cli#202](https://github.com/durable-workflow/cli/issues/202)).
