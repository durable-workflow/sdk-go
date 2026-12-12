# Embedded PHP histories in the Go replayer

This driver registers branches of the embedded PHP
release-replay workflow. It verifies the retained manifest and history
checksums, then passes each original export to the Go SDK's offline replayer.
The replayer uses the recorded activity results to compare the workflow's
decisions and final result.

Use the [embedded PHP 2.49.0 SQLite set at the signed corpus revision](https://github.com/durable-workflow/.github/tree/0bab6b9e35e0af2fc9b24abdd34ff824091b3f32/conformance/cross-release-replay/sets/embedded-php/workflow/2.49.0/sqlite).
The driver reads `manifest.json`, `single-activity.json` and `signal-wait.json`
from that directory. The PHP definition is
[ReleaseReplayWorkflow.php at the retained source revision](https://github.com/durable-workflow/workflow/blob/e7c07f7d23b3a537f6c305a290ca9ad31737a3f7/scripts/ci/embedded-release-replay/ReleaseReplayWorkflow.php).

Build against the module version pinned in this directory, then run with
networking disabled. Use an absolute output path and the path to the retained
SQLite set.

```sh
cd scripts/conformance/embedded_replay
go mod download
go mod verify
go build -mod=readonly -trimpath -o /tmp/embedded-replay .
go version -m /tmp/embedded-replay
/tmp/embedded-replay /path/to/retained/2.49.0/sqlite
```

The driver replays six families: `single-activity`, `signal-wait`,
`saga-compensation`, `condition-timeout`, `update-wait` and `version-marker`.
The saga uses the recorded child failure and compensation activity. The
timeout and update bind their Go predicates to the retained PHP fingerprints
through the experimental `worker/interop` package. The update invokes the
registered handler and compares its recorded result. The marker uses the
recorded integer to reproduce the PHP workflow's decision.

The module pins published Go SDK v0.35.0, the first release with the frozen v1
API. Go CI also builds the driver and `cmd/standalone_replay` against the SDK
source under test with a temporary `-modfile` that replaces the module with
the checkout.

The other retained families and live mixed-runtime restart are tracked in
[Server #1476](https://github.com/durable-workflow/server/issues/1476).
