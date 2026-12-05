# Published Go SDK replay

The fixture exercises the shared single-activity, signal-wait,
condition-timeout and update-wait families on a pinned Native Server image.
Run it with Bash, Docker, jq, OpenSSL, and Python 3.10 or later with SQLite
support. Use a new output directory.

```sh
bash scripts/conformance/release_replay/run.sh ./replay-evidence v0.1.1 v0.2.0
```

To qualify a release before tagging, compare the published predecessor with the
exact candidate commit. The runner builds a Git archive of that commit.

```sh
bash scripts/conformance/release_replay/run.sh ./source-evidence v0.3.1 --source "$(git rev-parse HEAD)"
```

On protected main, run the [Go release replay workflow](https://github.com/durable-workflow/sdk-go/actions/workflows/release-replay.yml)
with the published predecessor before tagging. The workflow tests the
dispatched commit and retains the histories and receipt. After tagging, run the
same workflow with the candidate module tag to verify the public downloads.
Both runs must pass before publishing the GitHub Release.

Each version records an original history. For each direction, a separate
worker resumes the other version's live run at its recorded checkpoint.
The fixture verifies the selected run, the checkpoint's history sequence
and the single terminal result. The live processes share a loopback interface
with no external network. The offline replayer consumes the other version's
original history with networking disabled.

In the update-wait case, the writer stops after the Server admits an update.
The reader applies the same update and retrieves its retained result before
signaling the workflow to finish. The history must retain the original update
ID and record one application and completion.

The reordered-completion control saves the SQLite checkpoint after both
activities finish. It completes the original runs to capture successful
exports, then swaps the two recorded results in the disposable checkpoint
copy and the synthetic offline exports. Two replacement workers consume the
restored runs. Each live worker and offline replayer must report the same
recorded `schedule_activity` and replayed `start_timer` mismatch at the
shared fixture's history position. The original exports and the restarted
workers' history prefixes are retained with the reports.

The output directory contains the Go module checksums, direct tag commits,
build metadata, Native image digest, checkpoints, exports and results. A
`receipt.json` appears after every live and offline case passes.
[Go SDK #54](https://github.com/durable-workflow/sdk-go/issues/54) tracks the
remaining shared families and release CI.
