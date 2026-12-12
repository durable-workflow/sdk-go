# Published Go SDK replay

The fixture exercises six shared replay families, tracked continue-as-new,
and activity future joins with turn enrollment enabled and disabled.
The six shared families, the reordered-activity control and continue-as-new
run on the pinned Native 3.46.0 image with workflow turn enrollment enabled,
and export schema 3 histories. That image also reads the retained behavior
flag histories. The activity future, selection and parallel cases use the
pinned Native 3.49.0 image.
Run it with Bash, Docker, jq, OpenSSL, and Python 3.10 or later with SQLite
support. Use a new output directory.

```sh
bash scripts/conformance/release_replay/run.sh ./replay-evidence v0.28.0 v0.29.0
```

To qualify a release before tagging, compare the published predecessor with the
exact candidate commit. The runner builds a Git archive of that commit.

```sh
bash scripts/conformance/release_replay/run.sh ./source-evidence v0.29.0 --source "$(git rev-parse HEAD)"
```

On protected main, run the [Go release replay workflow](https://github.com/durable-workflow/sdk-go/actions/workflows/release-replay.yml)
with the published predecessor before tagging. The workflow tests the
dispatched commit and retains the histories and receipt. After tagging, run the
same workflow with the candidate module tag to verify the public downloads.

Create a core tag only with `release.py --create-tag`. It verifies that the
source run passed on the exact protected-main head, then creates the annotated
tag on that commit through the GitHub API. Without a passing source replay of
that commit against the published predecessor, it refuses and creates
nothing. Don't push core tags by hand. The
[Go release tag gate](../../../.github/workflows/release-tag-gate.yml) runs
`release.py --check-tag` on every pushed `vX.Y.Z` or `vX.Y.Z-rc.N` tag and fails when the
tagged commit has no passing source replay. A red gate means the tag
skipped qualification: don't publish it, and release a new patch from a
qualified commit instead. After the tag exists and the installed-module run
passes, publish the release with the replay evidence.

```sh
# Dispatch Go release replay on main with the predecessor and no candidate tag.
python3 scripts/conformance/release_replay/release.py "$tag" --source-run "$source_run" --create-tag
# Dispatch Go release replay again with candidate_tag set to the new tag.
python3 scripts/conformance/release_replay/release.py "$tag" --source-run "$source_run" \
  --installed-run "$installed_run" --publish-notes "$notes_file"
```

The release commands call `gh`, so run them with an authenticated GitHub CLI.

The release command derives the predecessor from the latest published final
core release below the tag and verifies the exact commits, successful replay
jobs, retained archive digests, and required case receipts before creating the
GitHub release. It attaches the verified installed replay archive.

A release candidate `vX.Y.Z-rc.N` goes through the same commands. It replays
against the latest final release, never against an earlier candidate, and is
published as a GitHub prerelease titled "release candidate". The installed
worker lifecycle matrix runs on candidate tags as it does on final tags. A
v0 release is published as a prerelease titled "preview"; a final v1 or later
release is published as the latest release. Add `--asset FILE` for additional
qualification evidence. Omit `--publish-notes` to verify both runs read-only.

Each version records an original history. For each direction, a separate
worker resumes the other version's live run at its recorded checkpoint.
The fixture verifies the selected run, the checkpoint's history sequence
and the single terminal result. The live processes share a loopback interface
with no external network. The offline replayer consumes the other version's
original history with networking disabled.

The staged-patch case starts a tracked run with the patch declared but
inactive. The replacement activates the patch on the same queue before
resuming the original run. Its history must retain the writer's prefix and
complete on the legacy branch with the original version `-1` marker. A new
run on that queue must take the patched branch and record version `1`.
Both terminal histories replay offline in each release direction.

The patch deprecation case records an active marker with `Patched` and
parks the run on a signal. The replacement uses `DeprecatePatch` at both
original call sites and keeps the patched behavior. The completed history
must retain the writer's prefix, one marker, and the same patched result.
The offline replayer uses the replacement implementation.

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

For each behavior flag state, each reader restores an independent copy of the
[original checkpoint inputs](../../../testdata/replay-regressions/behavior-flags)
on Native 3.46.0, then starts after the Server restarts. The harness checks the
retained task, recorded prefix, turn sequence, terminal payload, and timer
delays. Both readers use the same [completed exports](https://github.com/durable-workflow/.github/pull/608)
for network-isolated replay. The unknown flag must release its original task
before any workflow callback runs. A compatible fixture reader then completes
the same run on the next attempt. The fixture uses histories with existing flags.

For the version-marker case, the writer records an active patch and waits for a
signal. The reader must finish with the recorded decision and exactly one
marker. For saga compensation, the writer records the failed child and the
reader compensates once on the same parent run. Both directions also replay the
completed histories offline.

In the continue-as-new case, the writer creates a linked successor, records
one side effect in that successor and stops at its signal wait. The replacement
completes the original successor and must preserve its recorded event prefix
and avoid rerunning the side effect. Both directions replay the original and
its linked successor offline and replay the successor to completion on its
own. The evidence includes the original export and the writer's event prefix
for each handoff.

On Native 3.49.0, the activity future writer calls `All(left, right, left)`,
schedules two activities and completes the right activity. The replacement
first checks that the workflow stays asleep, then completes the left activity
and resumes the original run. The history must preserve both activity IDs,
right-before-left completion, and the writer's event prefix. The result must
remain `left,right,left`. The gate also replays the completed handoffs with
networking disabled.

The retry case stops after the right activity records a retry. The replacement
resumes the same activity on the recorded second attempt. Both the retry and
the second attempt's success leave the join waiting for the left activity. The
terminal failure case stops after the right activity records a non-retryable
failure. The replacement catches that error, obtains the same error from both
futures, and completes the workflow. The pending left activity is cancelled
without an attempt. Both cases verify the writer's history prefix and replay
offline with turn enrollment enabled and disabled.

In the selection cases, the writer stops after Native records the winner and
before a workflow worker applies it. The replacement returns the recorded
activity or timer outcome and cancels the loser twice. The history must
contain one cancellation of the original losing operation and preserve the
event that resolved the selection. A cancelled activity must stay
unclaimable. Both winners run with turn enrollment enabled and disabled.

In the parallel condition cases, two predicates share a label and keep
distinct authored revisions and occurrences. A false wake reopens both waits
with new physical IDs and their original deadlines. The writer queues one
approval signal and stops. The replacement applies that receipt once, settles
both reopened waits in authored order, and returns `left,right`. The
tracked case also verifies the recorded turn for each shared application.

In the parallel timer cases, the second authored timer fires first. The
writer confirms that the workflow is still waiting, saves the history through
that firing, and stops. The replacement completes after the original first
timer fires and returns `slow,fast`. The tracked case also verifies that the
last firing is applied on the turn that completes the workflow.

The version 12 receipt binds all twenty-three cases, their pinned Native images
and the corpus commit. It includes separate live and offline observations for
all three behavior flag states and both SDK versions, the retained predecessor
check and, for a published candidate, the digest of `set/manifest.json`.

Both SDK versions build from the same harness source. v0.34.0 froze the v1
API, so `run.sh` builds v0.34.0 and later, and the `--source` candidate, with
`-tags dwapi_v1` and earlier tags with `-tags dwapi_v0`. Without a tag the
harness builds the v1 API against the v1.0.0 pin in `go.mod`. `api_v0.go` and
`api_v1.go` adapt the worker configuration, activity futures and selection
calls to each API. Add new harness calls to both files when the API they use
differs between the two versions.

## Shared corpus set

The [shared corpus](https://github.com/durable-workflow/.github/tree/main/conformance/cross-release-replay)
keeps one set for each released Go version. `corpus_revision` in `run.sh` pins
the corpus commit. The runner reads the corpus policy at that commit. When the
predecessor is v1.0.0 or later, it also downloads the predecessor's retained
set and checks the module ZIP SHA-256, source revision, Native image and file
digests against the installed predecessor. Both readers then replay the
retained exports offline and must refuse the retained reorder control with its
recorded report. A missing or different retained set fails the run.

For a published candidate, `corpus_set.py` writes `set/` from the candidate's
own histories: the six exports, the candidate-authored reorder control and a
`manifest.json` that follows the corpus `set-manifest.schema.json`. The
manifest records the proxy module ZIP SHA-256, the source revision, the
Native runtime, the authored decisions from each export and the terminal
results. The saga case also keeps the child export, which holds the arguments
the parent authored for the child.

Go v0.8.1 to v0.35.0 have no retained sets, so the v1.0.0 set has no
predecessor and records a `rebaseline` with the reason. Every later set names
its predecessor. After publication, add the installed run's `set/` to the
corpus at `sets/go/durable-workflow-sdk/<version>/sqlite/`, then move
`corpus_revision` to the merged corpus commit so the next release finds its
predecessor.

The output directory contains the Go module checksums, direct tag commits,
build metadata, Native image digest, checkpoints, exports and results. A
`receipt.json` appears after every live and offline case passes.
[Go SDK #54](https://github.com/durable-workflow/sdk-go/issues/54) tracks the
remaining shared families and release CI.
