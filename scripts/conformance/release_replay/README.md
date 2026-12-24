# Go release replay

A running workflow has to survive the step from one SDK release to the next.
`replay.py` takes that step with real runs before a release is tagged.

1. A worker built with the previous release runs on the Server that it was
   published with. It leaves one run open for each case in `main.go`, for
   example in a signal wait, in a group with one finished activity, or in a
   race that is decided. Some runs get their signal or update while no worker
   runs.
2. The Server is replaced by the one that the new release needs, with the same
   database.
3. A worker built with the new release ends every run.
4. The new release replays every history offline, and the set that the previous
   release recorded for the
   [shared corpus](https://github.com/durable-workflow/.github/tree/main/conformance/cross-release-replay).
   The commands of the shared cases have to be the same. Options aren't
   compared, because an open step keeps its recorded ones.

In one more run, the script exchanges two recorded activity results while no
worker runs. The next worker and the offline replay have to report the same
shape mismatch.

`SERVER` and `PREVIOUS_SERVER` in `replay.py` name the two Servers. After a
release, set the previous one to the current one. Raise `FIXTURE_VERSION` when
you change the workflow of a shared case.

## Run it

You need Docker, Git and Python 3.11 or later on Linux.

```sh
python3 scripts/conformance/release_replay/replay.py ./evidence v1.26.1 v1.27.0 --source "$(git rev-parse HEAD)"
```

The candidate is built from the commit as if it were published with that
version. `DW_REPLAY_SERVER_IMAGE` names another image for the new Server, to
try one that isn't published yet. A release refuses such a replay.

## Release

```sh
# Dispatch "Go release replay" on main with both versions.
python3 scripts/conformance/release_replay/release.py "$tag" --source-run "$source_run" --create-tag
# Dispatch it again with "published" set.
python3 scripts/conformance/release_replay/release.py "$tag" --source-run "$source_run" \
  --installed-run "$installed_run" --publish-notes "$notes_file"
```

`--create-tag` refuses unless the replay passed on the head of main. Don't push
core tags by hand: the
[tag gate](../../../.github/workflows/release-tag-gate.yml) fails for a commit
without a passing replay. Then don't publish that version. Release the next one
from a commit that has passed.

The replay of the published module also writes `set/`. Add it to the shared
corpus at `sets/go/durable-workflow-sdk/<version>/sqlite/`, remove the set of
the release before, and set `CORPUS_REVISION` to the merged commit.
