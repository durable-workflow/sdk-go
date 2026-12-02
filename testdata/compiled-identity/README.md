# Compiled identity fixture

This fixture is test input for the Go live worker and offline replayer.
It accompanies the [compiled identity contract](https://github.com/durable-workflow/workflow/pull/1386).

Build the original workflow and an equivalent copy moved to another package.
Both builds register the original authored revision. Compare the registration,
start event and exported revision to the fixture. Run the deliberate definition
change against a pinned execution with a matching live worker and then without
one. Assert the routing result, start a run with a disagreeing cohort, and poll
an imported copy of the original history.

Use the named waits to author loop iterations and sibling parallel branches in
one fixture. Compare occurrence identities by equality after a cold restart and
in the offline replayer. For the historical key and predicate changes, require
a mismatch at the existing occurrence before an open command is emitted.
Advance the workflow clock by the fixture's elapsed time to test the false
wake. Reopening keeps the occurrence and the remaining timeout.

The fixture defines the expected observations. Executable results are tracked
in [Workflow #1381](https://github.com/durable-workflow/workflow/issues/1381)
and [SDK #4](https://github.com/durable-workflow/sdk-go/issues/4).
