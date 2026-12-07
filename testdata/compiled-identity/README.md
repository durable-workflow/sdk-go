# Compiled identity fixture

This fixture accompanies the
[compiled identity contract](https://github.com/durable-workflow/workflow/blob/04f330a1d9b6967c42fed884f5963f91ee8c7905/docs/architecture/compiled-workflow-identity.md).
`TestCompiledWorkflowRevisionsAcrossPackageMoves` loads its definition cases
and compares the real Go worker registration request for each build.

Build the original workflow and an equivalent copy moved to another package.
Both builds use `worker.RegisterWorkflowWithRevision` with the original authored revision.
Compare the registration,
start event and exported revision to the fixture. Run the deliberate definition
change against a pinned execution with a matching live worker and then without
one. Assert the routing result and start a run with a disagreeing cohort.
The import and claim control uses an embedded V2 bundle on Native 3.34.0 or later.

Use the named waits to author loop iterations and sibling parallel branches in
one fixture. Compare occurrence identities by equality after a cold restart and
in the offline replayer. For the historical key and predicate changes, require
a mismatch at the existing occurrence before an open command is emitted.
Advance the workflow clock by the fixture's elapsed time to test the false
wake. Reopening keeps the occurrence and the remaining timeout.

`TestCompiledConditionLiveReplayKeepsOccurrenceAndRemainingBudget` runs the
sequential wait, the false-wake retry, the authored mismatch and the next loop
pass through the Go matcher. `TestCompiledConditionOccurrencesDependOnLogicalBranchAndOrdinal`
compares branch paths. `TestParallelConditionFalseWakePreservesEachSibling` exercises
the sibling occurrences and deadlines through the parallel dispatcher.
`TestReplayPublishedNativeConditionExport` replays a retained export from a
signal-driven run on Native 3.33.2. The [Go v0.22.0 release fixture](https://github.com/durable-workflow/sdk-go/releases/tag/v0.22.0)
uses separate installed Go workers and replays their completed history offline.

The fixture defines the expected observations. Executable results are tracked
in [Workflow #1381](https://github.com/durable-workflow/workflow/issues/1381)
and [SDK #4](https://github.com/durable-workflow/sdk-go/issues/4).
