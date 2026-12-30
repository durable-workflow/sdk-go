# Recorded histories

`native-3.77.1/` has the histories that `TestRecordHistories` in `record_live_test.go` records. Its table says how each
one comes about: which workflow runs, what it's sent, and which request of the worker waits meanwhile. Record them again
on a new Server with `DW_RECORD_SERVER` and `DW_RECORD_TOKEN`, after changing `recordedVersion`. `native-3.78.0/` has
those of `native_child_cancellation_test.go`: a cancelled run, scope or group, with children that stop or go on. `around-a-scope/`
has those of `around_scope_test.go`: a run cancelled inside a scope, with the cleanup around it. They need a Server that
delivers the run's cancellation where the scope's error leaves the outermost scope (.github#904).

The other files are older. Runs from before Server 3.77.1 don't go on with this SDK (see `earlier_release.go`), but these
histories still test the offline replay. If one of them no longer replays, ask whether its fault could come back in a new run: if so,
record it with `TestRecordHistories`, otherwise delete it.

## Native history export

`native-3.33.2-activity-timer-export.json` is the unmodified HTTP response
from Native's `/api/workflows/{workflow_id}/runs/{run_id}/history/export`
for an isolated synthetic run.

- Native 3.33.2 published OCI index
  `sha256:80d675ac565658b2c1ea823151186cdf8a78479517fa2d54ab6f981fda1a1c95`
- Native control-plane version 2, worker protocol 1.20
- Go worker from reviewed SDK head `4e410f685d354b62e1692a197f3b4f0eb01fbb3c`
- Export SHA-256 `75a2aa588a3bc2cd343ccf964684b55868c6d838907f045b6be18c5637120604`

The `fixture.timer` workflow calls `fixture.echo` with a map containing
keys `"0"` and `"1"`, sleeps for one second, and returns the echoed map
along with the workflow clock readings before the activity and after the timer.
The export records a single activity, a single timer, and completion.

## Native saga compensation

`native-3.35.0-saga-compensation-export.json` is the byte-identical
`saga-compensation` export recorded by the published Rust SDK 5.5.0 on
Native 3.35.0. The file SHA-256 is
`0cb478febd8ebd403fb5b850d9890a7c7be6d6ccb358cdaf5fa23ea0c71bd795`.
The published Native index is
`sha256:c23dd7b7e288fab2c69d04e6e837998d3f4684e4140a02247d8db16aa5097ec0`.
[Pinned shared export](https://github.com/durable-workflow/.github/blob/62a69df04875b789a85a46657405cb865d90fcd2/conformance/cross-release-replay/sets/rust/durable-workflow/5.5.0/sqlite/saga-compensation.json)

The completed parent run is `01M8Y2QCHSXFA9FHZAV2BEW78R` on
`cross-release-replay`. Its Rust parent input and authored child arguments
are both the Avro array `[]` (`wwHioz3/VYAiNwwA`). Native's parent
`ChildWorkflowScheduled` event provides the child identity and policies.
The child arguments and queue in the canonical record come from the child
run export. [Pinned decision manifest](https://github.com/durable-workflow/.github/blob/62a69df04875b789a85a46657405cb865d90fcd2/conformance/cross-release-replay/sets/rust/durable-workflow/5.5.0/sqlite/manifest.json)

| History event | Command sequence | Replay obligation |
| --- | --- | --- |
| 3, 4 | 1 | Schedule `release-replay.failing-child` and bind its recorded start. Call and link `01M8Y2QCJ8DCA62R0G5Y5HS7DY` identify child instance `01M8Y2QCJ8DCA62R0G5Y5HS7DW`, run `01M8Y2QCJ8DCA62R0G5Y5HS7DX`, with both close and cancellation policy `abandon`. |
| 5 | 1 | Resolve the same child call as failed with application failure `01M8Y2QCJR57NDSFD5HG3AXKC4`, type `RustWorkflowError`, message `worker loop error: fixture child failure`. |
| 6–8 | 2 | Replay the single `release-replay.echo` compensation with `["compensated"]` and recorded result `"compensated"`. Its execution ID is `01M8Y2QCKA699QQWGFKWFX2BFW`. |
| 9–12 | 3 | Use the durable `resume` wait at event 9 as the checkpoint. Signal receipt and application preserve wait `01M8Y2QCMGZ28TR9Y6BRTQYS6F` and signal `01M8Y2QCTSEMCD2AS41YYCAJPJ`. |
| 13–15 | 4 | Replay `release-replay.after-checkpoint`, with the same arguments and result as the compensation. This is a distinct execution, `01M8Y2QCVH7788AWQXB67EF9KK`. |
| 16 | — | Complete once with `{"outcome":"compensated"}` on the original parent run. |

`TestPublishedNativeSagaFixtureWireContract` checks the original bytes,
identity links, history sequence, activity routing and Avro payloads. The
current Go workflow entry accepts one positional argument. The equivalent
Go fixture should use one `durableworkflow.Unit` for both parent and child,
which encodes as `[{}]` (`wwHioz3/VYAiNwwCDgAA`).
`TestNativeSagaGoEntryBinding` verifies that carrier through the Go binder.
The full child-failure replay and Go-produced live capture are tracked in
[#4](https://github.com/durable-workflow/sdk-go/issues/4) and
[#54](https://github.com/durable-workflow/sdk-go/issues/54).

`TestReplayPublishedNativeSagaWithSagaHelper` replays the same export with
the Go workflow written with `workflow.Saga`, which shows that the helper adds
no command or history of its own.

## SDK metrics contract

`sdk-metrics-contract.json` copies the shared revision 2 recorder contract from
[durable-workflow/.github at 3b278309](https://github.com/durable-workflow/.github/blob/3b27830994a501fff53439436ab40c8affdce6e4/sdk-metrics/contract.json).
The SHA-256 is `081d98ec6f5f6e3812f81ddbe8d2589d75e7c6e457c580dc6631d7857594516a`.
The client and worker tests read the exact retained bytes.

## Workflow task turns

`workflow-task-turn-v1-vectors.json` copies Workflow's
[merged vectors](https://github.com/durable-workflow/workflow/blob/f19cf62f5a46670f5efb4adadd5d91e085db28a8/resources/protocol/workflow-task-turn-v1-vectors.json).
The SHA-256 is `aa0270e989c6a5f8ffe638024d6fe6ae04af29d40331d8c05a5687e3caa7707e`.
The normalized replay tests group `SignalApplied` and `UpdateApplied` events
by the applying turn ordinal. They also cover a signal-linked
`ConditionWaitSatisfied` when that signal has no separate `SignalApplied`.
The live claim and export adapter depends on the versioned producer.

## Payload decode recovery

`payload-decode-recovery-v1.json` is the exact five-case baseline from
[durable-workflow/.github at 37ad3ee6](https://github.com/durable-workflow/.github/blob/37ad3ee60b2be001adeae8cb07f0ff7c11df7a2f/conformance/payloads/payload-decode-recovery-v1.json).
The worker test verifies SHA-256
`14870e1ce672fe54ff26c3bb57ec6401152bdb019c1385ebc07350cc5d451852`
before using the shared signal case. The conformance adapter maps Go's
wrong-kind decode error to `value_kind_mismatch`.

## Native buffered signals

The two `native-3.56.0-*-export.json` files are unmodified responses from
Native 3.56.0's `/api/workflows/{workflow_id}/runs/{run_id}/history/export`
(published index
`sha256:4d0ee7137991f961e5cb584b6a1e6e2e334c70472b7a4d2fe8880a6326b55c60`,
SQLite, default settings). A Go worker built from the
[#299](https://github.com/durable-workflow/sdk-go/issues/299) fix recorded
them. `native_buffered_signal_test.go` defines the same workflows and replays
each export offline.

| File | SHA-256 | History |
| --- | --- | --- |
| `native-3.56.0-early-sleep-export.json` | `da8a5f58948b34cb6a6a1e9ca37b57e5321946057a14150cf546e354b0e9b4fe` | `goparity.inbox` with input `sleep-first`. Both `note` signals arrive before the first task, with buffered `signal-command:` wait IDs. The workflow sleeps one second, then each `SignalWaitOpened` takes a buffered identity. The wait resolves at its opening time, after the timer. |
| `native-3.56.0-sws-reuse-export.json` | `60c2606363a9a08e99bb2fb21484dcd53a2d13da52a9aa3b5e07b7de9edeca70` | `goparity.inbox` started by signal-with-start. Two later signal-with-start requests reuse the open run and record `StartAccepted` with outcome `returned_existing_active` before their signals. The result is `inbox:start:4`. |
## Native parent-close policies

These two files are unmodified Native 3.56.0 history exports (published index
`sha256:4d0ee7137991f961e5cb584b6a1e6e2e334c70472b7a4d2fe8880a6326b55c60`,
SQLite, default settings). `goparity.parent` calls
`goparity.waiter` with `CallChildWorkflowWithOptions`, using the parent's input
as the `ParentClosePolicy`. The child waits for a `release` signal that never
comes. Each parent was cancelled with `RequestCancellation` while it waited, so
its history ends `WorkflowCancelled, ParentClosePolicyApplied`.
`parent_close_policy_test.go` replays them, and checks that replay refuses the
same workflow when it authors the default policy.

| File | SHA-256 | Child outcome |
| --- | --- | --- |
| `native-3.56.0-parent-close-request-cancellation-export.json` | `473e25d85484231fd25dcd17d00bf03fd1f6f57937111dc068a5168e73b3f18f` | Cancelled cooperatively: its `AwaitSignal` returned a `*workflow.CancellationError` |
| `native-3.56.0-parent-close-terminate-export.json` | `98a5917482bb740bad336f410c966e7fedea4df17815466b1b5e9a1f1471a14c` | Terminated |
## Native external signals

These two files are unmodified Native 3.56.0 history exports (published index
`sha256:4d0ee7137991f961e5cb584b6a1e6e2e334c70472b7a4d2fe8880a6326b55c60`,
SQLite). `goparity.sender.plan` first waits for two parallel one-second timers,
then calls `workflow.SignalExternalWorkflow` seven times:
- an undeclared signal name and a delivered signal to an open waiter;
- its own workflow ID (`rejected`/`self_target`);
- a missing workflow (`target_not_found`/`instance_not_found`);
- a completed workflow, by current run and by its closed run ID
  (`target_closed`/`run_not_active`);
- an unknown run (`target_not_found`/`run_not_found`).

It then sleeps one second and returns the outcomes.
`external_signal_test.go` defines the same workflow and replays both exports.

| File | SHA-256 | Server |
| --- | --- | --- |
| `native-3.56.0-external-signal-export.json` | `98618e2de95a60fd642c1915cd731420dc2ce438b21a5a053e458ae06d17703a` | Default settings (schema version 2) |
| `native-3.56.0-external-signal-turns-export.json` | `5178a8758b0afb99d120df117f822739817e80fb83c8ea62ab78de8427d4c34c` | `DW_WORKFLOW_TURN_ENROLLMENT=true`, exported with `schema_version=3`. Each external signal resumes on the turn after its command's turn, with no recorded input application. |
## Native redrive

Native 3.57.0 (default settings) recorded these two exports of `live286.order`,
which calls `live286.reserve` and then `live286.charge`, each with one
attempt, under revision `r1`. The source run failed when `live286.charge`
returned a non-retryable `CardDeclined`, and its `WorkflowFailed` names step 2.
`Handle.Redrive` started the successor, which reused the reservation as a
bare `ActivityCompleted` and completed with `reserved-o1+charged-o1`.

| File | SHA-256 | Run |
| --- | --- | --- |
| `native-3.57.0-redrive-source-export.json` | `05dd91fb7c043b97767fd67b9683a31abb793df919adbe58b26ec4be632c13bc` | The failed source run. |
| `native-3.57.0-redrive-successor-export.json` | `144acd6e92e8621a8915ff2c8999ce4d3888535cbfa0d779ae163d828413cded` | The redriven run. |
## Native group cancellation

Native 3.57.0 recorded these exports of the `live285.*` workflows (default
settings, plus two with `DW_WORKFLOW_TURN_ENROLLMENT=true`). A client
requested cooperative cancellation about four seconds after each start, or at
once for `before-group`. The worker asked for delivery at the open group, and
each cancelled run then called `live285.cleanup`.

| Case | Delivery |
| --- | --- |
| `par-activities` | `parallel` 1+2; both running activities cancelled |
| `par-partial` | `parallel` 1+2; member 1 had completed, member 2 cancelled |
| `par-timers` | `parallel` 1+2; both timers cancelled |
| `select` | `parallel` 1+2 over the activity/timer selection; both members cancelled |
| `before-group` | `parallel` 1+2 before the group was scheduled |
| `after-group` | `timer` 3; the group completed before the request |
| `after-select` | `activity` 3; the selection resolved and its loser was cancelled before the request |

| File | SHA-256 |
| --- | --- |
| `native-3.57.0-group-cancellation-after-group-export.json` | `6f36d437181b5d4a234eb7e74fa88978a13df33d355773f27c9e97c31e1ddb96` |
| `native-3.57.0-group-cancellation-after-select-export.json` | `231daf627d96c9b1fc22209995604535c8fa9a56f0d3d54c456093f8420e73e1` |
| `native-3.57.0-group-cancellation-before-group-export.json` | `fd6124a452baf3a9bacc7ca1f029e1f8bb524077a3168f864a4b5b9eb4334000` |
| `native-3.57.0-group-cancellation-par-activities-export.json` | `052eb71c0d2eeb8d9d8c34a57255996ce30d0140b8cf805ff1d01c07eba36d65` |
| `native-3.57.0-group-cancellation-par-activities-turns-export.json` | `7103c41414f3f354298108d3b271bbe73cf7b6c1513c89c8705772e26ca7a063` |
| `native-3.57.0-group-cancellation-par-partial-export.json` | `33ecdecfdc9fccf062d025628b5382a278f6a584670ae47621ce7017c80774d3` |
| `native-3.57.0-group-cancellation-par-timers-export.json` | `8e80853c255077d486ed438d63278dc18ca0f4764e92b2512da744a448e5afae` |
| `native-3.57.0-group-cancellation-select-export.json` | `274ddcefc8ee26e20a7f04e1cf76e21c2f7796a97007826dde50295dbae1304a` |
| `native-3.57.0-group-cancellation-select-turns-export.json` | `2f1ac6b337faaa692949d4a56be82bcf78da9ba61690b509040a32146a6645db` |

## Native group updates

Native 3.57.0 (`sha256:50e353f1dc3b243867200b2573fffe047c2b567655e2dc2e57d8ab94175fd3ac`)
recorded these exports of the `live325.*` workflows (#325), with default
settings and, for the `-turns` files, `DW_WORKFLOW_TURN_ENROLLMENT=true`.
A client sent the `bump` update about 1.5 s after each start, and a second
one at 3 s for the two-update cases. The handler adds 1 to workflow state
that the run returns after its group. The cancel cases requested cooperative
cancellation at 3.5 s, after the update.

| Case | Group | Updates |
| --- | --- | --- |
| `par-activities` | two 4 s activities | one, both members open |
| `par-partial-two-updates` | 0 s and 6 s activities | two, both after member 1 completed |
| `par-timers` | 3 s and 5 s timers | one |
| `par-failure` | a failing 3 s activity and an 8 s activity | one, before the failure ends the group |
| `select-activity-wins` | 4 s activity against a 1 min timer | one |
| `select-timer-wins` | 30 s activity against a 4 s timer | one |
| `select-two-updates` | 6 s activity against a 1 min timer | two |
| `par-update-then-cancel` | two 30 s activities | one, then cancellation at the group |
| `select-update-then-cancel` | 30 s activity against a 1 min timer | one, then cancellation at the selection |

| File | SHA-256 |
| --- | --- |
| `native-3.57.0-group-update-par-activities-export.json` | `0dfa2fb795cb6dce13dd8ffd7df852cff968c2cd65295e7c47cf0cffaed6bc24` |
| `native-3.57.0-group-update-par-failure-export.json` | `95ea12db55b673f56751bc2b488a75aa55664f4fb9d6781442a864e3c43ce9c5` |
| `native-3.57.0-group-update-par-partial-two-updates-export.json` | `458aca50b31ae7dc3efd21651a8fee906c01df74defcddd2cfd1737cc336561f` |
| `native-3.57.0-group-update-par-partial-two-updates-turns-export.json` | `474e12f8627725ad1da0efa034cfdf75c97a8554b6c23894263107246f31acc7` |
| `native-3.57.0-group-update-par-timers-export.json` | `81d8b4ae6498055c72b4f52553a23f412cc0be5b46b883465335cbe9d09b56da` |
| `native-3.57.0-group-update-par-timers-turns-export.json` | `5abd7556261ed701136d5a6ef14e76d57018df69f3448deb052fe5717d5306e7` |
| `native-3.57.0-group-update-par-update-then-cancel-export.json` | `c2bd7fbc3e86a7c2c3b978f0248b147abee52d427fbb94f60f866d0996870cfe` |
| `native-3.57.0-group-update-par-update-then-cancel-turns-export.json` | `ff9c6f4507ffdd802155eefb62d72b74418eef505eaf0c3646f8646658159ca3` |
| `native-3.57.0-group-update-select-activity-wins-export.json` | `0e1cda47acf90b99763b3a6b45cd44e19f8e4b77cd681ecacd0bcf7b13cda187` |
| `native-3.57.0-group-update-select-timer-wins-export.json` | `293e53065963263cb43a5eba6b0fcbe36992a536f59a4ccc7a8bbf82d1de8fc6` |
| `native-3.57.0-group-update-select-two-updates-export.json` | `322c646994495d81c5c7465654e8362801257959cd40a16fe02c96e505839861` |
| `native-3.57.0-group-update-select-two-updates-turns-export.json` | `3a865cb60a3af5d89680af48a4c3eba95228fd435fdcf79b6a393f36dc02d417` |
| `native-3.57.0-group-update-select-update-then-cancel-export.json` | `e0505f794c1a5aebf3960f529db5e0ade668943877e0361c54264f823cd1c0f6` |

## Native payload offload

Native 3.57.0 (`sha256:50e353f1dc3b243867200b2573fffe047c2b567655e2dc2e57d8ab94175fd3ac`)
recorded these runs of `offload.flow` (#287), with default settings and, for
the `-turns` file, `DW_WORKFLOW_TURN_ENROLLMENT=true`. The `default`
namespace had local external payload storage with `threshold_bytes: 4096`,
and the client and the worker ran with `OffloadLargePayloads`. Each file is
`{"export": …, "objects": …}`: the unmodified export, and the stored bytes of
each referenced object, read from `GET /api/external-payloads/v1/{id}`.

The run's references are the 6,000-character start input, the 12,000-character
update input and the 14,000-character signal input (all stored by the client),
and the 10,000-character activity result and the workflow result (stored by
the worker). The 6,000-character side-effect result and the update result stay
inline: Native 3.57.0 accepts an unprotected reference there only for a
protected frame (server#1802).

| File | SHA-256 |
| --- | --- |
| `native-3.57.0-payload-offload-export.json` | `2e1c8f348154be4e354ed77cecaff2a5624773f464fb745d73cce16006da62fd` |
| `native-3.57.0-payload-offload-turns-export.json` | `3e7f7f6a8cdc2059ab92a2b354fd7fdcc270cd0126e1c8e40bf8cb8892e8b957` |

Native 3.58.0 (`sha256:fed9099ad2d2afb8c91ba89d6915397df998f946259d12d254dcc7e2c92ee39f`)
recorded the same run of `offload.flow` (#343), on SQLite with default
settings and, for the `-turns` file, `DW_WORKFLOW_TURN_ENROLLMENT=true`. The
storage, threshold and options are the same, and each export is the portable
history envelope (`ExportPortableHistory`). Native 3.58.0 stores an
unprotected update or side-effect result by reference (server#1805), so the
worker also offloads the 6,000-character side-effect result and the
12,200-character update result: seven references in all. The same worker on
Native 3.57.0 kept both inline and the run completed.

| File | SHA-256 |
| --- | --- |
| `native-3.58.0-payload-offload-export.json` | `9bf05d0486a96306bd1f22b38ad2781b4834536aa882422600aa2801cf52580d` |
| `native-3.58.0-payload-offload-turns-export.json` | `49dbd4d22258efdd4cc9fa41cee365e4ea5856815cd31e058fe1c6ac303243b7` |

## Native selection pairs

The `native-3.61.0-select-*-export.json` files are unmodified history exports
from the dev server pinned by CLI 2.25.0 (Native 3.61.0). They were recorded
by `TestPublishedDevServerSelectsChildrenAndSignals` with the Go worker of the
sdk-go#292 selection branch.

| Export | Workflow | SHA-256 |
| --- | --- | --- |
| `signal-wins` | Selects a slow child and signal `first`; the signal wins, then `AwaitSignal(first)` receives a second input. | `ed2ded9d360f5cfd9c537b22c0b35ac634f2a49fbe2c9eb0bc523988df55db39` |
| `child-wins` | Selects a fast child and signal `first`; the child wins, then `AwaitSignal(first)` opens a new wait. | `570ee363d7eeac7c9505271a033ab6c07d2a51c23805914f185112c5f87cbb15` |
| `late-loser` | As `child-wins`, but sleeps first. The signal is applied to the losing wait, and the next `AwaitSignal(first)` returns it. | `742df03bd96521b2038b75930440ce01f7ef0c1deb387850d38fba83d5a79f88` |
| `signal-first` | Selects signal `first` and a slow child; the signal wins. | `034e6f4e2be05500b9493e9061996caa38377a6836bc021236110c9dc2a81dc1` |
| `two-signals` | Selects signals `first` and `second`; `second` wins. | `d3a8a5e2d3297d65ddb270eb03e2364f67242476d4cbb929948d46b94077b27a` |

`TestSelectionPairsReplayNativeExports` replays each one and refuses it when
the members are authored in the other order.

## Native selections with conditions and child groups

The `native-3.62.0-select-*-export.json` files are unmodified history exports
from the dev server pinned by CLI 2.26.0 (Native 3.62.0, schema version 2).
The `-turns-export.json` files come from the
`ghcr.io/durable-workflow/server:3.62.0` image on SQLite with
`DW_WORKFLOW_TURN_ENROLLMENT=true`, exported with `schema_version=3`. Both sets
were recorded with the Go worker of the sdk-go#292 condition and group
branch. `selectGroupsRegistry` in `selection_groups_test.go` defines the same
workflows.

A condition member waits for `approved`, which signal `approve` sets. A group member is
`PrepareChildGroup` over two children. A `slow` child sleeps 30 seconds, a
`medium` child 3 seconds, a `fast` child returns at once and a `fail` child
fails.

| Export | Workflow | SHA-256 (default) | SHA-256 (`-turns`) |
| --- | --- | --- | --- |
| `condition-loses-to-child` | Selects an untimed condition and a fast child; the child wins. `approve` arrives during a five-second sleep, and Native satisfies the losing wait. The next `AwaitCondition` runs the handler and returns true. | `1b37cd340dd7788a03de30bc895088cd2062757cb45a399540f1b00aa1b00164` | `928b6db27d71911d0445084eaeed2a0fdbb60bd61010e5494c22d7a4626b7539` |
| `condition-timeout` | Selects a group of two slow children and a condition with a three-second timeout; the timeout wins and the condition returns false. | `aecacc098a19684c0376d597c65bf1b45df99e8624e9fe895ab88faf85992c19` | `43aa317cece2342c005a4a54992f5381a9060975ba74118973122e9484d467ea` |
| `group-wins-condition` | Selects a group of a fast and a medium child and a condition; the group wins when the medium child completes. | `3b28557603baa20328065b1e10b1537de1eeeba13faf5e5b8f3a02e02839c446` | `ff95e4f75821b1e3bcebe0824b8fc8fba7139290ccd582bb9c3ca6bc207ef1eb` |
| `signal-wins-group` | Selects signal `first` and a group of two slow children; the signal wins. | `9d6d42c905e3b568faf011d5720ff962583b72ae7ade733e28f99e6905e46e2b` | `2d34bab346dda90adfcc244da86b0d2b5f9a91ec7e1d508f44035500afa69ea8` |
| `group-wins-signal` | Selects a group of a fast and a medium child and signal `first`; the group wins, then `AwaitSignal(first)` opens a new wait. | `f23f79cb10887687349f0d282adea890a8ad171f7fbe7620bf0543826eba5a6a` | `c5adfe10ff6298de67bda18925066873f4a5da6ecf2ff431bf06adc186036525` |
| `group-fails` | Selects signal `first` and a group of a failing and a slow child; the group wins with the child's failure. | `db4dccfe77d9e7b929673dd2c6ed9c69960fa54548d8fb86ff0713e8fbd78ba2` | `d1c4c2f7402ebbadf9e0eedbaeaf826933351bddb3bb592182e1123cd7705722` |

`TestSelectionGroupsReplayNativeExports` replays each one and refuses it when
the members are authored in the other order.

## Native prepared local activities

The `native-3.62.0-prepared-local-*-export.json` files are unmodified history
exports from the dev server pinned by CLI 2.26.0 (Native 3.62.0, schema
version 2, SQLite), recorded for
[#290](https://github.com/durable-workflow/sdk-go/issues/290) by the Go worker
of this change (branched from `0d4fc7c9dbd39a253a510bfc3eedba3a5116b6c6`).
The worker registered `prepared_local_activities`,
`prepared_local_activity_groups` and
`prepared_local_activity_cancellation_policies`. `preparedLiveWorkflow` in
`native_prepared_local_test.go` defines the same workflow,
`fixture.dev-server-prepared-local`. Its `greet` activity fails its first
attempt for a `flaky` name, and its `block` activity runs until it is
released or cancelled.

| Export | What the run recorded | SHA-256 |
| --- | --- | --- |
| `scoped` | A scoped local `greet` heartbeats and fails. The retry's task runs the second attempt after a one-second backoff, which heartbeats and completes. A timer then replays the outcome. | `793e97e5a90b58e550da5ba988bb0dfb90292e2e5a1450aae44c273d40a4bcb1` |
| `try-cancel` | Run cancellation reaches a scoped local `block` under `try_cancel`. The scope's delivery records `ActivityCancelled` without an acknowledgement, the body gets a `*workflow.CancellationError`, and the run's delivery reaches the timer that follows. | `6fb029c5805138bba3c0c04b51f55b90bcecaecfa496c124f212e9df10628fdf` |
| `wait` | The same run under `wait_cancellation_completed`. The callback takes half a second to stop, and `ActivityCancellationAcknowledged` comes before `CancellationScopeDelivered`. | `2a74526bd41efd63bacae97f63ecc4ed02ac034db155d0bf000e172fbc7c1cc3` |
| `parallel` | `workflow.Parallel` over two local `greet` members and a remote activity. One local member completes, then the `flaky` one fails, and its retry task runs and completes the second attempt. | `c5b36e87b9efa91e3b34cdbbc9a39298a1b8db134925f7503c90e526aa757540` |
| `recovered` | A worker is lost while a scoped `block` runs. After the workflow task's lease runs out, another worker's claim calls `recover`, which records `ActivityRetryScheduled` with `local_recovery`, and runs the second attempt. | `1b4053817ac8155e3a484a721682ccbe882d49c669e5668bd368f28be0856079` |
| `deregistered` | The same recovery after the first worker shuts down and deregisters during the attempt. | `1e49999596d81fbc6af2a8805525dc5a0d849123c7b2c2d1717017ff68decb2c` |

`TestNativePreparedLocalActivityExportsReplay` replays each one without
running an activity, and `TestNativePreparedLocalActivityExportRefusesAChangedCall`
refuses the `scoped` export for a changed local call.

## Native worker sessions

The `native-3.62.0-worker-session-*-export.json` files are unmodified history
exports from the dev server pinned by CLI 2.26.0 (Native 3.62.0, schema
version 2, SQLite), recorded for
[#294](https://github.com/durable-workflow/sdk-go/issues/294) by the Go worker
of this change (branched from `d9045517a1a346d54b80344b6677037b8e68ef4e`).
Every worker set `WorkerSessions` and offered `fs:documents`.
`sessionLiveWorkflow` in `native_worker_session_test.go` defines the same
workflow, `fixture.dev-server-session`. Its activities run in the session
`documents:<mode>` with a four-second lease and a ten-minute TTL. Its
`release` activity calls `CloseWorkerSession`. Native records the session in
each activity event, with `null` for the options the command left out.

| Export | What the run recorded | SHA-256 |
| --- | --- | --- |
| `several` | Two capable activity workers poll the queue. Three activities run on the same one, across a six-second timer and a five-second activity, each longer than the lease. The last one closes the session. | `783f092eacfa48b913370f420c96438e4a87025e23422a417d06a9694331d1a4` |
| `closed` | The first activity closes the session. The next one in it is never started, and times out before it starts. | `118b0bc07349e6aee1ac6339804dcf5e781b3e69d0d82f761c896f86146de491` |
| `lost` | The session sets `NoReacquire`. Its holder runs one activity and is lost without closing the session, which expires with `lease_expired`. Another capable worker polls, and the next activity times out before it starts. | `9b1c23f780a4fca101d0dc0c2a3ed1ef929bf5f7fb9090c62a9d974a0b7108c0` |
| `taken-over` | The holder runs one activity and is lost, with the default lease. Native orphans the session with `worker_heartbeat_stale` when the holder's registration goes stale, and a worker started after that takes the session over and runs the next activity. | `ec5772cda7e086e5339fd09d70145ca9ebdbc8729d97ed3774be8dfc38117d6e` |

`TestNativeWorkerSessionExportsReplay` replays each one, and
`TestNativeWorkerSessionExportsRefuseAChangedSession` refuses each export for
a changed or removed session.

## Native service operations

The `native-3.64.0-service-operation-*-export.json` files are unmodified
portable history exports (`client.Handle.ExportPortableHistory`) from
`ghcr.io/durable-workflow/server:3.64.0` (digest
`sha256:2be33997b24bab2f9d7d6fd1503ac1897738bc288cd6a743cf3d806b6331a859`,
schema version 2, SQLite), recorded for
[#295](https://github.com/durable-workflow/sdk-go/issues/295) by the Go
workers of this change (branched from
`b5535aabc0c57e7f0bdfed4061d460990a670c52`). The `-turns` files come from the
same image with `DW_WORKFLOW_TURN_ENROLLMENT=true`. Their bodies carry
`workflow_task_turns` and no `workflow_task_turn_inputs`: Native records no
input application for a service call, so each call resolves on the first
turn at or after its outcome.

The caller, `go295.caller` on queue `go295.caller` in namespace `default`,
is `svcCallerWorkflow` in `native_service_operation_test.go`. Every call
targets endpoint `pay`, service `invoices` in namespace `billing`, where a
Go worker serves queue `go295.billing`:

| Operation | Binding |
| --- | --- |
| `invoice` | `start_workflow` of `go295.invoice`, which returns a receipt. |
| `decline` | `start_workflow` of `go295.decline`, which fails with the non-retryable application error `CardDeclined`. |
| `hold` | `start_workflow` of `go295.hold`, which waits for a `release` signal, under a `cancellation_policy` that allows cancel and propagates it. |
| `charge` | `activity_execution` of the activity `go295.charge`. |
| `adjust` | `update_workflow` of `adjust` on `go295.ledger`. |
| `approve` | `signal_workflow` of `approve` on `go295.ledger`. |
| `notify` | `invocable_http`. |

| Export | What the run recorded | Default SHA-256 | `-turns` SHA-256 |
| --- | --- | --- | --- |
| `start` | `invoice` waits for completion: `ServiceCallStarted`, then `ServiceCallCompleted` at sequence 1 with the receipt. | `fc2c64abd140fae53f0982aeb7331bd6dce8b6fb0aedc119ce90a69496901908` | `74ad37efe2ec2dd926cf71494520f11ec5393e51dc22f8f9dcdd3a7832282e83` |
| `signal-update` | `adjust` on a running ledger returns its total, `150`. `approve` then completes at admission with one `ServiceCallCompleted` whose result is Avro null. | `6fc28d5edd0a5524516c2523633dd0706eb40abdc6d67182ac8e48c8dc1919e9` | `890d2a47bc1d76e8e2764f6d49c740e5df4217b2414233c58740f9cf03980163` |
| `activity` | `charge` runs as a standalone activity in `billing` and completes with `charged:o-3`. | `7f1651320da52238ac766bcae6059fefb0f78b54bf66eade6ea78eac84c7bacb` | `1d86bfdcef5b60e70609348d819d69165ebafdf84452086614abc94e326db3ef` |
| `failure` | `decline` fails with `handler_failed`, type `CardDeclined`. `notify` and the unknown `missing` fail at admission with `invocable_carrier_unavailable` and `unknown_target` (`rejected_not_found`). | `af5d2ef03ab54848ab55de44c30261aec012678ecab72e390c42249c1caeea21` | `ecdcec00d5e12c531f8e48d236b05ff190c04452626cab99c82d4b4a45a9e14e` |
| `accepted` | `invoice` with `WaitFor` accepted resolves at `ServiceCallStarted`. No terminal event follows. | `4bd2a32df93c3312e495933ccc14d864f2dc1d179ba8b2f735fdda5f9fe1db7b` | `9aef7a2c562e77c162a2ccf327d05240d2a5310c240835227cfbcd10e5cceb91` |
| `cancellation` | A cooperative cancellation is requested while `hold` waits. The caller's delivery at the call waits (`cancellation_waiting_for_service_operation`) while Native cancels the target under the same request. `ServiceCallCancelled` and then `CooperativeCancellationDelivered` follow, and the run closes cancelled. | `5760b29a42f117459efe799102782eed172123ca1dd189d14b40cc216d771cc6` | `57577d30d8e7b691194980d84cdd1909679f30ae908b0e583478c3db37d5544e` |
| `restart` | `hold` through `PrepareServiceOperation` and `Get`. The caller's worker process is killed (SIGKILL) once the call is started, the target is released, and a new worker process replays the run from `ServiceCallStarted` and `ServiceCallCompleted` and completes it. | `60ac463a379f28f837a17ce5ec00c55ca0fbfbb166f986be2c441b3afd501446` | `a2d3fca0c3ec8a19eed15ebcd5f1ddbd8362f7d0564e183e80c314d358f1b756` |

`TestNativeServiceOperationExportsReplay` replays all fourteen, and
`TestNativeServiceOperationClaimsReplayTheirRecordedCommands` replays every
workflow task of each default export from the history it claimed.
`TestServiceOperationReplayRefusesAChangedCall` and
`TestServiceOperationReplayRefusesChangedHistory` refuse a changed endpoint,
operation, request, target namespace or `WaitFor`, and edited call
identities, statuses, requests and results.

## Native 3.67.0 selection pairs

The `native-3.67.0-select-*-export.json` files are unmodified history exports from
`ghcr.io/durable-workflow/server:3.67.0` (digest
`sha256:84fb7f553cac110169e07e5e21e355325ac251b65752ce037236131188cbd70e`,
schema version 2, SQLite, no turn enrollment), recorded for
[#424](https://github.com/durable-workflow/sdk-go/issues/424) by the Go worker
of this change (branched from `a0ea83607fb5ac33605f90d0f1c0a1333d7a987b`).
The Server listed every pair in `selection_member_pairs`.
`native_pairs_abandon_test.go` defines the workflows.

`pairs424.select` selects over one of the pairs Native 3.67.0 added. A
`fast` child returns at once, a `medium` child sleeps 2 seconds and a `slow`
child 3 seconds. The condition waits, without a timeout, for an `approve`
signal. After the winner, the workflow calls `CancelLosers`: it cancels a
losing timer, and returns an error for a losing child, group or condition.

| Export | What the run recorded | SHA-256 |
| --- | --- | --- |
| `select-child-beats-timer` | A `fast` child and a one-minute timer. The child wins, and `CancelLosers` records `TimerCancelled` and `SelectionOperationCancelled` at sequence 2. | `005f2764c9f8d848cdad34ab8262a2d56bf34390d4811c5ad88cd57408496423` |
| `select-timer-beats-child` | A `slow` child and a one-second timer. The timer wins. The child keeps running and completes during the six-second sleep that follows. | `5663f7797066e84f7f000a9e11ef3a823b13f7ffbf57a8698e687b780f82a840` |
| `select-group-beats-timer` | A group of a `fast` and a `medium` child, and a one-minute timer. The group wins when the `medium` child completes, and the timer is cancelled at the selection's last sequence, 3. | `0020f561822c44a6369a7b969883192f01b61d0368943820d863539be878a154` |
| `select-timer-beats-condition` | A one-second timer and the condition. The timer wins. | `04af847bf7b08e9b30a2b5338f1d278e649586c869d46325f07ad787979fc1bd` |
| `select-condition-beats-timer` | A one-minute timer and the condition. `approve` makes the predicate true, the condition wins, and the timer is cancelled at sequence 1. | `b6ccf22a405da7d709e32564bba388666d99cf0f646dc7d7348e98268f33e16e` |

No export records `SelectionCandidateReady`: Go conditions don't request
`condition_wait_input_order`, so a timer never races a receipt-ordered
condition.

`TestNative367SelectionPairExportsReplay` replays each one, and refuses each
selection with its members in the other order.
`TestNative367SelectionPairReplayRefusesChangedHistory` refuses edited loser
coordinates and winners.

## Native 3.67.0 command outcome turn inputs

The `native-3.67.0-*-turn-inputs-export.json` files are unmodified portable
history exports (`client.Handle.ExportPortableHistory`) from
`ghcr.io/durable-workflow/server:3.67.0` (digest
`sha256:84fb7f553cac110169e07e5e21e355325ac251b65752ce037236131188cbd70e`,
schema version 2, SQLite, `DW_WORKFLOW_TURN_ENROLLMENT=true`), recorded for
[#415](https://github.com/durable-workflow/sdk-go/issues/415) by the Go
workers of this change (branched from
`d75ee44d6197d6b71fa142596fddd425d47ea3ba`). The caller's worker negotiated
`command_outcome_turn_inputs`, so Native recorded each service call's or
external signal's outcome as the input of the turn it resumed
(durable-workflow/server#1906): the first turn that starts at or after the
outcome. The live worker read each one as its claim's pending input.

The service-operation files repeat the seven
[Native service operations](#native-service-operations) runs, with the same
caller, service workers, endpoint and operations. Each run has the turn
table and event types of its 3.64.0 `-turns` export, and adds the inputs:

| Export | Recorded outcome inputs (`history_sequence` → `turn_sequence`) | SHA-256 |
| --- | --- | --- |
| `service-operation-start` | `ServiceCallCompleted` 4 → 2 | `e912faf1741ed3d7371cd24941fe04ada8cc526adaab7349a025befe33a24030` |
| `service-operation-signal-update` | `ServiceCallCompleted` 4 → 2, 5 → 3 | `5bbeaeba6e5d0aa62c4b3d17f7025e4f67543660defe04ca92300b2eb68e8563` |
| `service-operation-activity` | `ServiceCallCompleted` 4 → 2 | `f9872d0cac498a1bc3c02cbeca49b6f4ca842c2f56589df6f84000f8f6c5a2b3` |
| `service-operation-failure` | `ServiceCallFailed` 4 → 2, 5 → 3, 6 → 4 | `0735f161b20c24621f8618358256e970be82f8c5f19d0ee2864e5c04f28e2419` |
| `service-operation-accepted` | `ServiceCallStarted` 3 → 2 (the call resolves at admission) | `96b40d1d5354020ee3169c39e2cb3b7f3e905675b7cdc97dde002c0480ae1452` |
| `service-operation-cancellation` | `ServiceCallCancelled` 5 → 3, the turn that also applies `CooperativeCancellationDelivered` | `189a8104db3a6729da57f2bac4534f27db8a2b793023393aa3c5a42bd368c82d` |
| `service-operation-restart` | `ServiceCallCompleted` 4 → 2, read by the replacement worker | `bc33dc825cae5a91f8f0198507be44d4cddb2f641077cbf66d4574974bb585ee` |

`external-signal` is `goparity.sender.plan` from
[Native external signals](#native-external-signals) with `Parallel` set. Its
target declares the `release` signal, so the undeclared `nope` is
`rejected`/`unknown_signal` here. It records `TimerFired` 6 → 2 for the
timer barrier, the seven outcomes `ExternalSignalFailed` or
`ExternalSignalDelivered` at 8, 10, …, 20 → turns 3 to 9, and `TimerFired`
22 → 10. SHA-256
`b743d91d0480eaf19ccae60fee9173f4748362b7c35dbab28dd6faccec2af79e`.

`TestNativeCommandOutcomeTurnInputExportsReplay` replays each export, then
again without its outcome inputs, through the inferred turns.
`TestCommandOutcomeTurnInputsMatchOlderHistories` places the recorded
inputs on the 3.64.0 `-turns` histories, which replay too.
`TestCommandOutcomeTurnInputClaimsMatchInference` replays every task an
outcome resumed, except the cancellation delivery, as a live claim with the
input pending, and checks it authors the command the same claim authors
without any outcome input. `TestCommandOutcomeTurnInputOnAnotherTurnIsRefused`
refuses each input moved to the turn before or after, an admission that
doesn't resolve its call, and an outcome outside the applying turn's window.

## Native workflow identity

`native-3.70.1-identity-successor-export.json` is the unmodified history
export of run `01MA9TMB1BNA9T6TD11G20NVKZ` of workflow `identity-1`,
recorded on the CLI 2.35.1 development server (Native 3.70.1) by the
`workflowtest` identity test (sdk-go#447). SHA-256
`239299f4f8c469bc5c3910a440a9a1513b0fc3945747354642d6aca8663174ff`.

The `fixture.dev-server-identity` workflow calls
`fixture.dev-server-identity.report`, which returns the `WorkflowID` and
`RunID` of its `worker.ActivityInfo`, and refuses a report that differs from
the workflow's own `WorkflowID` and `RunID`. Its first run continued as new;
this successor waits for `fixture.dev-server-identity.finish` and returns
both identities. `TestReplayPublishedNativeIdentityExport` replays the
export, and refuses it with another workflow ID.
## Native duplicate starts

`native-3.70.1-duplicate-starts-export.json` is the unmodified history export
of run `01MA9TMBGZTBRFP9FEYGST2ZDV` of workflow `start-options-1`, recorded
on the CLI 2.35.1 development server (Native 3.70.1) by the `workflowtest`
start-options test (sdk-go#448). SHA-256
`7f19a64e13533ec6e9012dfee4827468481617c1f83c1ff8862eb605d12c49c5`.

The `fixture.dev-server-start-options` workflow waits for one
`fixture.dev-server-start-options.release` signal and returns `"released"`.
While the run was open, two starts with the `fail` policy were refused
(`StartRejected` 3 and 4) and a `use-existing` start returned the run
(`StartAccepted` 6). After the run completed at 10, one more start was
refused (`StartRejected` 11). Native records every refusal on the run it
found. `TestReplayPublishedNativeDuplicateStarts` replays the export, and
`testdata/replay-regressions/duplicate-start-refusals.json` keeps the same
history with the payload fields replay reads.

## Native metadata upserts

These two files are unmodified Native 3.71.0 history exports (the published
`ghcr.io/durable-workflow/server:3.71.0` image, SQLite, default settings).
workflowtest's `TestPublishedDevServerUpsertsTheMemoAndSearchAttributes`
recorded them, and `workflow_metadata_test.go` defines the same workflow.
`fixture.dev-server-metadata` starts with the memo `{"origin":"start"}`,
upserts a memo and one search attribute of each type, waits for an `advance`
signal, upserts a memo that removes `owner` and search attributes that remove
`Attempts`, waits for a second signal and returns the first signal's text.
The recorded `Note` value is the trimmed `first pass`.

| File | SHA-256 | History |
| --- | --- | --- |
| `native-3.71.0-metadata-upserts-export.json` | `da6ef34a75866d972ee2118086099bc5038db045703d2f601c89c72f15c736e8` | Schema 2. `MemoUpserted` and `SearchAttributesUpserted` at sequences 3, 4, 9 and 10. |
| `native-3.71.0-metadata-upserts-turns-export.json` | `47f55180b4459b56bd1bc212dc53dfc361688d91b94b5788b211ad84e989d411` | `DW_WORKFLOW_TURN_ENROLLMENT=true`, exported with `schema_version=3`. The same history with the workflow task turns. |

`../../testdata/replay-regressions/workflow-metadata-upserts.json` keeps the
schema 2 history's events, without their task and command records. Go
v1.19.0 refuses its first `MemoUpserted` as unsupported by sequential replay.

## Native immediate cancel and terminate

These four files are unmodified Native 3.71.0 history exports (the published
`ghcr.io/durable-workflow/server:3.71.0` image, SQLite, default settings).
workflowtest's `TestPublishedDevServerCancelsARun` recorded them, and
`server_close_replay_test.go` defines the same workflow.
`fixture.dev-server-cancel` waits for a `release` signal. The `-turns` files
were recorded with `DW_WORKFLOW_TURN_ENROLLMENT=true` and exported with
`schema_version=3`.

| File | SHA-256 | History |
| --- | --- | --- |
| `native-3.71.0-cancel-export.json` | `033548b7611e58524a69e83655c1d471966d7efe9f18154e0cb654946ad65653` | `Handle.Cancel` with a reason: `CancelRequested` and `WorkflowCancelled` after the signal wait. |
| `native-3.71.0-cancel-turns-export.json` | `67fc86cd5904568c04fb16067427ee3b99a5ab73c854dc6324729076c5fcb04b` | The same, with workflow task turns. |
| `native-3.71.0-terminate-export.json` | `3535881d8a446636214a9dae5230d4bddcf4eb4085ee0b6db00caa88a359363f` | `Handle.Terminate`: `TerminateRequested` and `WorkflowTerminated` after the signal wait. |
| `native-3.71.0-terminate-turns-export.json` | `bd860f6e9a34447baff4d8872e83879ac6a34803d6eb960beaa15b9cfb91261f` | The same, with workflow task turns. |

## Native ranged versions

These four files are unmodified Native 3.71.0 history exports (the published
`ghcr.io/durable-workflow/server:3.71.0` image, SQLite, default settings).
workflowtest's `TestPublishedDevServerSelectsRangedVersions` recorded them,
and `replay_get_version_test.go` defines the same workflow.
`fixture.dev-server-version` calls `GetVersion("pricing", -1, 2)`, waits for a
`release` signal, then calls `GetVersion("zero", 0, 0)` and
`GetVersion("pricing", -1, 2)` again. The legacy run started on a deploy
without the first call, so the current code reads `DefaultVersion` there. The
`-turns` files were recorded with `DW_WORKFLOW_TURN_ENROLLMENT=true` and
exported with `schema_version=3`.

| File | SHA-256 | History |
| --- | --- | --- |
| `native-3.71.0-version-new-export.json` | `848b3c0e78094461d33dea4e50decb62ad0bfbaa7a6bfd236751e517ab3e7bb4` | `VersionMarkerRecorded` for `pricing` (2 in -1..2) at sequence 3 and `zero` (0 in 0..0) at sequence 8. The result is `2/0/2/b`. |
| `native-3.71.0-version-new-turns-export.json` | `4df807869fcd506182afd4331806397d99b79240804289e3a85083c679ffc448` | The same, with workflow task turns. |
| `native-3.71.0-version-legacy-export.json` | `b06468dc7920923201d37b88376f0d11b514b900f1a9d64c2a66e68883a0c3bf` | No `pricing` marker; `zero` at sequence 7. The result is `-1/0/-1/a`. |
| `native-3.71.0-version-legacy-turns-export.json` | `866aed12d1c45f7adf64c230d7aaf6374a4a6eb438fc4fc97c193ce59342ac16` | The same, with workflow task turns. |

## Native timeout cleanup

These eight files are unmodified Native 3.71.0 history exports (the
published `ghcr.io/durable-workflow/server:3.71.0` image, SQLite, with the
maintenance loop on and a one-second repair throttle). Each name has a
schema 2 export and a schema 3 export recorded with
`DW_WORKFLOW_TURN_ENROLLMENT=true`. workflowtest's
`TestPublishedDevServerCleansUpBeforeATimeout` recorded them, and
`timeout_cleanup_test.go` defines the same workflow: it sleeps for an hour,
checks that the wait returned timeout cleanup, then acts on its mode. Unless
noted, the run has a 5 s run timeout with 3 s of cleanup.

| Files | SHA-256 | History |
| --- | --- | --- |
| `native-3.71.0-timeout-cleanup-complete-export.json`, `native-3.71.0-timeout-cleanup-complete-turns-export.json` | `1cdb5c70251863fc1c453f1722388c6242d85520eac3e6628a9f8d4cd9a988d5`, `e90664c973e91617a51db8caab1268aab6a48185c613f28f359e264da84f68de` | Mode `complete`: the workflow runs the cleanup activity and returns the delivered cancellation. `WorkflowTimedOut` records cleanup `completed`. |
| `native-3.71.0-timeout-cleanup-fail-export.json`, `native-3.71.0-timeout-cleanup-fail-turns-export.json` | `762f2293475e712671dd26e7742062e88f962700774e236464ec6fb7e761aae2`, `cf6f6d155e8c2352b44e171113ee31ad02a27009760090a798ad642bbc2f55e7` | Mode `fail`: the workflow runs the cleanup activity and returns another error. `WorkflowTimedOut` records cleanup `failed`. |
| `native-3.71.0-timeout-expire-export.json`, `native-3.71.0-timeout-expire-turns-export.json` | `fe1147e4a7c7120ed4388cc2fbb0c7fcd366e0faef37ceb2dae7513332d3a315`, `4bde5ceb944fcde1def617b44432cccf4d9698b2192f4f6b7dc2b4c11561fd57` | Mode `expire`, 2 s of cleanup in a 4 s run timeout: the workflow sleeps again, and the Server cancels the timer and records cleanup `expired`. |
| `native-3.71.0-timeout-hard-export.json`, `native-3.71.0-timeout-hard-turns-export.json` | `843a0859a6d8b088fc5a77eb550476f769f0cf3ab46259917e783024a79a56ac`, `39490c9166d33509e0e6a1222ef55e3313545714a944b96cc87292eca919eae1` | Mode `hard`, a 4 s run timeout without cleanup: the Server cancels the timer and records a plain run timeout. |

## Native continue-as-new options

These four files are unmodified Native 3.71.0 schema 3 history exports (the
published `ghcr.io/durable-workflow/server:3.71.0` image, SQLite,
`DW_WORKFLOW_TURN_ENROLLMENT=true`). workflowtest's
`TestPublishedDevServerContinuesWithOptions` recorded them, and
`continuation_target_test.go` defines the same workflows.

| File | SHA-256 | History |
| --- | --- | --- |
| `native-3.71.0-continue-options-turns-export.json` | `a8f5c9c523bd9b91de2c083997298a8194edeccc9e49ea54ef99e8f00b9da724` | `fixture.dev-server-continue.first` continues as `fixture.dev-server-continue.second` on queue `fixture.dev-server-continue.next` with target `inherited`. `WorkflowContinuedAsNew` records resolution `inherited`. |
| `native-3.71.0-continue-options-successor-turns-export.json` | `9d3b0f4965ed0583d99b748845cdab0efacb818ecfe2e1558e2dc745df9fcc59` | Its successor, which returns `second:first:start`. |
| `native-3.71.0-continue-promoted-turns-export.json` | `067f6630bed07fcef37a1a5ba3ad167e7a71f5ee1eaabadd122a40e862406982` | `fixture.dev-server-continue.promoted` on build `build-1` continues with target `promoted`. Native refused the completion with `promoted_build_unavailable` until the test promoted `build-1`; `WorkflowContinuedAsNew` records resolution `promoted`. |
| `native-3.71.0-continue-promoted-successor-turns-export.json` | `e9dae286dd9ec72f583b8dd993541a39649c9fe997a81359056d48d71f2e1e6b` | Its successor, which returns `promoted`. |

## Native message streams

These fourteen files are unmodified Native 3.71.0 history exports (the
published `durable-workflow-server` 3.71.0 binary, SQLite, default settings).
workflowtest's `TestPublishedDevServerReceivesMessageStreams` recorded them in
the message stream conformance scenarios, and `message_stream_test.go`
defines the same workflow. Messages arrive as the runtime signal
`__durable_workflow_message_stream`, each receipt taken by a signal wait, and
each completion that moved a cursor is followed by a `MessageCursorAdvanced`
for the `orders` stream. The `-turns` files were recorded with
`DW_WORKFLOW_TURN_ENROLLMENT=true` and exported with `schema_version=3`.

| File | SHA-256 | History |
| --- | --- | --- |
| `native-3.71.0-message-stream-ordered-export.json` | `5184712a6d0e5cdb9e473222147ab7252ec0e93a5010cbe4c7095733e5cf5aac` | Five messages appended while the run waits. Each wait takes one receipt, and the result is `m1@1:item-1,…,m5@5:item-5`. |
| `native-3.71.0-message-stream-ordered-turns-export.json` | `b3496ae7120a8d842860f2b132d92d6249a26c4a684ca60ad7cb852d7545630a` | The same, with workflow task turns. |
| `native-3.71.0-message-stream-batch-export.json` | `106791d2c7add009e3419a38a3758dd79544d2437a445298aba3b188a8bcf4fe` | Three messages appended while the run sleeps. One wait takes `b1` and the receive also takes `b2` and `b3`, received before the wait opened: the completion moves the cursor from 0 to 3, and Native rejects the two unapplied receipts after `WorkflowCompleted`. |
| `native-3.71.0-message-stream-batch-turns-export.json` | `ac419896dab0c6343c7b200beef40c309db42fa411ece804185808aa18b24a0c` | The same, with workflow task turns. |
| `native-3.71.0-message-stream-duplicate-export.json` | `8c341b744c9ec551eff474b07f42c906519df9554cebf0d698b0945d9e567e19` | `order-1` appended twice with the same input and once refused with other input; the run receives three messages. |
| `native-3.71.0-message-stream-duplicate-turns-export.json` | `8afd51822e8588cd263931e47546da21fa5b9ab1263bd1da11b98f8a620d52fb` | The same, with workflow task turns. |
| `native-3.71.0-message-stream-continue-export.json` | `0ae3a765319f9d4918a9b3974ce512391185648508e61f30ae3454c5efbdad73` | The first run receives `c1` and continues as new while `c2` and `c3` are pending. |
| `native-3.71.0-message-stream-continue-turns-export.json` | `43601f335b3e6421cda4bff9b19a28cfdff501e46bc1d72a20ea225cabd8a04e` | The same, with workflow task turns. |
| `native-3.71.0-message-stream-continue-successor-export.json` | `93ce9ef7bcf1c427e0709e909be4c2672a220ed51b59a5d92a5fc658f39a1a39` | The next run receives the cursor checkpoint, `c2` and `c3` together, then `c4` at position 4. |
| `native-3.71.0-message-stream-continue-successor-turns-export.json` | `347969a165db11c2c77d67821d62b161cf4edeb270482a6fc8dd11fd5ece1a64` | The same, with workflow task turns. |
| `native-3.71.0-message-stream-replaced-export.json` | `5c13def5560505c915d4f65a4f48fb9a324444e618802c5aed813d028066f8ba` | Worker A receives `w1`; worker B replays the history and receives `w2` and `w3`. |
| `native-3.71.0-message-stream-replaced-turns-export.json` | `0361f0a69f3b011d6ed7c2387066083112f85ab9ac85afac779fa907d2117692` | The same, with workflow task turns. |
| `native-3.71.0-message-stream-restart-export.json` | `0361c2ea4a1a851f0cc8413326beaee8018aac27d565fbf55009ca785fd242c9` | Native restarted while the run waits after `r1`; the run receives `r2` at position 2 and `r3`. |
| `native-3.71.0-message-stream-restart-turns-export.json` | `4b37c86b161fb46b5e6cb3514754e950ebe2e870357c4cbd64bd9d60a5a85427` | The same, with workflow task turns. |

## Native history budget

These three files are unmodified Native 3.71.0 history exports (the
published `ghcr.io/durable-workflow/server:3.71.0` image, SQLite,
`DW_V2_CONTINUE_AS_NEW_EVENT_THRESHOLD=12`; the turns exports with
`DW_WORKFLOW_TURN_ENROLLMENT=true`). workflowtest's
`TestPublishedDevServerRecommendsContinueAsNew` recorded them, and
`history_budget_test.go` defines the same loop: it reads the budget, runs
one activity per reading, and continues as new when the Server recommends
it.

| File | SHA-256 | History |
| --- | --- | --- |
| `native-3.71.0-budget-turns-export.json` | `6d7486392a7554b3ee99679b704391d6ed3bdc789e1b1f1f6b6ae896153724f7` | Four readings recorded as side effects, at 2, 6, 10 and 14 events. The last recommends continuing as new on `event_count`, and the run continues. |
| `native-3.71.0-budget-successor-turns-export.json` | `7620aa0bb5ae2dd0cd9b059ae7de854e82b33bd3afe06f197d11ac7649553a82` | Its successor, which reads an `ok` budget and returns `done`. |
| `native-3.71.0-budget-successor-export.json` | `262c1273af49c14947e383306eb454e2c2e70f9d9433547802bae8dc49e3895f` | The same successor from a run without turn enrollment (schema 2). |

## Native child workflow options

These eight files are unmodified Native 3.71.0 history exports (the
published `ghcr.io/durable-workflow/server:3.71.0` image, SQLite, with the
maintenance loop on and a one-second repair throttle) of parents whose
child took options. Each name has a schema 2 export and a schema 3 export
recorded with `DW_WORKFLOW_TURN_ENROLLMENT=true`. workflowtest's
`TestPublishedDevServerStartsChildrenWithOptions` recorded them, and
`child_options_test.go` defines the same parent: it starts
`fixture.dev-server-child-options.child` on the
`fixture.dev-server-child-options.children` queue with the options for its
mode, and returns the child's result or its failure.

| Files | SHA-256 | History |
| --- | --- | --- |
| `native-3.71.0-child-options-id-export.json`, `native-3.71.0-child-options-id-turns-export.json` | `56074128297812d09d8c6cf3a393b94761c2ce97baf88fb8e76a47a9303ff38f`, `7c54e36a4b6ccb4132057bfd9046f7e04496223b929c294898bb7bbc4d43fd25` | Mode `id`: `ChildWorkflowScheduled` records `requested_child_id` `child-options-named`, and the child completes. |
| `native-3.71.0-child-options-retry-export.json`, `native-3.71.0-child-options-retry-turns-export.json` | `01ce61c41048a79f98d2fa7aa02993df4f8a923c598346e996f6b342e9a611c4`, `74abcdc0b253a9201b1558bc7e15ce76b3a47d88f9ed8be9b80f03c327aab6db` | Mode `retry`, two attempts with a 1 s backoff: the first run fails, and a second `ChildRunStarted` names it in `retry_of_child_workflow_run_id` before the child completes. |
| `native-3.71.0-child-options-timeout-export.json`, `native-3.71.0-child-options-timeout-turns-export.json` | `7515c1828108bd06d42a6b0ccbe6eea0d3c79b7c548e08b489a2fbbd1a86c1aa`, `719f331c28768c0bfadf23b05baa2a2b14d2df6209b770d3e65991bb07996a4a` | Mode `timeout`, a 10 s execution and 3 s run timeout: the child sleeps, and `ChildRunFailed` records `timed_out`. |
| `native-3.71.0-child-options-cleanup-export.json`, `native-3.71.0-child-options-cleanup-turns-export.json` | `41e5102bde9014a4bf00d379da215ca6cdab98693cd9d12b01041601c7609f71`, `54ebec233f09e0d170315af0f04296955f380d419f305f25cfa63a79f5d2258b` | Mode `cleanup`, ID `child-options-cleaned` with a 5 s run timeout and 2 s of cleanup: the child returns the timeout cancellation, and `ChildRunFailed` records `timed_out`. |

## Native parallel failure policies

These ten files are unmodified Native 3.71.0 history exports (the
published `ghcr.io/durable-workflow/server:3.71.0` image, SQLite, with the
maintenance loop on and a one-second repair throttle). Each name has a
schema 2 export and a schema 3 export recorded with
`DW_WORKFLOW_TURN_ENROLLMENT=true`. workflowtest's
`TestPublishedDevServerAppliesParallelFailurePolicies` recorded them, and
`parallel_policy_test.go` defines the same workflow. Its
`fixture.dev-server-parallel-policy.work` activity fails after one second
for `fail`, heartbeats until it is cancelled for `slow`, and otherwise
returns its input.

| Files | SHA-256 | History |
| --- | --- | --- |
| `native-3.71.0-parallel-mixed-failure-export.json`, `native-3.71.0-parallel-mixed-failure-turns-export.json` | `3ff585d3c3e02b37e6d9d6ecc1cdeb7b0ebc47142014126b29bcd67637db9543`, `8062e37116e0a0632df93ca86cb8a92e5a20883450bc843d3e31a9cbc10838e0` | A group without a policy of a failing activity and a one-hour timer: the workflow returns after the failure, and the Server records `TimerCancelled` for the open timer as it closes the run. |
| `native-3.71.0-parallel-policy-propagate-export.json`, `native-3.71.0-parallel-policy-propagate-turns-export.json` | `3670599033420c9f2d21982e8a092a16a8e124493493037be75dd632a288eecb`, `77e56736d1171d20db4e7a32f24886fc613b48e48a8a3a5376a501a3717ba982` | Two activities under `propagate`, which both complete. |
| `native-3.71.0-parallel-policy-cancel-export.json`, `native-3.71.0-parallel-policy-cancel-turns-export.json` | `1765e93f5bc976fa5af988ce7160966c1dd3487c69b7cf2fbf4ccd111ec77cde`, `a0c37c8e321c56ac030a603c65a01397190260f7d2fae1f9761b4ab2b1acbc53` | `slow`, `fail` and a one-hour timer under `cancel_remaining`: after `ActivityFailed`, the Server records `ActivityCancelled` and `TimerCancelled` with a `parallel_group_cancellation` cause that names it. |
| `native-3.71.0-parallel-policy-settle-export.json`, `native-3.71.0-parallel-policy-settle-turns-export.json` | `660983c73064e25639d181afc9177f76329711e925942899469ae726a90acc3c`, `de02e9518e752d11dac90264287677c3fce178f259bf1be0e40e430bb2fda696` | `ParallelSettled` over `fail`, a two-second timer, `ok` and a nested group of `ok` and `fail`: the group resumes after the timer, with two failed members. |
| `native-3.71.0-parallel-policy-settle-futures-export.json`, `native-3.71.0-parallel-policy-settle-futures-turns-export.json` | `b309abf104fc0ba36c83b7e8299e530abee21d16ea798412d24bc337c15ad281`, `73efa3d2fcc1653ee567d59d7235001460041ed8c8a0f1b4aa7d3dfcf6f5a56b` | `AllSettled` over a failing and a passing activity future, with the failing one repeated. |

## Conditions beside a condition group

These are HTTP exports from Native 3.73.0. `condition_group_neighbors_test.go`
defines the workflow and the signal that recorded them.

| File | SHA-256 | History |
| --- | --- | --- |
| `native-3.73.0-condition-group-after-held-wait-export.json` | `835ae5295cdefc1c94dc54c88a16bf1ec5b26010aa8677507c6e8395491e6d15` | A wait that already holds records nothing, and a group of two waits follows and times out. |
| `native-3.73.0-condition-group-after-woken-wait-export.json` | `1d2ca21de8b7d43988f7ef9bea1d6d6f86f7588ac945decec8ff8f430ad644b1` | A signal satisfies a wait, and a group of two waits follows and times out. |
| `native-3.73.0-condition-group-signal-after-timeout-export.json` | `a84ff4efc517719b785ba63931e94e764eaf8a70c164eeeb18fc3ae500f61bf7` | The same, with the signal after both timeouts. |
| `native-3.73.0-condition-group-signals-around-timeout-export.json` | `50b0a77975ee7cc2106a985a8b57340b3c32f82d903284a26f3ab59f21fc47a6` | The same, with one signal before the timeouts and one after them. |
| `native-3.73.0-condition-group-cancelled-export.json` | `3f29cafb93b4799ae218d141964865a93806da7119f8aec98e09003d89341e7d` | The run is cancelled while a group waits for its timer. The other member is a condition that already holds, so the group recorded one operation. |

## A step after a scope's cancellation

`native-3.75.0-go-step-after-scope-delivery-export.json` (SHA-256
`47fa0edfb81172ea4347ba76f5aa008789fc31d9df17a7141cbca6e62b19b5bb`) is an
unmodified history export of a run by Go v1.21.5, from a build of the Server
3.75.0 release. The run's cancellation is requested while an activity runs in a
cancellation scope, and the activity completes before the scope's cancellation
is delivered. `cancelled_scope_test.go` replays it with workflows that start
another step in the scope.

## A race that is decided when it begins

These are unmodified history exports of runs on Native 3.75.0. Each workflow
runs an activity, two races with the same members, another activity and a timer.
The signal arrives with the start. `decided_selection_test.go` defines the
workflows and replays the exports.

| File | SHA-256 | History |
| --- | --- | --- |
| `native-3.75.0-go-decided-race-signals-export.json` | `4506473c2c4a4ca25644ff22409e614316d13d14ffa6a2a561349021a223f047` | The signal decides the first race against a child. The second race starts both members, and the child wins. |
| `native-3.75.0-go-decided-race-then-step-export.json` | `cc3e8b5ebc1bb91b7f70692ce75953968190c009a637b39997a64d6336cb33d6` | A condition decides one race against a timer, and an activity follows. The Server records nothing of the race. |
| `native-3.75.0-go-v1.23.0-race-signals-export.json` | `c9b554a6602c4bc6b6b4ea4950fd1909974b54c1d8fc7cd6a6a07e1e96d3874d` | A run by Go v1.23.0, which started the first race although the signal was there. |

## Runs that go on after an upgrade

`shared-changed-options.json` is a copy of the case in `conformance/continued-runs` of
durable-workflow/.github, whose README describes it. `shared_continued_runs_test.go` replays it.

## Signals around a cancellation and a race

These are unmodified history exports of runs on a build of Server 3.77.0 before its release.
`message_delivery_test.go` defines the workflows and replays the exports.

| File | SHA-256 | History |
| --- | --- | --- |
| `native-3.77.0-cancelled-wait-export.json` | `b701eebdbb49a818f2efc719aea5d5172c06fe69d14225fa0dcdf10cc77372fa` | The run is cancelled while it waits for a signal. The signal arrives after the cancellation was delivered and before the cleanup opens its scope. |
| `native-3.77.0-cancelled-wait-taken-export.json` | `c0144a7ea150589b8245adc4bdd59ba0481266dce140ab060b5323991685dd8e` | The Server applies the signal to the wait, and then the cancellation is delivered there. The cleanup reads the signal. |
| `native-3.77.0-decided-race-export.json` | `cce8fdc68e7f1d0da8828d57498255fddc626ca0f71fa603d7beb1d0849981ce` | An activity wins a race against a timer. The run is cancelled before the workflow goes on. |
| `native-3.77.0-lost-wait-export.json` | `797ef281674507cb1d091fce8beb56db11c88eea1032d21168cdf1dc8bdb46e1` | One signal decides a race of two. The next one names the wait that lost, and the third one names the wait that is open. |

## Cancelling a race's losers in a handler

This is an unmodified history export of a run on Server 3.81.0. `cancel_in_handler_test.go`
defines the workflow and replays the export.

| File | SHA-256 | History |
| --- | --- | --- |
| `native-3.81.0-cancel-losers-in-handlers-export.json` | `01b371f76e17c0d3b48a1e55faaad6100cd8b3b30f30b2b636b8bb0823fd1fe5` | An update handler and a signal handler call `CancelLosers`, which returns an error. Then the workflow function calls it, and the open activity is cancelled. |
