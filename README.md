# Durable Workflow Go SDK

[![Quality Gate](https://sonarcloud.io/api/project_badges/measure?project=durable-workflow_sdk-go&metric=alert_status)](https://sonarcloud.io/summary/new_code?id=durable-workflow_sdk-go)
[![CI](https://github.com/durable-workflow/sdk-go/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/durable-workflow/sdk-go/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

The Go SDK for [Durable Workflow](https://durable-workflow.com/). The module
path is `go.durable-workflow.com/sdk`. From v1.0.0 the API follows semantic
versioning: within v1, exported identifiers keep their meaning, and only
identifiers documented as `Experimental:` can change in a minor release. See
[API conventions](#api-conventions) and [Upgrading to v1](docs/upgrading-to-v1.md).

Every release passes cross-release replay against its predecessor in both
directions, the shared decode-recovery matrix and the installed worker
lifecycle matrix. [v1.0.0 plan and qualification](https://github.com/durable-workflow/sdk-go/issues/245)

## Run your first workflow

You need Docker, and Go 1.26 or later.

Start a Server on your machine. Clients and workers identify themselves with its
token, here `dev-token`.

```sh
docker run -d --name durable-workflow-server -p 127.0.0.1:8080:8080 \
  -e DW_AUTH_TOKEN=dev-token -e DW_WATERLINE_ENABLED=true \
  -e DW_WATERLINE_COOKIE_SECURE=false durableworkflow/server:3
until curl -sf http://localhost:8080/api/ready > /dev/null; do sleep 1; done
```

Create a project.

```sh
mkdir hello-workflow && cd hello-workflow
go mod init hello-workflow
go get go.durable-workflow.com/sdk@latest
```

Save this program as `main.go`. It is a worker, which runs your workflow and its
activity, and a client, which starts a run and waits for the result.

```go
package main

import (
	"cmp"
	"context"
	"crypto/rand"
	"fmt"
	"log"
	"os"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/client"
	"go.durable-workflow.com/sdk/worker"
	"go.durable-workflow.com/sdk/workflow"
)

const taskQueue = "hello"

// person is the input of the workflow and of its activity. Inputs are structs, so
// that you can add fields later.
type person struct {
	Name string
}

// The workflow and the activity have names, and Go types for input and result.
var (
	hello = dw.Workflow[person, string]("hello.workflow")
	greet = dw.Activity[person, string]("hello.greet")
)

// An activity does the work that can fail: it calls APIs, databases and so on.
func greetActivity(_ context.Context, in person) (string, error) {
	return "Hello, " + in.Name + "!", nil
}

// A workflow calls activities. The Server records every result, so a restarted
// worker goes on where the workflow was.
func helloWorkflow(ctx workflow.Context, in person) (string, error) {
	return workflow.CallActivity(ctx, greet, in)
}

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	server := cmp.Or(os.Getenv("DURABLE_WORKFLOW_SERVER_URL"), "http://localhost:8080")
	token := cmp.Or(os.Getenv("DURABLE_WORKFLOW_AUTH_TOKEN"), "dev-token")

	var registry worker.Registry
	if err := worker.RegisterWorkflow(&registry, hello, helloWorkflow); err != nil {
		return err
	}
	if err := worker.RegisterActivity(&registry, greet, greetActivity); err != nil {
		return err
	}
	// Give every worker process an ID of its own.
	w := worker.New(&registry, worker.Config{
		Endpoint: server, Token: token, TaskQueue: taskQueue, WorkerID: "hello-" + rand.Text(),
	})
	go func() {
		if err := w.Run(ctx); err != nil && ctx.Err() == nil {
			log.Print(err)
			cancel()
		}
	}()
	defer func() { _ = w.Stop(context.Background()) }()

	c, err := client.New(client.Config{Endpoint: server, Token: token})
	if err != nil {
		return err
	}
	run, err := client.Start(ctx, c, hello, client.StartOptions{
		WorkflowID: "hello-" + rand.Text(), TaskQueue: taskQueue,
	}, person{Name: "Durable Workflow"})
	if err != nil {
		return err
	}
	log.Printf("started workflow %s", run.WorkflowID)
	result, err := run.Result(ctx)
	if err != nil {
		return err
	}
	fmt.Println(result)
	return nil
}
```

Run it.

```sh
go run .
```

The worker logs that it started, and the last line is the result:

```text
Hello, Durable Workflow!
```

Each start is a new run, so you can run the program as often as you like. Open
<http://localhost:8080/waterline> to see your runs and their history.
`docker rm -f durable-workflow-server` removes the Server and its data.

**Next:** [retry a failing activity, wait for a signal and call other
workflows](https://durable-workflow.com/docs/polyglot/go/). For production, use a
[Server with its own database and tokens](https://durable-workflow.com/docs/polyglot/server/).
[`examples/fullworkflow`](examples/fullworkflow/README.md) shows a timer, a query,
an update and a signal in one workflow.

## A worker that runs for good

A worker in a process of its own runs until it is asked to stop. This one ends on
SIGTERM, which `docker stop`, systemd and Kubernetes send, and on Ctrl+C. It takes
no new tasks and finishes the running ones, for up to `Config.ShutdownTimeout` (20
seconds by default). Without `signal.NotifyContext`, the process ends at once and
a running activity is lost. If the Server doesn't take the result of a finished
activity in time, `Run` returns an error that names the activity.

```go
ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
defer stop()
if err := w.Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
	return err
}
return nil
```

## Documentation

- [Go SDK site and API reference](https://go.durable-workflow.com/)
- [Durable Workflow documentation](https://durable-workflow.com/docs/introduction/)
- [Capability matrix](https://durable-workflow.com/docs/capabilities/)
- [Compatibility guide](https://durable-workflow.com/docs/compatibility/)

### Retry a keyed signal or update

Use `client.PrepareSignal` or `client.PrepareUpdate` to encode the request once.
Persist the prepared value as JSON before calling its `Submit` method. After an
uncertain outcome, unmarshal it into the same prepared type and call `Submit`
with an authenticated client for the original Server and namespace. The saved
value includes the original request key and input. The client supplies its
current authentication on each submission.

If the namespace has external payload storage enabled, call `Offload` on the
prepared value before its first submission. Save the returned value and use it
for every retry. It keeps the request key and records the verified reference to
the original encoded input.

### Workflow and run IDs

Workflow code reads the IDs of the run it executes with `ctx.WorkflowID()`
and `ctx.RunID()`, and query and update handlers read them from their
`workflow.ReadOnlyContext` the same way. The IDs come from the Server's task
for the run, so every replay sees the same values. A continue-as-new
successor keeps the workflow ID and has a new run ID. Activity code reads
the workflow and run that scheduled it from `worker.ActivityInfoFromContext`:

```go
info, _ := worker.ActivityInfoFromContext(ctx)
key := info.WorkflowID + "/" + info.ExecutionID // stable across retries
```

### Start options

`client.StartOptions` also carries the Server's start policies and metadata.
Each is sent only when set:

```go
handle, err := client.Start(ctx, c, orderFlow, client.StartOptions{
	WorkflowID:       "order-42",
	TaskQueue:        "orders",
	DuplicatePolicy:  client.DuplicatePolicyUseExisting,
	ExecutionTimeout: 24 * time.Hour,
	RunTimeout:       time.Hour,
	Memo:             map[string]any{"customer": "acme"},
	SearchAttributes: map[string]any{"Region": "eu"},
}, Order{ID: "42"})
```

By default a start whose workflow ID already has a run is refused with
`instance_already_started`. `client.DuplicatePolicyUseExisting` returns the
open run instead, so a retried start joins the run it already started;
`handle.StartOutcome` is then `returned_existing_active`. A closed run is
refused under either policy. The Server enforces the timeouts, which are
whole seconds: `ExecutionTimeout` covers every run of the workflow,
including continue-as-new successors, and `RunTimeout` covers this run.
The memo is stored with the run, and the search attributes are indexed for
visibility queries. `client.SignalWithStart` takes the same options for the
run it starts.

### Timeout cleanup

`StartOptions.TimeoutCleanup` reserves time before the hard timeout for the
workflow to clean up:

```go
handle, err := client.Start(ctx, c, process, client.StartOptions{
	WorkflowID: "order-42", TaskQueue: "orders",
	RunTimeout: time.Hour, TimeoutCleanup: 5 * time.Minute,
}, Order{ID: "42"})
```

When the earlier of the two timeouts is that close, the Server asks the
workflow to cancel cooperatively. Its wait returns a
`*workflow.CancellationError` whose `Cause` is `workflow.CancellationTimeout`
and whose `CleanupDeadline` is the hard timeout:

```go
err := workflow.Sleep(ctx, 24*time.Hour)
var cancelled *workflow.CancellationError
if errors.As(err, &cancelled) && cancelled.Cause == workflow.CancellationTimeout {
	_, _ = workflow.CallActivity(ctx, releaseHold, order)
	return "", err
}
```

The run closes timed out once the workflow returns, or at the hard timeout
if cleanup is still running, and `WorkflowTimedOut` records whether cleanup
completed, failed or expired. Returning the cancellation or a result
completes cleanup, and any other error fails it. The allowance is whole
seconds from 1 to 86400. It must be shorter than each timeout that is set,
and the Server needs an execution or run timeout to reserve it from. Start
refuses it with `timeout_cleanup_unavailable` unless the Server advertises
`timeout_cleanup`. The Server refuses it with `timeout_cleanup_not_supported`
unless a live worker on the task queue declares `timeout_cleanup`, which Go
workers that negotiate cooperative workflow cancellation do, as the PHP,
Python and Rust workers do. `worker.ReplayExport` replays a run that timed
out. When the workflow closed it during cleanup, replay also compares the
outcome; otherwise it replays the history before the Server's close.

### Signal-with-start

`client.SignalWithStart` starts a workflow, or reuses its open run, and admits
one signal on that run in a single Server transaction. Use it in place of
`Start` followed by `Signal` when the signal must not be lost to a run that
closes in between:

```go
handle, receipt, err := client.SignalWithStart(ctx, c, inbox,
	client.SignalWithStartOptions{
		StartOptions: client.StartOptions{WorkflowID: "customer-42", TaskQueue: "inbox"},
	},
	Customer{ID: "42"}, noteSignal, Note{Text: "hello"})
```

`receipt.StartOutcome` reports `started_new` or `returned_existing_active`.
`OpenRunPolicy: client.OpenRunFail` refuses an open run with
`instance_already_started`. A closed run is refused with `run_not_active`
unless `ClosedRunPolicy` is `client.ClosedRunStartNew`. A `RequestID` makes
retries safe: the Server returns the original receipt with `Retained` set.
It needs Native 3.56.0 or later, which advertises the `signal_with_start`
capability.

### List workflows

`client.ListWorkflows` reads one page of the namespace's runs, newest first.
Filter by `WorkflowType`, by `Status` (`client.StatusBucketRunning`,
`StatusBucketCompleted` or `StatusBucketFailed`) or with a visibility `Query`,
and choose a `PageSize` from 1 to 200 (50 by default). Pass the page's
`NextPageToken` back in `ListOptions` to read the next page, or range over
`Workflows` to follow every page:

```go
for summary, err := range sdk.Workflows(ctx, client.ListOptions{Status: client.StatusBucketRunning}) {
	if err != nil {
		return err
	}
	handle, err := client.SelectRun[string](sdk, summary.WorkflowID, summary.RunID)
	// ...
}
```

`client.ListRuns` and `Runs` list the runs of one workflow, including the
runs it continued as new, oldest first or with `NewestFirst`.

Native Server 3.56.0 refuses a whole list page with a `*client.Error` whose
`Code` is `unqualified_build_visibility` (HTTP 409) when the page would
contain a run pinned to a worker build, which happens once a worker registers
with `worker.Config.BuildID`
([server#1791](https://github.com/durable-workflow/server/issues/1791)).
`ListRuns` still lists such runs and reports their `BuildID`.

### Read run history and discover Server capabilities

`handle.History` reads one page of the selected run's durable history
(`GET /api/workflows/{workflowID}/runs/{runID}/history`) and
`handle.HistoryEvents` iterates across every page:

```go
for event, err := range handle.HistoryEvents(ctx, client.HistoryOptions{PageSize: 100}) {
	if err != nil {
		return err
	}
	fmt.Println(event.Sequence, event.EventType)
}
```

The iteration ends at the last event recorded so far, also while the run is
open. For a failed, retried or timed out activity attempt, `event.FailureType`
names the failure. `event.Payload` is the raw recorded JSON, and the workflow
and activity values in it stay encoded. A run whose history retention pruned
has no events, and `handle.History` reports `Complete` false for it.

`c.ClusterInfo` reads the Server's discovery document (`GET /api/cluster/info`):
its version, its protocol versions, whether the client's namespace exists, and
its capabilities. Some capabilities are booleans and others are objects or
lists, so `info.Capabilities` keeps each one as raw JSON.
`info.HasCapability("targeted_workflow_retry_repair")` tests one by name.
Together with [`handle.Repair`](#repair-a-run) these let a tool discover the
Server, diagnose a run and repair it.

### Administer namespaces

A client with an admin credential creates, changes and deletes namespaces,
whichever namespace it runs in itself:

```go
billing, err := sdk.CreateNamespace(ctx, "billing", client.CreateNamespaceOptions{
	Description:           "Invoices and refunds",
	RetentionDays:         14,
	MaxWorkflowRunTimeout: 24 * time.Hour,
})
if err != nil {
	return err
}
fmt.Println(billing.Name, billing.RetentionDays)
```

- `ListNamespaces` and `DescribeNamespace` read the configuration.
- `UpdateNamespace` changes only the settings you name. A pointer to a zero
  duration restores the Server's default activity timeout or clears a maximum.
- `SetNamespaceExternalStorage` replaces the namespace's
  [external payload storage](#large-payloads) policy.
- `DeleteNamespace` deletes the namespace with every workflow, history and
  stored payload in it, and returns the counts. It can't be undone.

The Server's refusals are `*client.Error` values, such as
`namespace_already_exists` (409), `namespace_not_found` (404) and
`invalid_namespace_definition` (422). Each method sends one request and doesn't
retry it.

### Redrive a failed run

`handle.Redrive` continues a failed run in a new run of the same workflow. The
new run reuses the failed run's completed activity results, timers, side
effects and version markers, then runs the failed activity again:

```go
next, receipt, err := handle.Redrive(ctx, client.RedriveOptions{RequestID: "after-fix-42"})
if err != nil {
	return err
}
result, err := next.Result(ctx) // receipt.ResumeStepSequence is the step that runs again
```

The Server redrives a run that failed because the workflow returned an
activity failure, alone or wrapped. It compares workflow definitions by
revision, so register the workflow with
`worker.WorkflowRegistrationOptions.Revision` and keep that revision on the
queue's workers. Otherwise the refusal's `Code` is
`workflow_definition_unavailable_or_changed`. Redriving a run again returns
its existing successor. A run that didn't fail is refused with
`run_not_failed`. A run that applied a signal or update, or completed a child
workflow, before it failed is refused with
`service_redrive_history_not_qualified`. Runs that failed on a worker before
this release record no failed step, so they are refused with
`unrecorded_failure_boundary`.

### Schedules

`sdk.CreateSchedule` creates a schedule that starts a workflow at every cron
or interval time in `Spec`. A `ScheduleAction` names the workflow, its task
queue and its input; build one with `client.ScheduleWorkflow` for a typed
reference, or `client.ScheduleNamedWorkflow` for a workflow defined elsewhere:

```go
action, err := client.ScheduleWorkflow(nightlyReport, "reports", ReportInput{Region: "eu"})
if err != nil {
	return err
}
schedule, err := sdk.CreateSchedule(ctx, client.ScheduleOptions{
	ID:            "nightly-report",
	Spec:          client.ScheduleSpec{CronExpressions: []string{"0 3 * * *"}, Timezone: "Europe/Budapest"},
	Action:        action,
	OverlapPolicy: client.ScheduleOverlapSkip,
})
```

`sdk.Schedule(id)` binds an existing schedule without a request. A handle
can `Describe`, `Update`, `Pause`, `Resume`, `Trigger` a fire now,
`Backfill` the fires of a past time range, `Delete`, and page its audit
`History`, which outlives the schedule. `sdk.ListSchedules` pages the
namespace's schedules, filtered by status, workflow type or a visibility
query. Intervals, jitter and timeouts are whole seconds. Inside a run that a
schedule started, `workflow.ScheduleOriginOf(ctx)` returns the schedule ID,
occurrence time and trigger number of the fire.

### Changing a running workflow

Open runs replay your workflow code, so a changed step needs `workflow.Patched`:

```go
if workflow.Patched(ctx, "pause-before-approval") {
	// The new code, for runs that get here after the change.
	if err := workflow.Sleep(ctx, time.Hour); err != nil {
		return "", err
	}
}
```

A run that reaches the call for the first time records a marker and gets true. A
run that had already passed the place gets false and keeps the old code. Once no
open run needs the old code, replace the call with `workflow.DeprecatePatch`.

An ID in the worker's `SupportedPatchIDs` is a staged change: `Patched` returns
false until the Server activates it.

### Ranged versions

`workflow.GetVersion` selects one of several versions of a change point,
where `workflow.Patched` chooses between two:

```go
version, err := workflow.GetVersion(ctx, "pricing", workflow.DefaultVersion, 2)
switch version {
case workflow.DefaultVersion:
	// The run reached this point before the change.
case 1:
	// The first revision.
default:
	// The current revision.
}
```

A run that reaches the change point for the first time records the maximum
in a `record_version_marker` command and keeps it. Replay returns the
recorded version, and a run that passed the point before the marker existed
gets `workflow.DefaultVersion`. GetVersion shares `Patched`'s replay rules,
and a change ID belongs to one of them. Raise the minimum once no open run
needs the old branch; `sdk.WorkflowVersionUsage` below reports which runs
still do. A recorded version outside the range fails replay with
`version_marker_incompatible_range`, and a marker with another change ID with
`version_change_id_mismatch`. The PHP, Python, Rust and TypeScript SDKs
record the same marker.

### Version usage

`sdk.WorkflowVersionUsage` reports which open runs of a workflow type still
recorded a version of one change point below a proposed minimum. Use it to
decide when you can remove an old branch:

```go
page, err := sdk.WorkflowVersionUsage(ctx, client.VersionUsageOptions{
	WorkflowType: "orders.approval", ChangeID: "pricing", MinVersion: 1,
})
// page.Counts.Legacy and page.Counts.Unknown runs may still need the old branch.
```

Each run is `legacy` (below the minimum), `current`, or `unknown` with an
`UnknownReason` (`marker_absent`, `history_unavailable` or `history_invalid`).
Treat an unknown run as one that may still need the old branch. The report is
a live read, paged with `NextPageToken`, and it needs a Server that advertises
`workflow_version_usage` (Native 3.12.0 and later) and an operator or admin
token.

### Update the memo and search attributes

Workflow code changes its run's memo and search attributes as it goes, and
`handle.Describe` reads them back:

```go
err := workflow.UpsertMemo(ctx, map[string]any{"stage": "shipped", "draft": nil})
err = workflow.UpsertSearchAttributes(ctx,
	workflow.SearchAttributeKeyword("Stage", "shipped"),
	workflow.SearchAttributeDatetime("ShippedAt", shippedAt),
	workflow.RemoveSearchAttribute("Attempts"),
)

description, err := handle.Describe(ctx)
memo, attributes := description.Memo(), description.SearchAttributes()
```

Each upsert merges into what the run already has: a `nil` memo value and
`workflow.RemoveSearchAttribute` remove a key. A search attribute names its
type with its constructor, one of string, keyword, keyword list, int, float,
bool and datetime. The Server trims strings and treats an empty string as a
removal. Keys are 1 to 64 letters, digits, `_`, `.`, `:` or `-`, not an
integer. A memo upsert takes up to 100 keys, with values of at most
10,240 bytes and 65,536 bytes in all.

An upsert doesn't wait: it joins the workflow task's completion and is
recorded as `MemoUpserted` or `SearchAttributesUpserted`. Replay compares
each upsert with the recorded one. A different memo fails with
`memo_update_mismatch`, a different search attribute value or type with
`search_attribute_value_mismatch` or `search_attribute_type_mismatch`, and a
missing or extra upsert with `recorded_command_mismatch`. Each of these
blocks replay until the run is repaired.

The worker registers `memo_upserts` and `typed_search_attributes` where the
Server advertises `workflow_memo_updates` and `typed_search_attributes`
(Native 3.71.0), and the Server routes a run with these events only to such
workers. Without them an upsert fails the workflow task. The PHP, Python,
Rust and TypeScript SDKs record the same commands.

### Continue as another workflow

`workflow.ContinueAsNewWithOptions` closes the run and starts its successor
with another workflow type, on another task queue, or on the queue's
promoted build:

```go
return "", workflow.ContinueAsNewWithOptions(ctx, workflow.ContinueAsNewOptions{
	WorkflowType: "orders.archive",
	TaskQueue:    "archive",
	TargetBuild:  workflow.ContinueAsNewTargetBuildPromoted,
}, ArchiveInput{OrderID: in.OrderID})
```

Empty fields keep the current run's type and queue, and the Server keeps the
current build unless `TargetBuild` names one. The successor keeps the
workflow ID and memo. A target build needs Native's
`continue_as_new_target_build` acknowledgement, which the worker asks for at
registration, and the worker sends that completion at protocol 1.21. Without
it, the workflow task fails before anything is sent. When the queue has no
promoted build, Native refuses the completion with
`promoted_build_unavailable`; the worker fails the task with that reason and
Native offers it again. `worker.ReplayContinuation` compares the type, queue
and build resolution with the recorded successor. The PHP, Python and Rust
SDKs take the same options, and TypeScript takes the type and queue.

### Continue when the history grows

`workflow.GetHistoryBudget` reads the Server's history budget for the run,
so a long-lived loop can continue as new when the Server recommends it:

```go
for {
	budget, err := workflow.GetHistoryBudget(ctx)
	if err != nil {
		return "", err
	}
	if budget.ContinueAsNewRecommended {
		return "", workflow.ContinueAsNew(ctx, state)
	}
	if err := workflow.Sleep(ctx, time.Minute); err != nil {
		return "", err
	}
}
```

The reading holds the event count, size and fan-out of the history when the
workflow task began, its `Pressure` (`ok`, `approaching` or
`continue_as_new_recommended`) and the measures behind it. Each call records
the reading as a side effect, and replay returns the recorded value, so the
loop continues at the same point. A recorded side effect that is not a
reading fails replay with `history_budget_record_mismatch`. The Server
recommends continuing at 10,000 events, 5 MiB or a fan-out of 200 unless
its operator changed the thresholds. The PHP SDK records the same reading.

### Update input and replay failures

Register an optional admission check with `worker.RegisterUpdateValidator`
using the same typed reference as `worker.RegisterUpdate`. The validator
receives a `workflow.ReadOnlyContext` with the replayed clock and workflow
values. Returning an error refuses the request before the update handler runs.
The client then returns a `*client.UpdateRejectedError` with the rejected
update's `UpdateID`, the `Reason` and the validator's `Message`. The same type
reports updates the Server rejects as `unknown_update`, `run_not_active` or
`invalid_update_arguments`.

If the worker cannot decode the arguments of a newly claimed update or bind
them to the handler's input type, it fails the update before calling the
handler. The worker reports `update_argument_decode_failed` with a fixed
message and the run continues. The client exposes failure information through
`*client.UpdateFailedError`, including `FailureID` and `FailureMessage`.

On Native Server 3.35.0 the caller receives a failure ID and message. The
exception type appears in the unprotected `UpdateCompleted` history event
only. With payload protection, Native records `ProtectedUpdateFailed` and
returns “Protected update execution failed.” [Server #1508](https://github.com/durable-workflow/server/issues/1508)
tracks preserving the fixed code for protected failures.

When replay cannot decode or bind a committed update, the worker faults the
workflow task with `payload_type_mismatch` and the recorded history sequence.
A missing handler produces `update_handler_unavailable`. A compatible worker
can resume the same run in either case. During replay of a recorded success,
a handler error or panic, a result encoding failure or a changed result
produces `recorded_command_detail_mismatch`, which blocks replay and requires
repair.

[Prototype qualification on Native 3.33.2](https://github.com/durable-workflow/sdk-go/pull/44#issuecomment-7372306827)
· [Shared recovery fixture](https://github.com/durable-workflow/.github/blob/afec7cb95c7221f576f566da006c22a60ac82bdb/conformance/payloads/update-argument-decode-recovery-v1.json)

### Signals that arrive between waits

The Server delivers a declared signal as soon as it arrives, even while the
workflow waits on an activity, timer or child. Go keeps such a signal until
the workflow's next `workflow.AwaitCondition`, which runs its handler before
first checking the predicate, or the next `workflow.AwaitSignal` for its name,
which returns it at once. Both take signals in arrival order. Earlier releases
failed the delivering workflow task, and v1.3.0 could also fail a condition
wait's task forever when an update applied inside the wait came between the
signal's receipt and its delivery
([#306](https://github.com/durable-workflow/sdk-go/issues/306)). Older
workers can't replay a history with such a delivery, so finish a rolling
upgrade before rolling back.

### Offline condition replay

The offline replayer uses the recorded task-start resolution time after a
condition succeeds. The signal handler and a predicate that remains false
see the previous workflow clock. A signal or update satisfaction without a
resolution timestamp retains the previous clock.

When replaying a history produced by another SDK with an equivalent Go
workflow, supply an `interop.ConditionBinding` in
`ReplayOptions.ConditionBindings`, passed to `ReplayExportWithOptions`, for
each foreign predicate identity. Match
the workflow type, condition key, authored Go revision, and zero-based call
ordinal to the recorded fingerprint and occurrence ID. Confirm that the two
predicates are equivalent before binding them. Bindings apply only to offline
replay. The experimental [`worker/interop`](worker/interop) package also has
`ReplayActivity`, `ReplayChildWorkflow` and `RecordedVersion` for workflows
that replay another SDK's positional calls and version markers.

## Goals

These rules guide the SDK. The [v0 qualification plan](https://github.com/durable-workflow/sdk-go/issues/1)
records the original qualification evidence, and the
[v1.0.0 plan](https://github.com/durable-workflow/sdk-go/issues/245) records
the API freeze and the v1 release gates.

**Names and types are the contract.**

- Every workflow, activity, signal, query and update is bound to an explicit
  wire name through a typed reference, `Ref[In, Out]`, with one input struct
  and one result.
- A per-worker registry accepts closures and instantiated generic functions
  through named references. It requires a struct input, a non-nil handler and
  UTF-8 wire names and aliases of 1 to 255 bytes. It reports both registration
  sites for a duplicate name or alias collision before polling.
- Names are never derived from Go function symbols, and definition identity is
  never a binary hash.

**Determinism is the SDK's own job, and fixtures prove it.**

- Every workflow task replays the run's whole history from the start. The
  optional sticky cache only saves fetching the earlier events again. The
  SDK owns the start and teardown of each task's goroutines, and tests run
  under `-race` with leak checks.
- Every runtime ordering is specified and fixture-tested.
- Runtime behaviour changes are recorded in history and gated across releases.
- `Patched` and `DeprecatePatch` handle code changes. The live worker and the
  offline replayer share one matcher and one registry.
- Payload decode failures, replay drift and workflow panics are recoverable
  task failures. A fixed worker can resume the run.
- An error returned from a workflow fails the run. An `ApplicationError`
  anywhere in the wrap chain supplies the failure's type, message, retry
  decision and Avro details. Any other error fails the run with type
  `GoWorkflowFailure` and its error text. `RunOneWorkflow` also returns the
  original Go error. See [Upgrading to v1](docs/upgrading-to-v1.md).

**Go-native and light.**

- The core package imports only the Go standard library and a hand-written
  Avro `Value` codec. CI enforces this dependency budget with `go list -deps`.
- A `client` package never imports worker code.
- APIs use `context`, `errors.As` targets, `log/slog`, and `Run(ctx)` and
  `Stop(ctx)`, which return once the worker has drained.
- Errors cross process boundaries as data: type, message, non-retryable flag
  and details. Go errors retain a local cause. Non-retryable is honoured
  anywhere in a wrap chain.
- Concrete client and handle types. Interfaces exist only for extension points.
- Testing helpers, the [workflow vet analyzer](analyzer), and OpenTelemetry live
  in separate modules.
- No protobuf, gRPC or MD5.
- Tests run on the worker's own engine and against `dw server:start-dev`, not
  on a separate simulator.

## Payloads

Workflow payloads use the shared Durable Workflow Avro `Value` schema with
single-object framing, the same wire format as the PHP, Python, Rust and
TypeScript SDKs.
The Go codec in the `avro` package is hand-written, matches the shared golden
vectors and malformed frames byte for byte, and maps Go values to and from the
eight schema branches. See the [mapping design note](docs/design/avro-value-mapping.md).

### Decode limits

Every binary Avro payload the SDK decodes is bounded, so a small hostile frame
can't expand into millions of allocations. The defaults are the same in every
Durable Workflow SDK:

| Limit | Default | Refusal |
| --- | --- | --- |
| Decoded values per payload | 1,048,576 (`avro.DefaultMaxValues`) | `avro_value_limit_exceeded` |
| Array and map nesting | 1,024 levels (`avro.MaxDepth`) | `invalid_payload_framing` |
| Array or map block count | no more than the bytes left in the frame | `avro_block_count_exceeds_input` |

Each `Value` counts once toward the value limit (the top-level value, every
array item and every map value), and so does each map key. The count belongs
to one decode call. A block count larger than the remaining input is refused
before anything is allocated, because every item takes at least one byte.
Refusals are `*avro.Error` values with the codes above, so
`errors.Is(err, &avro.Error{Code: avro.CodeValueLimitExceeded})` detects one.
A protected payload whose opened plaintext is over a limit reports
`payload.ErrPlaintextInvalid`, like any other invalid plaintext.

Set the limits for one decode with `avro.DecodeOptions`, or for everything a
client, worker or offline replay decodes with the payload codec:

```go
limits := avro.DecodeOptions{MaxValues: 4 << 20, MaxDepth: 64}
value, err := limits.DecodeBlob(blob)

codec := payload.Codec{DecodeOptions: limits}
c, err := client.New(client.Config{Endpoint: endpoint, Token: token, PayloadCodec: codec})
w := worker.New(&registry, worker.Config{Endpoint: endpoint, Token: token, TaskQueue: "orders", PayloadCodec: codec})
err = worker.ReplayExportWithOptions(ctx, &registry, export, worker.ReplayOptions{PayloadCodec: codec})
```

A zero field keeps its default. `MaxDepth` can only lower the nesting limit:
64 matches the Server's Avro JSON bound, and anything above 1,024 stays
1,024, the deepest value the encoder writes. Lowering either limit also
refuses payloads already recorded in histories, so check what your workflows
have stored first. A saved `PreparedSignal` or `PreparedUpdate` checks its
inline input against the defaults when it is read back, because no client is
known yet.

### Large payloads

Native Server stores large payloads outside history when the namespace has
external payload storage. The client and the worker opt in to storing large
inputs and results there automatically
([#287](https://github.com/durable-workflow/sdk-go/issues/287)):

```go
c, err := client.New(client.Config{Endpoint: endpoint, Token: token, OffloadLargePayloads: true})
w := worker.New(&registry, worker.Config{Endpoint: endpoint, Token: token, TaskQueue: "orders", OffloadLargePayloads: true})
```

With `client.Config{OffloadLargePayloads: true}`, the inputs of `Start`,
`StartNamed`, `Signal`, `SignalWithRequestID`, `SignalWithStart`, `Query` and
updates, including `PreparedSignal.Submit` and `PreparedUpdate.Submit`, follow
the namespace policy in `GET /api/cluster/info`. The rules are the same as in
the PHP, Python and Rust clients:

- An encoded input larger than `threshold_bytes` is uploaded to the Server
  and sent as a reference. The size is the encoded blob, after any
  `PayloadCodec` protection. An input exactly at the threshold stays inline.
- While the request body is still larger than `limits.max_payload_bytes`,
  the largest remaining input is uploaded too.
- Nothing is sent, and the call returns a `*client.Error`, when an input is
  larger than the storage maximum (`external_payload_oversized`), when the
  body can't fit (`payload_too_large`), or when an input must be stored but
  the namespace's storage isn't available (`external_payload_unavailable`).
  The client never falls back to inline. When storage isn't configured at
  all, a body that fits is sent inline.

The client reads the policy at most once a minute. Keep the setting the same
across retries of one keyed command. `Result`, update results and `Query`
results read a reference whichever way the option is set.

With `worker.Config{OffloadLargePayloads: true}`, an activity result or a
workflow result is stored by reference when it is larger than
`threshold_bytes`, or when its request would exceed the payload limit. The
worker reads the policy at registration. On a Server that reports Native
3.58.0 or later, update and side-effect results are stored the same way
([server#1805](https://github.com/durable-workflow/server/pull/1805)). Older
servers accept an unprotected reference there only for a protected frame
([server#1802](https://github.com/durable-workflow/server/issues/1802)), so
those results stay inline. Command arguments and query results stay inline.
Protected results are offloaded as before, without the option.

To replay a history that holds references offline, pass the stored bytes in
`worker.ReplayOptions.ExternalPayloads`.

### Avro JSON payloads

Binary Avro stays the default. `client.Config{AvroJSON: true}` lets the client
send a payload as Avro JSON, `{"codec":"avro-json","value":…}`, and
`worker.Config{AvroJSON: true}` does the same for the worker's writes and
reads. Native Server admits Avro JSON route by route from 3.53.0 on
([server#1598](https://github.com/durable-workflow/server/issues/1598)). The
SDK sends it only where `GET /api/cluster/info` advertises the route's Server
switch:

| Writer and member | Discovery member | Native Server |
| --- | --- | --- |
| Client: `SignalWithRequestID` and `PreparedSignal` input | `avro_json_selected_run_signal_input_v1` | 3.54.0 |
| Client: `SignalWithStart` signal input | `avro_json_signal_with_start_input_v1` | 3.54.0 |
| Client: `StartUpdate` and `PreparedUpdate` input | `avro_json_update_input_v1` | 3.56.0 |
| Worker: activity result, failure details, a binary heartbeat details envelope | `avro_json_activity_worker_input_v1` | 3.55.0 |
| Worker: workflow-task completion commands, query result | `avro_json_workflow_worker_input_v1` | 3.55.0 |

Everything else stays binary Avro: start input (including the start input of
`SignalWithStart`), query arguments, unkeyed `Signal` input, external payload
references, and any payload that isn't one plain Value within the Server's
bounds (64 levels, 16,384 values, and the payload byte limit as Avro JSON).
A `PayloadCodec` with a `Protector` turns the option off. Signals and updates
always carry a request key here, so a retry in either encoding returns the
original receipt.

The client and the worker read discovery for this at most once a minute.
They also reuse a discovery read made for another operation. Discovery
describes the instance that answered. If another instance refuses the codec
during a rolling deploy or a rollback (`422 unsupported_payload_codec`), the
SDK resends the same request once as binary, under the same key or lease. The
refusal wrote nothing, so the resend is the first write. That route then stays
binary until the next discovery read. Every other refusal is returned as
before.

A worker that has workflows also asks for Avro JSON workflow-task responses
when the Server advertises
`worker_protocol.server_capabilities.avro_json_workflow_task_responses_v1`
(Native 3.55.0 and later). It registers the flag, keeps it only when the
registration reply confirms it, and then sends its registration token on
polls, history pages and completions. Every Avro JSON payload in an answer is
converted back to canonical binary before the worker reads it, so workflow
code, replay and history checks see binary Avro only. The Server can still
answer any response in binary, which the worker always accepts.

A worker that has activities and negotiated provisional activity delivery (see
[Activity delivery](#activity-delivery)) also asks for Avro JSON activity
arguments: `avro_json_activity_arguments_v2` when the Server advertises it
(Native 3.57.0 and later), or else `avro_json_activity_arguments_v1`. It keeps
the flag only when the registration reply confirms it, and then sends its
registration token on activity polls. The arguments are converted back to the
stored binary frame byte for byte, with each map's members in the order they
arrive, which is the order the workflow wrote. The activity then decodes that
frame into its Go input type, exactly as a binary worker does. Go maps and
`avro.Value` maps have no member order, so the callback sees the same values
in either encoding but never a member order.

Strict JSON-only mode isn't exposed. The SDK always ships a binary codec, so
SDK workers use the negotiated mode with binary fallback. See
[Avro JSON workers](https://durable-workflow.com/docs/polyglot/avro-json-workers/)
for the Server switches, strict workers and rollback order, and the
[Avro JSON design note](docs/design/avro-json-payloads.md) for the route table
and the replay audit.

## Workflow logging

Use `ctx.Logger()` in workflows and their signal and update handlers. It
uses the worker's configured `*slog.Logger`, includes the workflow run and
task identity, and suppresses records from historical replay. Loggers
derived with `With` and `WithGroup` follow the same rule.

Use `worker.ActivityLogger(ctx)` in activity handlers to include the activity
identity. When Native Server has trace context enabled and advertises support
for activity claims, the logger also includes `trace_id` and
`trace_parent_span_id` from the run's start context. Keep handlers fast and
use log levels only for observability.
The SDK logs a debug record with the worker and activity claim
identifiers after the Server acknowledges a failure marked retryable.
Ordinary loggers can repeat messages during a workflow replay. A live task
that is retried before its progress commits can also emit its logs again.

For trace correlation, pass `tracecontext.WithTraceParent(ctx, traceParent)`
to a client operation using the `go.durable-workflow.com/sdk/tracecontext`
package. The client sends a version 00 W3C trace parent only for a supported
operation. Set `DW_OBSERVABILITY_CONTEXT_ENABLED=true` on Native Server.
Native 3.40.0 introduced trace context for starts, signals, and updates.
Native 3.41.0 added cancellation. The PHP carrier profile also accepts
cancellation. A failed discovery leaves the operation available.

Set `worker.Config.StartWorkflowTrace` to opt into Native
workflow claim traces. The callback receives the run's trace parent and the
signal, update, or cancellation link for the current claim, when present.
Return a function to end the trace when the task finishes. Live workflow logs
include the origin's trace and parent span identifiers. Keep the callback short
and use it to report telemetry through the application's tracing library.

### Worker interceptors

Set `worker.Config.Interceptors` to wrap each workflow task and activity
attempt, for example to start spans or record application metrics. The first
interceptor is outermost. Embed `worker.InterceptorBase` and override only the
hooks you need:

```go
type timing struct{ worker.InterceptorBase }

func (timing) ExecuteActivity(ctx context.Context, info worker.ActivityAttemptInfo, next func(context.Context) error) error {
    start := time.Now()
    err := next(ctx)
    slog.InfoContext(ctx, "activity attempt", "activity_type", info.ActivityType,
        "attempt", info.AttemptNumber, "duration", time.Since(start), "failed", err != nil)
    return err
}
```

- `ExecuteWorkflowTask` wraps one workflow task: the replay of committed history
  plus the workflow code it runs. It can't change what the workflow records. If
  it returns an error after `next` succeeded, or returns without calling `next`,
  the worker fails the task: nothing is recorded and the Server retries it.
- `ExecuteActivity` wraps argument decoding and the callback. Pass `next` the
  context it received, or one derived from it, so the attempt keeps its
  deadline, heartbeats and cancellation. An error the interceptor returns fails
  the attempt. Returning nil keeps the callback's own outcome, so an interceptor
  can't hide a failure. A callback panic reaches the interceptor as a
  `GoActivityPanic` error.
- The info values carry identifiers only: namespace, task queue, worker, task,
  run, type and attempt, plus the W3C trace parent when the Server supplied one.
  They never carry arguments, results or headers.

### Resume an activity from its last heartbeat

`worker.RecordActivityHeartbeat` records progress, and a retry attempt reads
the last details an earlier attempt recorded with
`worker.LastActivityHeartbeat`:

```go
func copyFiles(ctx context.Context, job Job) (string, error) {
	start := 0
	checkpoint, err := worker.LastActivityHeartbeat(ctx)
	if err != nil {
		return "", err
	}
	if checkpoint != nil {
		var progress struct{ Copied int }
		if err := json.Unmarshal(checkpoint.Details, &progress); err != nil {
			return "", err
		}
		start = progress.Copied
	}
	for i := start; i < len(job.Files); i++ {
		// copy job.Files[i], then record it
		details, _ := json.Marshal(struct{ Copied int }{i + 1})
		if err := worker.RecordActivityHeartbeat(ctx, worker.ActivityProgress{Details: details}); err != nil {
			return "", err
		}
	}
	return "copied", nil
}
```

It returns nil on a first attempt and on a retry whose earlier attempts
recorded no details; a heartbeat without details doesn't replace the
checkpoint. The worker declares `activity_heartbeat_resume` where the Server
advertises it, and then each retry's claim carries the checkpoint. A claim
with an inconsistent checkpoint is refused before the callback runs.
Elsewhere, such as in a local activity, `LastActivityHeartbeat` returns
`worker.ErrActivityHeartbeatResumeUnavailable`. The PHP, Python and Rust
SDKs read the same checkpoint.

### Activity failure causes

An activity can attach portable causes below the `ApplicationError` it
returns. Chain them with `*durableworkflow.FailureCause`, immediate cause
first:

```go
return "", &dw.ApplicationError{
    Type: "ledger.limit_exceeded", Message: "The ledger limit was exceeded",
    Cause: &dw.FailureCause{
        Type: "ledger.storage_busy", Message: "Storage busy",
        Cause: &dw.FailureCause{Type: "ledger.connection_reset", Message: "Connection reset"},
    },
}
```

The worker sends them as `failure.causes` only when its registration response
advertises the v1 `activity_failure_cause_chain` descriptor, which Native
does while `DW_ACTIVITY_FAILURE_CAUSES_ENABLED` is on. Workers with a payload
protector never send causes. Causes are descriptive: the top-level type,
message, details and retry decision are unchanged, and a retry policy's
`NonRetryableErrorTypes` never match a cause.

The list follows consecutive `*FailureCause` links below the reported, innermost
`ApplicationError`. It stops at the first other link, including an `fmt.Errorf`
wrapper and any error with `Unwrap() []error`, such as one from `errors.Join`:
no branch of a multiple unwrap is followed. It keeps at most the advertised
number of causes and stops at the first cause whose type or message is blank
(by the Server's whitespace set), not valid UTF-8, contains U+0000 or exceeds
its byte limit. It ends before a cause that would push the compact JSON past
the advertised size. Strings are never trimmed or truncated. If the Server
refuses the list with 409 `activity_failure_causes_reader_unavailable` or 422
`invalid_activity_failure_causes`, the worker logs the refusal without cause
text and reports the same failure again without causes.

Workflow workers register `activity_failure_cause_chain_reader`, and workflow
code reads the recorded causes from `ActivityError.Causes`, on live workers and
in offline replay. If the Server refuses a history page with 409
`activity_failure_causes_reader_required`, the worker fails the workflow task
with that reason. Roll out readers first, then turn admission on, then deploy
producers.

### Repair a run

`handle.Repair` asks the Server to recover the selected open run when its
progress depends on a task that is missing, overdue, held by an expired lease
or blocked on replay. The Server returns that task to ready, or creates the
missing one, dispatches it and records `RepairRequested` in the run's
history. Use it after deploying a fixed worker for a run whose workflow task
failed replay:

```go
receipt, err := handle.Repair(ctx)
if err != nil {
	return err
}
if receipt.Outcome == client.RepairNotNeeded {
	// The run already had the task it needed.
}
```

The receipt's `Outcome` is `client.RepairDispatched` or
`client.RepairNotNeeded`. A run that already closed is refused with
`run_not_active`, and a run that is no longer current with
`historical_run_command_rejected`, both with HTTP status 409. The PHP,
Python and Rust SDKs send the same request.

The Server exports a run that retains causes only as a portable envelope.
`handle.ExportPortableHistory` requests it, verifies its members, revision,
integrity, optional signature and run identity, and returns the bytes for
`worker.ReplayExport` or `worker.ReplayExportWithOptions`.
[Server #1477](https://github.com/durable-workflow/server/issues/1477)

## Cooperative cancellation

Use `handle.RequestCancellation` to request workflow cleanup. A supported
workflow wait returns a `*workflow.CancellationError`. Return that error after
cleanup. `workflow.CallActivityWithOptions` and
`workflow.CallChildWorkflowWithOptions` let the parent choose whether to wait
for the activity or child to stop.

`ChildWorkflowOptions.ParentClosePolicy` decides what happens to a child that
is still open when its parent closes. `ParentCloseAbandon`, the default, leaves
it running. `ParentCloseRequestCancellation` asks it to cancel cooperatively
under the parent's cancellation lineage. `ParentCloseRequestCancel` cancels it
at once, and `ParentCloseTerminate` terminates it. The Server applies the policy
and records `ParentClosePolicyApplied` after the parent's outcome.

`workflow.Parallel`, `workflow.All` and `workflow.Select` take cancellation
too. When the request arrives while a group of activities or timers waits,
the Server cancels every open member under the request, and the group returns
the `*workflow.CancellationError`. A group that finished before the request
returns its results, and the cancellation reaches the next wait. Groups of
condition waits can't take cancellation delivery, which Native refuses
([#285](https://github.com/durable-workflow/sdk-go/issues/285)).

A group may mix activities, child workflows and timers. The Server records it
as one `parallel-calls` group, or `parallel-children` when every member is a
child. A failed activity or child resumes the group at once; otherwise it waits
for every member. Updates run at any of these groups. Cancellation can't be
delivered while a group that holds a child waits, which Native refuses, so the
worker fails that workflow task
([#292](https://github.com/durable-workflow/sdk-go/issues/292)).

A branch can call `workflow.Parallel` once to nest a group. Its leaves join the
enclosing barrier, each recorded with its full group path, as the PHP, Python
and Rust SDKs record them, and its results return to that branch:

```go
values, err := workflow.Parallel(ctx, reserveStock, func(ctx workflow.Context) (string, error) {
	labels, err := workflow.Parallel(ctx, printLabel, printInvoice)
	return strings.Join(labels, "+"), err
})
```

A nested group can't hold condition waits.

### Parallel failure policies

`workflow.ParallelWithOptions` and `workflow.AllWithOptions` take a failure
policy, and `workflow.ParallelSettled` and `workflow.AllSettled` settle the
group:

```go
_, err := workflow.ParallelWithOptions(ctx,
	workflow.ParallelOptions{FailurePolicy: workflow.ParallelCancelRemaining},
	reserveStock, chargeCard, holdTimer)

outcomes, err := workflow.ParallelSettled(ctx, quoteUPS, quoteDHL, quoteFedEx)
for _, outcome := range outcomes {
	if outcome.Err == nil {
		best = min(best, outcome.Value)
	}
}
```

| Policy | When a member fails |
| --- | --- |
| None, or `workflow.ParallelPropagate` | The group returns the first recorded failure at once. The other members keep running. |
| `workflow.ParallelCancelRemaining` | The Server cancels the group's open activities and timers, then the group returns the first failure. Grouped children take no cancellation policy, so they keep running. |
| `workflow.ParallelSettle` | The group waits until every member has an outcome, and returns each member's result or error as a `workflow.ParallelOutcome`. |

An explicit policy is recorded with the group, and replay checks it, so
`ParallelPropagate` is recorded where a group without a policy isn't.
Workflow workers register each policy the Server advertises in
`parallel_group_policies`; a policy the worker didn't register fails the
workflow task with `parallel_group_policy_unavailable` before anything is
sent. A nested `workflow.Parallel` call takes the outermost group's policy
and can't name its own, and groups of condition waits take none. The PHP,
Python, Rust and TypeScript SDKs take the same policies.

A workflow with update handlers can use `workflow.Parallel`, `workflow.All`
and `workflow.Select` over activities and timers. An update that arrives
while the group waits runs at the group, before it returns, and replay
applies it there again. Groups of condition waits still need a workflow
without update handlers
([#325](https://github.com/durable-workflow/sdk-go/issues/325)).

```go
_, err := workflow.Parallel(ctx, reserveStock, chargeCard)
var cancelled *workflow.CancellationError
if errors.As(err, &cancelled) {
	_, _ = workflow.CallActivity(ctx, releaseHold, order) // cleanup still runs
	return "", err
}
```

Use `handle.Terminate(ctx, client.TerminationOptions{Reason: "..."})` to
close the selected run at once with status `terminated`. No workflow cleanup
runs, and `Result` returns a `*client.Error` with `Code` `terminated`. A run
that already closed is refused with `run_not_active`, and a run that is no
longer current with `historical_run_command_rejected`.

`handle.Cancel(ctx, client.CancelOptions{Reason: "..."})` also closes the
selected run at once, with status `cancelled`. The Server records
`CancelRequested` and `WorkflowCancelled` together, so no workflow cleanup
runs either, and `Result` returns a `*client.Error` with `Code` `cancelled`.
It is refused in the same cases as `Terminate`. The PHP, Python, Rust and
TypeScript SDKs send the same request. `worker.ReplayExport` replays a
cancelled or terminated run's export up to the close request, which workflow
code didn't author.

Go workflow workers opt in when the Server advertises and confirms
`workflow_cancellation_turn_release`. Workers that also run activities require
`activity_cancellation_acknowledgement`.

## Cancellation scopes

`workflow.WithCancellationScope` runs part of a workflow in a scope that can
be cancelled without cancelling the run. Activities, timers and child
workflows started in the body are members of the scope. When the scope is
cancelled, the Server stops its open members and the body's wait returns a
`*workflow.CancellationError` with `ScopeID` set. The workflow continues
after the scope.

```go
err := workflow.WithCancellationScope(ctx, workflow.CancellationScopeOptions{}, func(ctx workflow.Context, scope *workflow.CancellationScope) error {
	_, err := workflow.CallChildWorkflowWithOptions(ctx, review, doc,
		workflow.ChildWorkflowOptions{CancellationPolicy: workflow.ChildCancellationTryCancel})
	return err
})
var cancelled *workflow.CancellationError
if errors.As(err, &cancelled) && cancelled.ScopeID != "" {
	return workflow.CallActivity(ctx, publishDraft, doc) // the run goes on
}
```

`scope.Cancel(ctx, workflow.ScopeCancelOptions{Reason: "..."})` requests the
cancellation from the body. An update handler can cancel the scope the
workflow is waiting in with `workflow.CurrentCancellationScope(ctx).Cancel`.
The cancellation reaches the scope's next wait: an open activity, timer or
child, or the next one the body starts. `CleanupTimeout` sets the cleanup
deadline, whole seconds from one second to an hour, 30 seconds by default.

Scopes nest. Cancelling a scope cancels the scopes inside it, unless they
are shielded. A scope opened with `CancellationScopeOptions{Shielded: true}`
isn't cancelled with its parent or with the run, so its members run to
completion. Run cancellation reaches unshielded scopes as a scope
cancellation. The run's own `*workflow.CancellationError` (with an empty
`ScopeID`) then reaches the next wait outside every scope; later waits run
normally, and returning that error closes the run as cancelled. With Native
3.75.0 and later, a scope can open until that error is delivered; an
unshielded one takes the run's cancellation at its first wait. After the
delivery, or as soon as the cancellation is requested with an older Server, no
new scope opens, and `WithCancellationScope` returns a
`*workflow.CancellationScopeError` with reason
`cancellation_scope_run_not_active`.

After a scope's cancellation is delivered, no new step starts in it. A step that
would start there returns the scope's `*workflow.CancellationError` at once,
whatever the code did with the first one. Run cleanup after the scope, or in a
shielded scope: opened inside a cancelled scope, it belongs to the nearest scope
around it that isn't cancelled. A workflow that keeps starting steps in a
cancelled scope fails its task after 1,000 of them.

A scope's members run one at a time. `workflow.Parallel`, `workflow.All` and
`workflow.Select` can't run inside a scope. Child workflows take any
cancellation policy.

### Steps that the worker can't run

A worker can't run every step with every Server, for example a scope with a
Server that doesn't support scopes. Such a step isn't an error that your workflow
can handle. The workflow task fails, the worker logs a
`*workflow.CancellationScopeError` with the reason, and the Server retries the
task. The run goes on when a worker that can run the step takes it, or when you
deploy workflow code without it. So a saga doesn't compensate, and no error
handler runs, although nothing failed.

### Abandoned activities in scopes

With Native 3.67.0 and later, which lists `abandon` in the scope's
`activity_cancellation_policies`, an activity in a scope can use
`ActivityCancellationAbandon`. It needs a `ScheduleToCloseTimeout`, as any
abandoned activity does.

```go
err := workflow.WithCancellationScope(ctx, workflow.CancellationScopeOptions{}, func(ctx workflow.Context, _ *workflow.CancellationScope) error {
	_, err := workflow.CallActivityWithOptions(ctx, warmCache, region, workflow.ActivityOptions{
		CancellationPolicy:     workflow.ActivityCancellationAbandon,
		ScheduleToCloseTimeout: 10 * time.Minute,
	})
	return err // an update handler may cancel the scope
})
```

- The scope's cancellation doesn't stop the activity. It keeps running until
  its schedule-to-close timeout, and its outcome is recorded.
- The wait returns the activity's outcome if the activity finished before the
  cancellation was delivered at that wait. Otherwise it returns the scope's
  `*workflow.CancellationError`, and an outcome recorded later doesn't change
  that.
- If the run completes while the activity still runs, the Server cancels the
  activity with the run's other open work.

With an older Server, the workflow task fails with
`cancellation_scope_activity_abandon_not_supported` before the activity is
scheduled.

### Signal and condition waits in scopes

With Native 3.63.0 and later, which lists `signal_wait` and `condition_wait`
as scope members, `workflow.AwaitSignal`, `workflow.AwaitCondition`, and the
`Get` of a prepared signal or condition join the scope they run in. A
condition's timeout belongs to its wait.

```go
err := workflow.WithCancellationScope(ctx, workflow.CancellationScopeOptions{}, func(ctx workflow.Context, _ *workflow.CancellationScope) error {
	_, err := workflow.AwaitSignal(ctx, approve) // an update handler may cancel the scope
	return err
})
var cancelled *workflow.CancellationError
if errors.As(err, &cancelled) && cancelled.ScopeID != "" {
	return workflow.CallActivity(ctx, escalate, order)
}
```

- When the scope is cancelled, the Server cancels each open wait and its
  pending timeout together, and the wait returns the scope's
  `*workflow.CancellationError`.
- A wait that returned before the cancellation, with its signal or its
  timeout, keeps that result.
- A signal received just before the cancellation reached its wait is that
  wait's outcome on the Server, which applies it to that wait. The wait
  still returns the `*workflow.CancellationError`, and the signal does not
  reach a later `AwaitSignal` of its name, which waits for the next signal.
- A signal that arrives after the cancellation is buffered for the next
  `AwaitSignal` of its name, as when no wait is open.
- Update handlers don't settle a scoped condition wait. Signals, its
  timeout, or the scope's cancellation do.

With an older Server, the workflow task fails with
`cancellation_scope_member_not_supported` when a wait would open inside a scope. A condition that already holds,
or a signal delivered earlier, opens no wait and returns as before. Replay
recomputes each scope preparation's `wait_members` from history, and refuses
a workflow whose wait moved into, out of, or between scopes.

Scopes need a Server that advertises `cancellation_scopes` version 1 to a
worker that negotiated cooperative workflow cancellation. Native 3.58.0 is
the first release that does. With an older Server, the workflow task fails with
`cancellation_scope_execution_not_supported` when the workflow opens a scope. Recorded scopes replay offline
with `worker.ReplayExport`. `workflowtest` v1.6.0 and later run Native 3.58.0,
so they run scopes.

## Child workflow options

`workflow.ChildWorkflowOptions` also sets the child's workflow ID, task
queue, retries and timeouts:

```go
receipt, err := workflow.CallChildWorkflowWithOptions(ctx, chargeCard, order,
	workflow.ChildWorkflowOptions{
		WorkflowID:       "charge-" + order.ID,
		TaskQueue:        "payments",
		RetryPolicy:      &workflow.ChildWorkflowRetryPolicy{MaxAttempts: 3, Backoff: []time.Duration{10 * time.Second}},
		ExecutionTimeout: time.Hour,
		RunTimeout:       10 * time.Minute,
		TimeoutCleanup:   time.Minute,
	})
```

- `WorkflowID` replaces the Server-assigned ID and needs a Server that
  advertises `child_workflow_explicit_id`; otherwise the workflow task fails
  with `child_workflow_explicit_id_unavailable` before anything is sent. An
  ID that another workflow in the namespace holds, open or closed, makes the
  Server refuse the whole completion with
  `409 child_workflow_id_unavailable`. The worker fails the workflow task,
  and the retried task meets the same conflict, so use IDs that are unique
  to the call. Replay compares the ID with the recorded `requested_child_id`.
- `TaskQueue` runs the child on another queue; empty uses the parent's.
- `RetryPolicy` starts a new run of the child after a failed run, up to
  `MaxAttempts` runs, waiting the `Backoff` seconds between runs. The parent
  sees only the last run's outcome.
- `ExecutionTimeout` caps the child across retries and continue-as-new
  runs, and `RunTimeout` caps each run. A child that times out fails the
  parent's call with a `*durableworkflow.ChildWorkflowError`.
- `TimeoutCleanup` reserves cleanup time before the child's hard timeout,
  as `StartOptions.TimeoutCleanup` does for a start (see
  [Timeout cleanup](#timeout-cleanup)). It needs a timeout and a Server that
  advertises `timeout_cleanup`; otherwise the workflow task fails with
  `timeout_cleanup_unavailable`. The Server refuses it unless a live worker
  on the child's queue declares timeout cleanup.

The options apply to `PrepareChildWorkflowWithOptions` too, and so to
children in `workflow.Parallel`, `workflow.All` and `workflow.Select`. The
PHP, Python and Rust SDKs take the same options, and TypeScript takes the ID,
queue and timeouts.

## Signal another workflow

`workflow.SignalExternalWorkflow` sends a signal to another workflow in the
same namespace as a durable command. The Server records the request and its
outcome in the sender's history, and replay returns the recorded outcome
without sending again:

```go
err := workflow.SignalExternalWorkflow(ctx, "order-42", "", approve, Approval{By: "ops"})
var failed *workflow.ExternalSignalError
if errors.As(err, &failed) {
    // failed.Outcome is target_not_found, target_closed or rejected, with
    // failed.Reason such as run_not_active.
}
```

An empty run ID signals the target's current run. The target receives an
ordinary signal. It needs Native 3.56.0 or later, which advertises the
`signal_external_workflow` command, and isn't available with payload
protection.

## Call a service in another namespace

`workflow.CallServiceOperation` calls an operation in the service catalog
(Nexus): an endpoint, a service and an operation that a namespace publishes.
The call is a durable workflow command. The Server admits it at the
operation's service boundary and runs its handler in the target namespace,
which starts, signals, updates or queries a workflow there, or schedules an
activity. The caller's history records `ServiceCallStarted` and then
`ServiceCallCompleted`, `ServiceCallFailed` or `ServiceCallCancelled` at the
command's sequence, and replay returns the recorded outcome without calling
again, including on a worker that replaced one killed mid-call:

```go
createInvoice := durableworkflow.ServiceOperation[Order, Invoice]("pay", "invoices", "create")

result, err := workflow.CallServiceOperation(ctx, createInvoice, Order{ID: "o-1"},
    workflow.ServiceOperationOptions{Namespace: "billing"})
var failed *workflow.ServiceOperationError
if errors.As(err, &failed) {
    // failed.Type is the stable failure type, such as unknown_target,
    // invocable_carrier_unavailable, ServiceCallTimedOut or the target's own
    // exception type. failed.Cancelled reports ServiceCallCancelled.
}
// result.Value is the invoice, and result.ServiceCallID the durable call ID.
```

The request is one input struct, sent as the operation's argument list. An
empty `Namespace` calls the workflow's own namespace. The call waits for its
result by default. `WaitFor: workflow.ServiceOperationWaitAccepted` returns
once the call is admitted, with `Completed` false and no value, and the
call's later outcome doesn't reach the workflow. `TargetWorkflowID` names the
workflow a signal, update or query operation addresses when its binding names
none. `IdempotencyKey`, `TaskQueue`, the start options of a `start_workflow`
operation (`BusinessKey`, `Labels`, `Memo`, `SearchAttributes`,
`DuplicateStartPolicy`) and call `Metadata` are optional. The call's deadline
is the operation's `deadline_policy` in the catalog. A signal operation
completes with no value, which `durableworkflow.Unit` takes.

`workflow.PrepareServiceOperation` returns a future whose `Get` makes the
call. `All` and `Select` don't take it, and the call can't be made inside a
cancellation scope, a parallel branch, a handler or a condition predicate:
Native runs a service call only as a sequential root operation.

When the workflow's cooperative cancellation is requested while it waits on
a call, the Server asks the workflow the call started to cancel under the
same request. Once that workflow closes, the call returns a
`*workflow.CancellationError`. The Server accepts such a request only for a
`start_workflow` operation whose `cancellation_policy` allows cancel and
propagates it, and workers that negotiate cooperative cancellation declare
`nexus_cooperative_cancellation` so they can take it.

It needs a Server that lists `start_service_operation` in its supported
workflow-task commands, which Native 3.64.0 is the first to do. Otherwise
the call returns a `*workflow.ServiceOperationsUnavailableError` and the
worker fails the task without sending anything. It isn't available with
payload protection, because the request crosses namespaces as plain Avro.
Replay refuses a changed endpoint, service, operation, request, target
namespace or `WaitFor` with a `recorded_command_detail_mismatch`.

## Workflow streams

A run can carry named output streams, such as `tokens` or `progress`, that
readers follow by offset. `Client.WorkflowStream` addresses one stream of a
run, and `Client.ListWorkflowStreams` lists the streams a run has opened:

```go
tokens, err := sdk.WorkflowStream(handle.WorkflowID, handle.RunID, "tokens")

// Producer: a stable idempotency key keeps a retried item at its offset.
_, err = tokens.Append(ctx, client.WorkflowStreamAppendOptions{},
	client.WorkflowStreamAppendItem{Payload: token, ItemType: "token", IdempotencyKey: "reply-1:0"})

// Reader: wait up to 30 seconds for items from the stored offset.
page, err := tokens.Read(ctx, next, client.WorkflowStreamReadOptions{Wait: 30 * time.Second})
for _, item := range page.Items {
	var t Token
	if err := item.Decode(&t); err != nil { /* … */ }
}
next = page.NextOffset // store this after the page's effects are durable
```

- Offsets start at 0, and delivery is at least once. A reader that stores
  `NextOffset` before its effects are durable can miss items; one that
  stores it after can see a page again.
- The first append opens a stream. Until then a read answers
  `stream_not_found`. `Close` ends a stream, `Fail` ends it with an error
  reason, and readers can read either until its retention passes (one hour
  by default, at most 30 days). `Terminal` on a page means the stream ended
  and the read reached its end.
- `MaxPendingItems` on an append refuses it with `stream_full` once the
  stream's unread backlog would pass the limit, before any item is written.
- An item carries an Avro payload, or a `PayloadReference` to an object in
  the namespace's external payload storage, which the SDK does not open.
  A client with a payload `Protector` refuses appends.

Workflow code emits to the run's own streams with `workflow.AppendStream`,
`workflow.CloseStream` and `workflow.FailStream`:

```go
for _, token := range tokens {
    if err := workflow.AppendStream(ctx, "tokens", workflow.StreamItem{Payload: token, ItemType: "token"}); err != nil {
        return "", err
    }
}
if err := workflow.CloseStream(ctx, "tokens", 0); err != nil {
    return "", err
}
```

- Each call is recorded with the workflow task as a `record_side_effect`
  command carrying a `workflow_stream` directive, and replay doesn't emit it
  again. Item idempotency keys derive from the task's command and the call's
  position, so a retried task keeps its offsets.
- An append takes 1 to 100 items. The Server refuses the task's whole
  completion, recording nothing, with `stream_full` once the unread backlog
  would pass `StreamAppendOptions.MaxPendingItems`, and with `stream_closed`
  or `stream_errored` for a stream that already ended.
- Emitting needs a Server that advertises `workflow_stream_directives`
  (Native 3.62.0 or later). Earlier Servers dropped the directive
  (server#1870), so on them the call fails the workflow task with
  `workflow_stream_directives_unavailable` instead.

## Inbound message streams

A workflow instance takes ordered input on named message streams. Producers
append with `client.AppendMessage`, and workflow code receives with
`workflow.ReceiveMessages` or `workflow.ReceiveMessage`. A typed
`dw.MessageStream` reference names the stream and its input struct for
both sides:

```go
var orders = dw.MessageStream[Order]("orders")

// Producer: the message ID is the producer's key for the message.
appended, err := client.AppendMessage(ctx, handle, orders, "order-1042", Order{SKU: "lamp"})

// Workflow code: wait for the first message, then take up to 10.
messages, err := workflow.ReceiveMessages(ctx, orders, 10)
for _, message := range messages {
	// message.Position, message.MessageID, message.Input
}
```

- The Server gives each message the stream's next position, starting at 1,
  and delivers it to the instance's current run. A receive returns messages
  in position order, and each message once per instance.
- Appending a message ID again with the same input returns the original
  position with `Duplicate` set, and the Server doesn't deliver it again.
  Other input fails with code `message_identity_conflict`. An append to a
  closed run fails with `run_not_active`.
- A receive waits until the stream has a message the workflow hasn't
  received. It returns the messages the Server had received when the
  workflow task that resumed it was claimed, up to the batch size (1 to
  100). The workflow task completion reports the position the workflow
  received each stream through, and the position an open receive waits
  after.
- Continue-as-new keeps each stream's position and every message the run
  didn't receive: the next run receives them first. A worker replaced
  mid-stream, or a Server restart, keeps the position, the open receive and
  the order.
- Messages arrive as the runtime signal `__durable_workflow_message_stream`,
  which workflow code and clients can't declare or send.
- Receiving needs a Server that advertises `message_streams` (Native 3.71.0
  and later). Without it, or on a worker with a payload `Protector`, a
  receive fails the workflow task with `message_streams_unavailable`. A
  client with a `Protector` refuses appends, because the Server delivers
  message input to workflow code unprotected.

## Saga compensation

`workflow.Saga` undoes completed steps when a later step fails. Register a
compensation after its forward step succeeds. `Compensate` runs them in
reverse registration order and returns the error for the workflow to return.

```go
saga := workflow.NewSaga(workflow.SagaOptions{})
if _, err := workflow.CallActivity(ctx, bookFlight, trip); err != nil {
    return "", saga.Compensate(ctx, err)
}
saga.AddCompensation("cancel-flight", func(ctx workflow.Context) error {
    _, err := workflow.CallActivity(ctx, cancelFlight, trip)
    return err
})
if _, err := workflow.CallActivity(ctx, chargeCard, trip); err != nil {
    return "", saga.Compensate(ctx, err)
}
```

A compensation is ordinary workflow code, so the saga adds no history or
command of its own and replays like hand-written cleanup. When every
compensation succeeds, `Compensate` returns the initiating failure unchanged.
When one fails, it stops and returns a `*workflow.SagaCompensationError`.
`SagaOptions.ContinueOnError` runs the remaining compensations and reports
every failure. The error's `Failures` list each compensation's name,
registration order (from 1) and error. It unwraps to the initiating failure
only, so `errors.Is` and `errors.As` find that failure and the run fails with
the initiating `*dw.ApplicationError` type and message. Compensations run
once; registering one after `Compensate` panics. Compensations run one at a
time.

Compensation also runs after cooperative cancellation. When a wait returns a
`*workflow.CancellationError`, pass it to `Compensate`. Later waits run
normally, so compensations can call activities, and returning the result
closes the run as cancelled. Compensations have no cancellation shield. A cancellation
requested while compensations run is delivered at the next compensation's
wait, which returns the `*workflow.CancellationError` as that compensation's
failure. `errors.Is` and `errors.As` also find a cancellation returned by a
compensation, so the run still closes as cancelled. Use `ContinueOnError` to
run the remaining compensations after it.

## Futures and selection

`workflow.PrepareActivity`, `workflow.PrepareChildWorkflow`,
`workflow.PrepareSignal` and `workflow.PrepareTimer` return a typed
`*workflow.Future`. Its `Get` starts
the operation and waits for it. `workflow.All(ctx, futures...)` starts a group
of futures of one result type together, with the group rules of
`workflow.Parallel`, and returns their results in order. `All` doesn't take
signal futures.

`workflow.Select(ctx, futures...)` starts its futures together and returns the
first one the Server records as finished. A retry keeps the selection open,
and replay consumes the same recorded winner.

```go
charge, err := workflow.PrepareActivity(chargeCard, order)
if err != nil {
    return "", err
}
deadline := workflow.PrepareTimer(30 * time.Second)
selection, err := workflow.Select(ctx, charge, deadline)
if err != nil {
    return "", err
}
if selection.Index() == 1 { // the timer won
    if err := selection.CancelLosers(); err != nil {
        return "", err
    }
    return "timed out", nil
}
return charge.Get(ctx) // the activity's result or recorded failure
```

`selection.Index()` is the winner's position. Read its result with `Get`. On a
losing future, `Get` returns `workflow.ErrSelectionLost`. Call
`selection.CancelLosers()` to cancel the losers that are still open. A settled
loser keeps its outcome.

`Select` takes two futures, in either order, from these pairs:

- an activity and a timer;
- a child workflow and a signal;
- two signals with different names;
- a child workflow or a child group and a condition;
- a child group and a signal;
- a child workflow or a child group and a timer, and a timer and a condition
  (Native 3.67.0 and later).

Other combinations return an error before anything starts. Live workers
require the Server's `activity_timer_selection` version 1 capability
(Native 3.49.0). The last three pairs also need the Server to list them in
`selection_member_pairs`; with an older Server, `Select` returns an error
before anything starts. Use selection in workflows without update handlers.

`workflow.PrepareCondition(options, predicate)` prepares a condition member.
It wins when a signal handler makes its predicate true, and its `Get` returns
true. When its timeout expires first, it wins and `Get` returns false. A
signal that leaves the predicate false reopens the same wait, with the rest of
its timeout. If the predicate is already true, the condition wins at once and
the other member doesn't start.

`workflow.PrepareChildGroup(children...)` groups child workflow futures into
one member. The group wins when its last child completes, or at its first
child failure. Its `Get` returns the children's results in order, and each
child future's `Get` returns that child's outcome.

The Server cancels only activity and timer losers, so `CancelLosers` returns
an error when the loser is a child, a group, a signal or a condition. A timer
that loses to a child, a group or a condition keeps running until
`CancelLosers` cancels it. A losing child, and each child of a losing
group, keeps running under its parent-close policy. A losing signal wait stays
open: the next `AwaitSignal` of that name receives the next input, including
one the Server applied to the losing wait. A losing condition isn't evaluated
again, but signals that arrive later still run their handlers. Selections with
a child, group, signal or condition member require a workflow without
cancellation delivery.

```go
review, err := workflow.PrepareChildWorkflow(autoReview, order)
if err != nil {
    return "", err
}
selection, err := workflow.Select(ctx, review, workflow.PrepareTimer(time.Hour))
if err != nil {
    return "", err
}
if selection.Index() == 1 {
    return "review still running", nil // the child keeps running
}
if err := selection.CancelLosers(); err != nil { // cancels the timer
    return "", err
}
return review.Get(ctx)
```

```go
approval, err := workflow.PrepareSignal(approve)
if err != nil {
    return "", err
}
review, err := workflow.PrepareChildWorkflow(autoReview, order)
if err != nil {
    return "", err
}
selection, err := workflow.Select(ctx, review, approval)
if err != nil {
    return "", err
}
if selection.Index() == 1 {
    decision, err := approval.Get(ctx)
    return decision.By, err
}
return review.Get(ctx)
```

```go
// The approve signal handler sets state.Approved.
state := ctx.Value(orderStateKey{}).(*orderState)
approval, err := workflow.PrepareCondition(
    workflow.ConditionOptions{Key: "approved", Revision: "v1", Timeout: 24 * time.Hour},
    func() bool { return state.Approved },
)
if err != nil {
    return "", err
}
checks, err := workflow.PrepareChildGroup(fraudCheck, creditCheck)
if err != nil {
    return "", err
}
selection, err := workflow.Select(ctx, approval, checks)
if err != nil {
    return "", err
}
if selection.Index() == 0 {
    ok, err := approval.Get(ctx) // false when the timeout won
    return fmt.Sprintf("approved: %t", ok), err
}
results, err := checks.Get(ctx)
return strings.Join(results, ", "), err
```

## Local activities

A local activity runs inside the workflow task, on the worker that holds it,
instead of going through an activity queue. Use one for short work that does
not need its own queue or worker, such as a cache read or a quick
validation. The worker must opt in, and the activity must be registered on
the same worker:

```go
running := worker.New(&registry, worker.Config{TaskQueue: "orders", LocalActivities: true})

// In the workflow:
reserved, err := workflow.CallLocalActivityWithOptions(ctx, reserve, order, workflow.LocalActivityOptions{
	StartToCloseTimeout: 10 * time.Second,
	RetryPolicy:         &workflow.ActivityRetryPolicy{MaxAttempts: 3},
})
```

The worker runs every attempt inline, renewing the workflow task's lease
each second, then sends the outcome and each attempt with the task's
completion as a `record_local_activity` command. Native writes the same
`ActivityScheduled` to `ActivityCompleted` or `ActivityFailed` events a remote
activity gets, marked `local_activity`, and a later task replays the outcome
from history without running the activity again. The outcome resolves in the
same task, so a local activity does not advance `ctx.Now()`.

- With no timeout set, an attempt gets a one-hour start-to-close timeout.
  `ScheduleToCloseTimeout` bounds all attempts and their backoff, and
  `HeartbeatTimeout` needs `worker.RecordActivityHeartbeat` calls. A policy
  can allow at most 100 attempts.
- A failure reaches the workflow as `*durableworkflow.ActivityError`, with
  the activity's `*durableworkflow.ApplicationError` as its cause, as for a
  remote activity. A timeout sets `TimeoutKind`.
- If the claim ends while an activity runs, because a lease renewal is
  refused or the run's cancellation is requested, the worker reports nothing
  and the Server's repair gives the task to a worker that runs it again. Make
  local activities safe to repeat.
- Registration fails with `local_activities_unavailable` on a Server that
  does not advertise local activities. Without the opt-in, a local call fails
  its workflow task with `local_activities_not_enabled`.
- A worker with a payload `Protector` refuses local activities, and so
  does a `workflow.Select`.
- `worker.RunWorkflowInProcess` runs a local activity's fake inline, once,
  and records it as Native does. As with remote activities there, the fake
  must succeed.

### Local activities in scopes and groups

Inside a cancellation scope other than the root, and inside a
`workflow.Parallel` branch, a local activity takes Native's prepared path
(Native 3.61.0 and later). The worker needs `LocalActivities` and
cooperative cancellation, and the Server must advertise
`prepared_local_activities`, with `prepared_local_activity_groups` for
`Parallel`. The worker registers those capabilities when it can use them.

```go
err := workflow.WithCancellationScope(ctx, workflow.CancellationScopeOptions{}, func(ctx workflow.Context, _ *workflow.CancellationScope) error {
	_, err := workflow.CallLocalActivityWithOptions(ctx, reserve, order, workflow.LocalActivityOptions{
		StartToCloseTimeout: 10 * time.Second,
		CancellationPolicy:  workflow.ActivityCancellationWaitForStop,
	})
	return err
})
```

- The Server admits each attempt before its callback runs, enforces its
  timeouts, and records its heartbeats and outcome as they happen. While the
  callback runs, the worker renews the attempt and the workflow task each
  second.
- A failed attempt with retries left ends the workflow task. The retry's own
  task runs the next attempt after its backoff.
- If the worker stops or is lost during an attempt, the next workflow task
  records the attempt as interrupted once its lease runs out, and Native
  retries it if attempts remain.
- When the scope is cancelled while the callback runs, the worker cancels
  the callback's context with `worker.ErrActivityCancelled`. Under
  `ActivityCancellationTryCancel`, the default, the scope's cancellation
  reaches the workflow at once. Under `ActivityCancellationWaitForStop`, it
  waits for the callback to return. The Server must list the policy in
  `prepared_local_activity_cancellation_policies`.
- In `Parallel`, Native admits the group's local members with its remote
  activities and timers, and the worker runs the local members together. A
  grouped local activity takes no cancellation policy.
- A failure keeps its type, message and retry decision, but not
  `ApplicationError.Details`.
- Local activities outside every scope and group keep the inline path above.
  A scope opening, a scoped local activity or a group with local members
  can't follow one in the same workflow task, because Native records the
  inline outcome only with the task's completion. Add a durable wait between
  them, or put the earlier local activity in a scope too.

## Worker slots

`worker.Config.MaxConcurrentWorkflowTasks` and `MaxConcurrentActivityTasks`
set how many workflow and activity tasks a worker runs at once. Each defaults
to 10, as in the PHP, Python and Rust SDKs. Set 1 for serial execution within
a task family. Each family keeps one long poll open. After a claim, the poll
reopens for the next free slot while earlier tasks run and report. Handlers,
the metrics recorder, the logger and the payload protector must be safe for
concurrent use. Queries and update validation run one at a time.

On `Stop`, the worker stops polling, waits up to `ShutdownTimeout` for every
running task, then cancels the rest and deregisters after their reports.

### Reports during an outage

A worker that can't reach the Server keeps an activity's result or failure,
and a workflow task's completion, and sends it again until the Server answers.
The waits between requests are random and grow to at most 4 seconds, unless the
Server asks for longer. The slot stays occupied meanwhile.

- It repeats after a lost connection, a 502, 503 or 504, a 500 without a
  specific reason, and any other 429 or 5xx answer that the Server marks as
  retryable.
- It stops when the claim's lease ends, because the Server then offers the task
  again. For an activity that is up to 5 minutes. The log then says that the
  worker gave up on the report.
- A stopping worker gives up when `ShutdownTimeout` runs out.

A Server that refuses the worker's token with 401 or 403 doesn't stop a running
worker at once, so the worker survives a short fault in a proxy or a token that
is being changed. It logs an error and tries again, with waits that grow to at
most 10 seconds.

- When one kind of request has been refused for 5 minutes, `Run` returns a
  `*worker.TokenRefusedError` with the request's route and the status. The
  error never contains the token.
- Each kind of request counts by itself: workflow polls, activity polls, query
  polls, completions, heartbeats and so on. A worker whose heartbeats are
  refused stops, even if its polls succeed.
- An answer that shows an accepted token starts the 5 minutes again for that
  kind. A 5xx answer or a lost connection changes nothing.
- `RefusedTokenTimeout` changes the time. A negative value stops at the first
  refusal.
- Claimed work goes on while its lease lasts. The worker sends a refused result
  or completion again.
- A refusal when the worker starts makes `Run` return at once.

If only the Server's answer was lost, the outcome is still recorded once.

### Activity delivery

When the Server advertises `activity_delivery_release_v1` (Native 3.39.0 and
later), a worker with activities negotiates provisional delivery at
registration. It is on by default: polls from a registration without the flag
keep the earlier protocol, and the worker uses it only when the registration
reply confirms the descriptor. The Server then reserves an activity for the
worker, and the worker admits the delivery before the callback runs.
Admission starts the attempt and its timeouts, and its grant sets the lease
and deadlines the callback sees.

- An admit that gets no answer, a 5xx or a 429 is retried once with the same
  reservation. A 409 means the reservation ended: it expired, the run was
  cancelled, a deadline passed, or the registration was replaced. The worker
  drops the delivery without running it.
- A worker that is stopping when a poll reply arrives releases the delivery
  instead of admitting it, so the activity goes straight back to its queue.
  The same happens when `RunOneActivity`'s context ends first.
- A worker that dies holding a delivery sends nothing. When the reservation
  expires, the Server returns the activity to its queue.

None of these record an attempt or a retry, and the next worker runs the
activity as attempt 1. `RunOneActivity` returns an error wrapping
`ErrActivityDeliveryAbandoned` when it gives a delivery back without running
it.

A managed worker running through `Worker.Run` reports free workflow and
activity slots at the heartbeat interval returned by Server. Query workers
also report their free query slot when Server advertises and confirms
`query_task_slot_reporting`. A pending poll leaves the slot available. A claimed
task occupies it through execution and reporting.

## Sticky execution

A worker can keep each run's history in memory between workflow tasks, so
the Server sends only the newer events with the run's next task. It is off
by default:

```go
running := worker.New(&registry, worker.Config{TaskQueue: "orders", StickyExecution: true})
```

The worker registers `sticky_execution` and `sticky_history_suffix` when the
Server advertises both (Native 3.62.0 and later); otherwise it logs that the
cache is off and works as before. After a task, it keeps the history it
replayed and reports the last sequence with the completion. If the same
worker claims the run's next task within 300 seconds, the Server sends the
events after that sequence. The worker joins the two and replays the whole
history from the start, as it does for any task. Only history is cached:
no workflow goroutine or state survives between tasks.

- The worker uses the cached events only when they end exactly where the new
  ones start and the joined sequences have no gap. Otherwise it reads the
  whole history again from the Server. It does the same when the Server
  replays the run cold because another worker took it or the affinity
  expired.
- A run's entry is dropped when the run closes, when a task doesn't
  complete (a failure, a refused completion, a replay mismatch or a lost
  lease), and when the worker stops.
- `StickyCacheSize` bounds the cache by runs, 100 by default as in Native,
  least recently used first out. The cache also keeps at most 16 MiB of
  history in total, and an entry expires after 300 seconds.
- Each completion reports the cache's hit, miss, eviction and forced cold
  replay counts to the Server, which shows them in its operator metrics. The
  worker's recorder gets the same counts as
  `durable_workflow_worker_sticky_cache`, and the debug log names each run.

## Worker sessions

A worker session runs a series of activities on one worker, for work that
shares something a single process holds, such as files on its disk or a
model in its GPU memory. Workers opt in, and list what they offer:

```go
running := worker.New(&registry, worker.Config{
	TaskQueue:           "documents",
	WorkerSessions:      true,
	SessionCapabilities: []string{"fs:documents"},
})
```

The workflow names the session on each activity that must run there:

```go
session := &workflow.WorkerSessionOptions{
	ID:           "documents:" + job.ID, // one session per run
	Requirements: []string{"fs:documents"},
}
options := workflow.ActivityOptions{
	StartToCloseTimeout:    time.Minute,
	ScheduleToStartTimeout: 5 * time.Minute,
	WorkerSession:          session,
}
path, err := workflow.CallActivityWithOptions(ctx, download, job, options)
if err != nil {
	return "", err
}
// Runs on the worker that downloaded the file. It calls
// worker.CloseWorkerSession(ctx) when the session is no longer needed.
return workflow.CallActivityWithOptions(ctx, convert, path, options)
```

Worker sessions need Native 3.62.0 or later. Registration fails when
`WorkerSessions` is set and the Server doesn't advertise them. Set it on the
workflow worker too, since Native accepts session activities only from a
worker that declares sessions.

- The first activity the Server admits creates the session for the worker
  that polls it. That worker holds the session and renews its lease at half
  its length (two minutes by default), between activities too, until the
  session is closed or its TTL (30 minutes by default) passes. The Server
  gives the session's later activities only to its holder.
  `MaxConcurrentWorkerSessions` caps how many sessions a worker holds, 10 by
  default.
- An activity closes its session with `worker.CloseWorkerSession(ctx)`. The
  worker closes it when the activity returns, before it reports the
  outcome. A worker that stops closes the sessions it holds before it
  deregisters. A closed session ID can't be used again.
- When the holder is lost, its lease expires, or Native marks the session
  orphaned once the worker's registration goes stale. The next worker that
  polls the session's next activity takes it over, unless `NoReacquire` is
  set, and must rebuild what the lost worker held. A running activity whose
  session is lost stops with a cause that matches both
  `worker.ErrActivityWorkerLost` and `worker.ErrWorkerSessionLost`.
- An activity in a closed session, one past its TTL, or one whose holder
  was lost with `NoReacquire` set, is never started. It ends at its schedule-to-start or schedule-to-close timeout
  with a `*durableworkflow.ActivityError`, so give session activities one
  of those timeouts.
- Native records each activity's session in its `ActivityScheduled` event.
  Replay refuses a changed or removed session with
  `activity_identity_mismatch`, and accepts history written before Native
  recorded it.
- `ActivityInfo.WorkerSessionID` names the session an activity runs in.
  `RunWorkflowInProcess` doesn't run session activities.

## Metrics

Set `client.Config.Metrics` or `worker.Config.Metrics` to a
`metrics.Recorder` to receive the shared client and worker counters and
seconds histograms. The recorder receives bounded route templates such as
`/workflows/{workflow_id}/runs/{run_id}`. Use a bounded set of worker queue
names to control label cardinality. Schedule-to-start samples come from the
Server's negotiated ready age at workflow or activity dispatch.
Configure the worker's recorder on its own registration. Omit the recorder
to disable recording. An interface holding a typed nil still counts as configured.
A worker with sticky execution also counts `durable_workflow_worker_sticky_cache`
by `task_queue` and `outcome` (`hit`, `miss`, `eviction` or
`forced_cold_replay`). That counter is Go's own, outside the shared contract,
and the OpenTelemetry recorder doesn't register it yet.
[Shared metric names and labels](https://github.com/durable-workflow/.github/blob/3b27830994a501fff53439436ab40c8affdce6e4/sdk-metrics/contract.json)

## Environment variables

The core module never reads the environment: pass the endpoint, namespace and
token in `client.Config` and `worker.Config`. The
[Laravel Go integration](integrations/laravel) reads the names that every
Durable Workflow SDK shares. An empty value counts as unset, a canonical name
wins over its aliases, and configuration set in code wins over both.

| Setting | Canonical name | Aliases, in order | Default |
| --- | --- | --- | --- |
| Server URL | `DURABLE_WORKFLOW_SERVER_URL` | `DURABLE_WORKFLOW_RUNTIME_URL` | `http://localhost:8080` |
| Worker token | `DURABLE_WORKFLOW_WORKER_TOKEN` | `DURABLE_WORKFLOW_AUTH_TOKEN`, then `DURABLE_WORKFLOW_TOKEN` | none |
| Client token | `DURABLE_WORKFLOW_CLIENT_TOKEN` | `DURABLE_WORKFLOW_AUTH_TOKEN`, then `DURABLE_WORKFLOW_TOKEN` | none |
| Namespace | `DURABLE_WORKFLOW_NAMESPACE` | `DURABLE_WORKFLOW_RUNTIME_NAMESPACE` | `default` |
| Task queue | `DURABLE_WORKFLOW_TASK_QUEUE` | none | `default` |

`DURABLE_WORKFLOW_AUTH_TOKEN` is the token shared by both roles. The examples
and conformance scripts in this repository read their own `DW_*` variables.

## API conventions

- Options are a struct, never a variadic list. An operation that usually
  needs none has a short form and a `WithOptions` form, such as
  `CallActivity` and `CallActivityWithOptions`, `PrepareActivity` and
  `PrepareActivityWithOptions`, `RegisterWorkflow` and
  `RegisterWorkflowWithOptions`, or `ReplayExport` and
  `ReplayExportWithOptions`. New settings arrive as new struct fields.
- Durations are `time.Duration`.
- Closed sets of Server values are typed strings with constants, such as
  `dw.RunStatus`, `dw.ClosedReason` and `dw.TimeoutKind`. A newer Server can
  report a value that an older SDK doesn't name.
- `metrics.Recorder` and `payload.Protector` won't gain methods. Later
  capabilities arrive as optional interfaces detected with a type assertion.
- An identifier whose documentation starts a paragraph with `Experimental:`
  can change in a v1 minor release. Everything else keeps its meaning
  throughout v1.

See [Upgrading to v1](docs/upgrading-to-v1.md) for the changes since v0.33.

## Supported Go versions

The SDK supports the two most recent major Go releases, matching the Go
project's own [release policy](https://go.dev/doc/devel/release#policy).
Today that is Go 1.26 and Go 1.27.

- `go.mod` declares the older supported release (`go 1.26`). The SDK does not
  use language features or standard-library APIs newer than that release.
- CI runs vet, the race-enabled tests and the golden vectors on both supported
  releases.
- When a new major Go release ships, CI adds it, and a later SDK release raises
  the `go` directive to drop the release that left Go's support window. That
  change is recorded in the changelog.
- The Go version floor follows this policy, never a dependency: the core
  module has no third-party dependencies.
- Raising the `go` directive when a Go release leaves the upstream support
  window happens in a minor release and is not a breaking change. The next
  one follows Go 1.28 (expected February 2027), after which the SDK supports
  Go 1.27 and 1.28.

## Modules and versions

The repository publishes one core module and several companion modules. Each
module has its own tag sequence, `<directory>/vX.Y.Z` for companions and
`vX.Y.Z` for the core. All of them support the same Go versions as the core,
except the Laravel Go integration, which needs Go 1.27.

| Module | Path | Version plan |
| --- | --- | --- |
| Core | `go.durable-workflow.com/sdk` | v1 from v1.0.0. The module path stays without a `/v2` suffix throughout v1. |
| Test helpers | `go.durable-workflow.com/sdk/workflowtest` | v1.0.0 with the core, requiring core v1.0.0. A new pinned CLI is a minor release. |
| Payload keyring | `go.durable-workflow.com/sdk/payloadcrypto` | Stays v0 and cuts a minor release requiring core v1.0.0. The protected payload format it writes is fixed by the shared fixture, whatever the module version. It moves to v1 once its API has seen production use. |
| OpenTelemetry metrics | `go.durable-workflow.com/sdk/otel` | Stays v0 and cuts a minor release requiring core v1.0.0. Its instrument names and labels already follow the core's metric contract. |
| Workflow vet analyzer | `go.durable-workflow.com/sdk/analyzer` | Stays v0. It doesn't import the core, and it reads the v1 API's workflow operations. |
| Laravel Go integration | `go.durable-workflow.com/sdk/integrations/laravel` | Stays v0 while Laravel Go itself is before v1.0. |

The harnesses under `scripts/conformance` are separate modules too. They pin
the exact SDK release they qualify and are never tagged.

## Development

### In-process workflow tests

Register a workflow and its activity fakes in a fresh `worker.Registry` for
each test. Run the workflow through the worker's replay engine with an explicit
start time. Sequential timers jump to their scheduled time on a virtual clock.
Remote and local activities run their fakes, which must succeed.

```go
run, err := worker.RunWorkflowInProcess(t.Context(), &registry, flow, input, start)
if err != nil {
    t.Fatal(err)
}
if err := worker.ReplayExport(t.Context(), &registry, run.History); err != nil {
    t.Fatal(err)
}
```

`run.Result` is the typed result. Save `run.History` to a JSON file for offline
replay, or collect a directory of histories and pass it to `ReplayDirectory`.
Both replayers verify portable history envelopes before running workflow code.
Pass `ReplayOptions.SigningKey` to `ReplayExportWithOptions` to require a
valid signature on a portable export. A recorded activity failure exposes its ordered portable causes through
`ActivityError.Causes`. `ActivityError.Cause` carries the application failure
with its original type, retry decision, and details.

Replay compares the arguments of each activity, local activity and signal to
another workflow with the recorded ones. After you rename a field of the
workflow's input, an open run reads the field as empty and would give its next
activity an empty value:

```text
The arguments of activity "charge" (step 1) differ from the recorded ones (recorded -> now):
  [0].amount: 4200 -> 0
```

If you changed the arguments on purpose, accept it by naming the activity or
the signal: `worker.ReplayOptions{AcceptChangedArguments: []string{"charge"}}`.
The order of map keys doesn't matter, a null field equals a missing one, and
`2` equals `2.0`. `ReplayOptions.ArgumentsNotCompared` is called for each step
whose recorded arguments can't be read.

A running worker compares them as well. By default it fails the workflow task
with `activity_identity_mismatch`, and the Server holds the run until you deploy
code that passes the recorded arguments and repair the run. The error names the
places that differ, never the values. `Config.ChangedArguments` can be
`worker.ChangedArgumentsWarn`, which logs the step once and goes on with the
recorded result, or `worker.ChangedArgumentsOff`.

When the workflow returns an error, the harness returns that error and a
failed history. Replaying it verifies the recorded failure type, message,
retry decision, and details.
Successful activities with default options and sequential timers are supported.
A missing fake, a failed fake, or an unsupported command returns an error with
the incomplete history recorded so far. Save that prefix for inspection.
Offline replay requires a complete history.

### Repository checks

```sh
gofmt -l .
go vet ./...
go test -race ./...
scripts/ci/check-dependency-budget.sh
```

See [CONTRIBUTING.md](CONTRIBUTING.md) for the review and fixture rules.

## Security

See [SECURITY.md](SECURITY.md).

## License

[MIT](LICENSE)
