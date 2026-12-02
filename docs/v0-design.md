# Go SDK v0 design

This record defines the proposed v0 API and replay boundaries for [the prototype qualification plan](https://github.com/durable-workflow/sdk-go/issues/1). Shared contract additions need review in their owning repositories before v0 advertises them. The qualification plan tracks the evidence required for preview.

## 1. Product posture and ownership

Keep Go an owned prototype until it qualifies for preview and the maintainers record the demand and ownership required by the SDK breadth policy. The sdk-go maintainer owns the prototype, conformance, and qualification. Document the demand as a concrete user need, such as a Go application that needs to host workflows or activities in the same process. The need for an example alone is insufficient evidence of adoption demand. Go users should be able to consume the published protocol throughout the prototype phase. [SDK breadth policy](https://durable-workflow.com/docs/2.0/sdk-neutrality/#official-sdk-breadth-policy)

## 2. Execution model

Replay every task from the start with a fresh dispatcher. The dispatcher owns a workflow coroutine and the coroutines for SDK-controlled combinators. Expose typed futures with `Get`, `Select`, `All`, and `Parallel` in v0. Defer a general workflow goroutine API. The dispatcher controls when each branch runs and gives each branch an identity based on its authored order. History determines recorded winners and cancellations. At a task boundary, suspended coroutines unwind at SDK yield points and the dispatcher joins them. The prototype fixtures define ordering for simultaneous readiness, child cancellation, and condition reevaluation. Defer caching until measurements on representative long histories justify it. [Dispatcher and replay](https://github.com/durable-workflow/sdk-go/issues/4)

## 3. Context

Give workflow code a distinct `workflow.Context` with a replay-safe clock, durable cancellation, and workflow-scoped values. Activities and external client calls use the standard library's `context.Context`. Signal and update handlers inherit workflow values. Query handlers and update validators receive read-only context types that expose observations and values without command methods. A compile-time test should show that a read-only context cannot be passed to an operation that emits commands. The distinct types prevent passing the workflow context to an ambient-clock API by accident. [Replay-safe clock](https://github.com/durable-workflow/.github/issues/215)

## 4. Watchdog

Measure the time spent running workflow code between SDK yield points, excluding codec work. After the diagnostic threshold, report the workflow and branch with the available stack. While a task still has time to report safely under a healthy lease, the threshold only produces diagnostics. Before that reporting budget expires, fence the attempt against completion and request cooperative teardown and recoverable task failure. Debugger mode may suppress watchdog diagnostics. Lease fencing remains in force. Go cannot forcibly stop a goroutine blocked in user code. The non-yielding fixture must therefore prove that the execution host can be recycled and the run recovered. Preview qualification requires that proof as well as clean teardown for yielding workflows. [Dispatcher and watchdog](https://github.com/durable-workflow/sdk-go/issues/4)

## 5. Typed references and registration

Give workflows, activities, signals, queries, and updates kind-specific typed references built around `Ref[In, Out]`. Require an explicit wire name, a single input struct, and a result type. Use a unit type for operations without a result. Methods, closures, and instantiated generic functions can register with an explicit name. A per-worker registry rejects missing names and collisions, preserves the original registration on failure, and prevents a worker with a failed registration from polling. Collision errors report both registration sites. Separate dynamic string calls let Go orchestrate an operation whose type lives in another SDK. Wire names remain stable across Go package renames and compiler changes. [Typed registration](https://github.com/durable-workflow/sdk-go/issues/3)
