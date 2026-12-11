# Durable Workflow for Laravel Go: integration design

This is the design of `go.durable-workflow.com/sdk/integrations/laravel`, the Durable Workflow
integration for [Laravel Go](https://laravel.com/go/docs). It also sets the bar that every Laravel
integration should meet, and it measures the PHP and Rust integrations against that bar.

**Status:** design proposal for review. Nothing here is implemented yet.

**Inputs and conventions**

- **Laravel Go v0.1.0** (beta, released 2 December 2026). Claims about it cite the framework source
  at [`laravel/go-framework@v0.1.0`](https://github.com/laravel/go-framework/tree/v0.1.0). That
  repository is the source of the `go.laravel.com` module. Claims also cite its documentation at
  [laravel.com/go/docs](https://laravel.com/go/docs), which ships the same Markdown in the module's
  `docs/` directory, and the application skeleton at
  [`laravel/go@1810b09`](https://github.com/laravel/go/tree/1810b091ebfab8a12931ba76a30d1e18017296e9).
- **Unverified claims** are marked **(unverified)**. They could not be checked against source or
  documentation, and [§8](#8-unverified-claims) collects them.
- **The core Go SDK** is a pre-release prototype (see the [README](../README.md)). Examples use
  the core API on `main`:
  - name-only typed references from the root package: `Workflow[In, Out](name)`,
    `Activity[In, Out](name)`, `Signal[In](name)`, `Query[In, Out](name)`,
    `Update[In, Out](name)` and the result type `Unit`;
  - handlers bound separately, in a `*worker.Registry`, with `worker.RegisterWorkflow`,
    `RegisterActivity`, `RegisterSignal`, `RegisterQuery` and `RegisterUpdate`;
  - `workflow.Context` for workflow, signal and update handlers, and `workflow.ReadOnlyContext`
    for queries;
  - `client.Start` with `client.StartOptions`, for the facade in §5.6.

  Every input type is one struct. The workflow-side commands are not on `main` yet: running an
  activity, durable timers, and the `Get`, `Select`, `All` and `Parallel` futures of the v0
  design. Examples write them as `workflow.ExecuteActivity`, `workflow.ActivityOptions` and
  `worker.ActivityInfo`, each marked `// pending core API`, and their final names come from the
  core. [§5.15](#515-what-the-integration-needs-from-the-core-sdk) lists what this design needs
  from the core SDK.
- **The core v0 design.** [`docs/v0-design.md`](v0-design.md) specifies kind-specific typed
  references built around `Ref[In, Out]`, explicit wire names, one input struct, a unit type for
  operations without a result, and dynamic string calls for types that live in another SDK. It
  gives workflow code a distinct `workflow.Context`, while activities use `context.Context`.
  Shutdown uses `Stop(ctx)`, which drains. Tests use the worker's own engine and a pinned
  `dw server:start-dev`. This design builds on those decisions.
- **Package aliases.** Examples import the core root package `durableworkflow` as `dw`, and the
  core's `go.durable-workflow.com/sdk/workflow` and `worker` packages under their own
  names. A file that also needs Laravel Go's `go.laravel.com/workflow` imports it as
  `lgworkflow`. Files in `workflows/` that import only Laravel Go's package keep the name
  `workflow`. Examples import this integration under its package name, `dwlaravel`.

## Summary

- **Installation** follows the Laravel Go way: `go get`, then one entry in
  `laravel.Options.Packages`. An optional installer makes both edits and wires local development.
- **Same mental model in Go, PHP and Rust.** All three integrations use the same
  `DURABLE_WORKFLOW_*` variables and defaults, the shared task queue `default`, unbounded workflow
  timeouts, the `durable-workflow:work` worker command and the same startup line. They have the
  same verbs (start, start once, signal, query, update, cancel), signed signal links, and a test
  fake that speaks the framework's own assertion vocabulary.
- **Typed, explicitly named definitions.** Workflows and activities are typed references with
  explicit wire names. Their handlers are registered in `durable.Register`, as jobs are listed in
  `jobs.All`, and a generator adds each new one. A workflow or activity in PHP or Rust is the same
  kind of reference, with no Go handler registered.
- **Zero-config local development.** With `dw server:start-dev` running, a new application
  needs no `.env` edits, and `laravel dev` runs the Durable Workflow worker beside the server and
  the queue worker.
- **Coexistence with Laravel Go's own workflows.** The two use no shared names, and either can
  start or resume the other. Laravel Go's workflows suit processes that live inside one Go
  application. Durable Workflow is for processes that cross applications or languages, or that
  need child workflows, signals, queries and updates, versioning, or a run history and UI.
- **Gaps in PHP and Rust.** Measured against the same bar, they have ten gaps that matter, filed
  as [sdk-php #571–#576 and sdk-rust #405–#408](#tracked-gaps).

## 1. What "a joy to use" means

Each item is a statement that a person or a test can check. Each language expresses it in its
own framework's style. It is the same promise in all three. The language columns show the
target for each integration. [§4](#4-gap-table-go-php-and-rust) shows where each one stands
today.

| # | The bar | Go (Laravel Go) | PHP (Laravel) | Rust (Laravel for Rust) |
| --- | --- | --- | --- | --- |
| 1 | **One-step install.** One package-manager command, plus the framework's own registration step. Nothing is copied by hand. | `go get …`, plus one `Packages` entry, which Laravel Go always requires ([packages.md](https://laravel.com/go/docs/packages#installing-a-package)) | `composer require durable-workflow/sdk`; the provider is auto-discovered | `cargo add durable-workflow-laravel`, plus the provider line |
| 2 | **Zero-config local development.** With `dw server:start-dev` running, a new application starts workflows and runs a worker without `.env` edits. | Same as PHP | Defaults match the dev server, including its local token | Same |
| 3 | **The development loop includes the worker** and restarts it when the code changes. | `laravel dev` | `composer run dev` | Its development runner |
| 4 | **Definitions are registered the framework's way**, and a forgotten registration is reported, not silent. | A `durable.Register` function and a `make` generator that appends to it, as `make:job` appends to `All` | Directory discovery, as for listeners and commands | Provider callback |
| 5 | **Explicit, typed names.** Wire names are written down and never derived from class or function names. Mistakes fail at compile time or at startup. | `dw.Workflow[CheckoutInput, Receipt]("orders.checkout")`, a typed reference, with the handler bound by `worker.RegisterWorkflow` | `#[Workflow('orders.checkout')]` | `register_typed_workflow("orders.checkout", …)` |
| 6 | **One call from a controller** to start, start once, signal, query, update or cancel a workflow, including one implemented in another language. | `dwlaravel.Start(r, …)` | facade | `Inject<DurableWorkflow>` |

The other six items describe one experience that each language delivers in its own syntax:

7. **Signed links for human approval** that are safe against mail scanners and double clicks.
8. **One worker command**, `durable-workflow:work`, with the same flags and the same startup line.
   It drains on `SIGTERM`, and one bad workflow never stops it.
9. **Testing in the framework's style.** A fake for controller tests, workflow code run
   in-process, and an opt-in harness on a real runtime. A test never reaches a runtime by
   accident.
10. **Clear errors at startup.** An invalid setting stops the application and names the
    variable. An unreachable runtime, a refused credential, a missing namespace and a duplicate
    or missing registration each give one line that says what to do.
11. **One mental model.** The same variables, defaults, verbs, command, fake vocabulary and
    failure semantics in every language.
12. **Honest positioning** beside the framework's own workflow feature.

The gap table in [§4](#4-gap-table-go-php-and-rust) measures each integration against all twelve.

## 2. Laravel Go: what the integration plugs into

- **Applications.** A Laravel Go application is a Go module that is always named `app`, and it
  needs Go 1.27 or later ([installation.md](https://laravel.com/go/docs/installation)).
  `bootstrap/app.go` returns the application's `laravel.Options`
  ([`bootstrap/app.go`](https://github.com/laravel/go/blob/1810b091ebfab8a12931ba76a30d1e18017296e9/bootstrap/app.go)).
- **Packages are the provider mechanism.** A package is any type with
  `Register(app *laravel.Registrar) error`, listed in `laravel.Options.Packages`
  ([`package.go:40`](https://github.com/laravel/go-framework/blob/v0.1.0/package.go#L40),
  [packages.md](https://laravel.com/go/docs/packages#the-register-method)). The `Registrar` has
  a method for each application option, including `Env`, `Config`, `Services`, `Web`, `API`,
  `Bare`, `Commands`, `Jobs`, `Workflows`, `Views` and `Ticks`
  ([packages.md](https://laravel.com/go/docs/packages#what-a-package-can-add)).
  - Installation is two explicit steps, `go get` and listing the package, so that "every package
    your application loads" is visible in one place
    ([packages.md](https://laravel.com/go/docs/packages#installing-a-package)).
  - An error from `Register` stops the application from starting.
  - `Register` may be called more than once on the same value, so it must assign its settings
    rather than append to them
    ([packages.md](https://laravel.com/go/docs/packages#checks-at-startup)).
- **Configuration** comes from the environment and from code, not from published config files.
  A package reads `app.Env()` and lets `New` take `func(cfg *Config)` changes. A variable that
  doesn't parse stops startup, and the error names it
  ([packages.md](https://laravel.com/go/docs/packages#configuration)). `APP_ENV` defaults to
  `production` when it is unset
  ([`config/config.go:286`](https://github.com/laravel/go-framework/blob/v0.1.0/config/config.go#L286)).
- **Services** are found by type. `laravel.ServicesOf[T](ctx)` backs a package's `From(ctx)`
  helper ([`laravel.go:763`](https://github.com/laravel/go-framework/blob/v0.1.0/laravel.go#L763),
  [packages.md](https://laravel.com/go/docs/packages#services)).
- **Commands.** A command has a `Name`, a `Description`, a `Run(ctx, *console.Console)` method
  whose `ctx` carries the application, and optional `Flags(*flag.FlagSet)`.
  - Long-running commands return `LongRunning() bool` so they don't hold one trace span open
    forever.
  - `WithTicks() bool` runs the application's ticks in the command.
  - `Signals() []os.Signal` traps shutdown signals instead of cancelling `ctx`
    ([console.md](https://laravel.com/go/docs/console#handling-signals)).
  - Package commands start with the package's name
    ([packages.md](https://laravel.com/go/docs/packages#commands)).
  - `make:command` and `make:job` write a file and add it to the `All` list
    ([console.md](https://laravel.com/go/docs/console#writing-commands)).
- **Local development.** `laravel dev` runs the server, a queue worker and Vite, and rebuilds
  them when a `.go` file or `.env` changes
  ([development.md](https://laravel.com/go/docs/development)). The skeleton's `package.json`
  runs those three processes with `concurrently` and `nodemon`
  ([`package.json:5-8`](https://github.com/laravel/go/blob/1810b091ebfab8a12931ba76a30d1e18017296e9/package.json#L5-L8)).
  [Laravel CLI 0.4.0](https://github.com/laravel/cli-releases/releases/tag/v0.4.0) (the Linux
  x86-64 release binary, checked against its release SHA-256) runs `npm run dev` for
  `laravel dev` on the pinned skeleton's project files. This proves the CLI dispatch only.
  Starting and stopping the Durable Workflow worker from that script is an integration
  acceptance check ([§8](#8-unverified-claims)).
- **Tests.**
  - Each `laraveltest.New(t, bootstrap.Options())` builds a fresh application. The skeleton's
    `tests.New` sets `APP_ENV=testing`, `QUEUE_CONNECTION=sync` and `WORKFLOW_STORE=memory`
    ([`tests/tests.go`](https://github.com/laravel/go/blob/1810b091ebfab8a12931ba76a30d1e18017296e9/tests/tests.go)).
  - First-party fakes get the test handle from `client.Context()` through
    `go.laravel.com/internal/fake`
    ([`workflowtest/workflowtest.go:88`](https://github.com/laravel/go-framework/blob/v0.1.0/workflowtest/workflowtest.go#L88)).
    A third-party package can't import that package, so this integration's fake takes `t`
    explicitly, as `queuetest.Attempt(t, ctx, job)` already does.
- **Generic methods.** Laravel Go's API uses Go 1.27 generic methods, for example
  `func (r *Run) Step[T any]` and `func (f *Fake) AssertStarted[W any]`
  ([`workflowtest.go:139`](https://github.com/laravel/go-framework/blob/v0.1.0/workflowtest/workflowtest.go#L139)).
  The integration can use them too. The core SDK, which supports Go 1.26, cannot.
- **Signed URLs.** The framework provides `urls.TemporarySignedRoute`, the
  `middleware.ValidateSignature` middleware and `middleware.ThrottlePerMinute`
  ([urls.md](https://laravel.com/go/docs/urls#signed-urls)).

## 3. Laravel Go's own durable workflows

### How they are defined, persisted and resumed

- **Definition.** A workflow is a struct whose JSON-tagged fields are its input, with a
  `Handle(run *workflow.Run)` method that returns an error, or a value and an error. It is
  listed in `workflows.All` and passed as `laravel.Options.Workflows`
  ([workflows.md: Setup, Defining workflows](https://laravel.com/go/docs/workflows#defining-workflows)).
- **Name.** The name is the package path and the type, such as `app/workflows.Checkout`,
  unless the type has a `WorkflowName()` method
  ([`workflow/workflow.go:230`](https://github.com/laravel/go-framework/blob/v0.1.0/workflow/workflow.go#L230)).
- **Advancing.** Each advance of a run is a queued job on the application's existing queue
  workers, the job `laravel.workflow.advance`
  ([`workflow/advance.go:370`](https://github.com/laravel/go-framework/blob/v0.1.0/workflow/advance.go#L370)).
  `Handle` replays from the top and returns each recorded step result. A sleep, a wait or a
  retry backoff suspends the run and queues a delayed job
  ([How a run advances](https://laravel.com/go/docs/workflows#how-a-run-advances)).
- **Persistence.** The `database` store keeps runs in five tables in the application's
  database, created by a `workflow.CreateTables` migration. Tests use the `memory` store, and
  other stores can implement `workflow.Store`
  ([The workflow tables](https://laravel.com/go/docs/workflows#the-workflow-tables),
  [Writing a store](https://laravel.com/go/docs/workflows#writing-a-store)).
- **Steps.**
  - `run.Step` and `run.Do` run a step. By default a step gets three tries, with backoffs of
    10 seconds and then 1 minute.
  - A step has a timeout, and `workflow.Fatal` and `workflow.RetryAfter` control its retries.
  - `run.Go` runs steps in parallel on the current worker. Fan-out across workers uses job
    batches ([Steps](https://laravel.com/go/docs/workflows#steps),
    [Parallel steps](https://laravel.com/go/docs/workflows#parallel-steps)).
- **Waiting.**
  - Typed tokens (`workflow.Token[T]`) work with `WaitFor`, `WaitWithin` and inboxes. An inbox
    allows at most 1,000 reads per run.
  - `ClaimToken` keeps early resumes.
  - `ResumeURL` and `WebhookURL` build signed URLs served at `/_workflow/resume`
    ([Waiting and resuming](https://laravel.com/go/docs/workflows#waiting-and-resuming),
    [`workflow/url.go:23-24`](https://github.com/laravel/go-framework/blob/v0.1.0/workflow/url.go#L23-L24)).
  - The resume URL answers `GET` and `POST` by resuming the run. Only `HEAD` resumes nothing,
    and the docs warn that a mail scanner with the link can resume the run
    ([Resume URLs](https://laravel.com/go/docs/workflows#resume-urls)).
- **Starting.**
  - `workflow.Start(r, w)` and `workflow.StartOnce(r, key, w)` start a run.
  - A start inside `db.Transaction` waits for the commit.
  - Context values, such as the tenant, are restored on every advance
    ([Starting runs](https://laravel.com/go/docs/workflows#starting-runs)).
- **Inspection.** `workflow.Find` returns a `RunInfo`. The `workflow:list`, `workflow:show`,
  `workflow:retry`, `workflow:cancel`, `workflow:recover` and `workflow:prune` commands work with
  runs, and `--json` gives JSON output. Runs dispatch events and tracing spans
  ([Inspecting and cancelling runs](https://laravel.com/go/docs/workflows#inspecting-and-cancelling-runs)).
- **Testing.** The tools are the `workflowtest.New` fake, `workflowtest.Start`, `client.Travel`
  and `WithStep` ([Testing](https://laravel.com/go/docs/workflows#testing)).
- **Changing code with runs in flight.** Steps are matched by name. To rewrite the flow, "write
  a new workflow type, and keep the old one until its runs finish"
  ([Changing a workflow with runs in flight](https://laravel.com/go/docs/workflows#changing-a-workflow-with-runs-in-flight)).

This is a well-made feature, and for a process that lives inside one Go application it needs
nothing else: no extra process, no extra service, and transactional starts.

### What Laravel Go workflows don't do (v0.1.0)

- **Cross-service work.** A step is a Go function in this application's process. To work in
  another service, a step makes an HTTP call, and a token or webhook resume brings the answer
  back. Tasks are never routed to another application's workers.
- **Polyglot, other languages.** Workflows and steps are Go only, and values are the
  application's own JSON-encoded Go types.
- **A separate server.** There is none, by design. State lives in the application's database or
  a custom store, and the application's queue workers advance the runs. That is a strength for
  one application, and a limit when several applications share a process.
- **Child workflows, queries, updates and continue-as-new.** The exported `workflow` API has
  none of these. The checked v0.1.0 functions are `Start`, `StartOnce`, `Resume`, `Find`,
  `WaitingFor` and `Cancel`, and the `Run` methods are `Step`, `Do`, `Go`, `Sleep`, `SleepUntil`,
  `WaitFor`, `WaitWithin`, `NewToken`, `Inbox` and `SetAttribute`. When an inbox reaches its
  1,000-read limit, the docs say to "hand a longer conversation to a new run".
- **Versioning.** There is no patch API. Changes follow the step-name rules, or become a new
  workflow type.
- **Run history and UI.** History is available through `workflow:show`, `workflow:list`,
  `RunInfo` JSON and tracing spans. The docs describe no web UI **(unverified beyond the docs)**.
- **Long-step heartbeats and checkpoints.** A step has a timeout and tries, but no heartbeat or
  progress-checkpoint API.

## 4. Gap table: Go, PHP and Rust

The published baselines are [PHP SDK 3.45.1](https://github.com/durable-workflow/sdk-php/releases/tag/3.45.1)
and [Laravel for Rust 0.4.0](https://github.com/durable-workflow/sdk-rust/releases/tag/durable-workflow-laravel-0.4.0).
The Go column describes the planned integration.

| Element | Go (this design) | PHP Laravel bridge today | Rust Laravel integration today | Gap and issue |
| --- | --- | --- | --- | --- |
| Install | `go get` and one `Packages` entry. An optional installer makes both edits | `composer require durable-workflow/sdk`. The provider and facade are auto-discovered, and `vendor:publish` publishes the config | `cargo add durable-workflow-laravel` adds the adapter and its re-exported core SDK | Rust re-export shipped in 0.4.0 (sdk-rust#405) |
| Defaults for `dw server:start-dev` | Same defaults and credential rule as PHP and Rust (§5.3) | The local Laravel environment supplies `dev-token` for a loopback runtime. Authentication errors name the credential variable | The local Laravel environment does the same. The default queue is `default` | Shipped in PHP 3.42.0 (sdk-php#575) and Laravel for Rust 0.4.0 (sdk-rust#396, #406) |
| Worker in the dev loop | `laravel dev` runs and restarts it (§5.8) | The guide starts the Artisan worker as its own process | The guide starts `laravel durable-workflow:work` as its own process | Qualified on a fresh CLI 0.5.1 scaffold in [SDK Go #94](https://github.com/durable-workflow/sdk-go/pull/94) |
| Env and config names | Same keys as Rust (§5.3) | `DURABLE_WORKFLOW_*`, including `POLL_TIMEOUT_SECONDS` and `WORKER_ID` | `DURABLE_WORKFLOW_*`, with `SERVER_URL` and `RUNTIME_NAMESPACE` fallbacks | PHP environment and worker flags shipped in 3.42.0 (sdk-php#573) |
| Registration | `durable.Register` with `make` generators. Duplicates and non-struct inputs are refused | Opt-in discovery of attributed handlers, explicit `handlers`, and optional warnings for omitted attributed classes | `.worker(\|worker, app\| …)` callback. Duplicates are refused | PHP discovery shipped in 3.42.0 (sdk-php#574, #556) |
| Explicit, typed names | Typed `Ref[In, Out]` with explicit names, one input struct | Attribute names. Untyped arrays in, `array` out | Explicit names. Typed registration, positional inputs (sdk-rust#386) | Covered by sdk-rust#386 |
| Start from a controller | `dwlaravel.Start(r, ref, in)`, with the same refs for workflows in other languages | Starts a registered PHP class or a workflow by type name in another language | `start("type", input)` with any type | PHP starts by type from 3.42.0 (sdk-php#572) |
| Start once (double submit) | `dwlaravel.StartOnce` | `WorkflowStartOptions(duplicatePolicy: 'use-existing')` | `start_once` returns the active run for a duplicate ID of the same type | Rust support shipped in 0.4.0 (sdk-rust#407) |
| Signal, query, update, cancel | Package functions (§5.6) | The Laravel client and facade also address workflows by ID | `signal`, `query`, `update` and `cancel` on the facade | PHP ID-based operations shipped in 3.42.0 (sdk-php#572) |
| Signed signal URLs | Parity with Rust, with routes registered automatically (§5.9) | `signalUrl` generates a signed confirmation link with a deduplicated form submission | `signal_url` and `signal_url::routes`: `GET` confirms, `POST` sends once, `501` without request-key deduplication | PHP support is in the published guide (sdk-php#571) |
| Worker command | `durable-workflow:work`, same flags | `durable-workflow:work` with `--queue`, `--poll-timeout` and `--worker-id`. `durable-workflow:worker` is an alias | `durable-workflow:work` with the same flags | The PHP command and alias shipped in 3.42.0 (sdk-php#573) |
| Startup line | Same line as PHP | "Registered and polling: runtime=… namespace=… queue=… workflows=[…] activities=[…] credential_role=…" | Namespace, queue, and sorted workflow and activity names | Rust startup detail shipped in 0.4.0 (sdk-rust#390) |
| Worker resilience | One bad task fails, and polling continues | Keeps polling after a rejected workflow command | Not checked here | PHP fix tracked in sdk-php#569 |
| Graceful shutdown | Drains within `SERVER_SHUTDOWN_TIMEOUT`. A second signal stops at once | `ext-pcntl` signals. A held activity delivery is left unstarted on shutdown as of PHP 3.45.1 (sdk-php#611) | Ctrl+C or `SIGTERM` drains current tasks | Go integration drain still needs acceptance proof |
| Activities using framework services | The activity `ctx` carries the application, as a job's does (§5.7) | The container builds handler classes, with constructor injection | `LaravelWorkerExt` gives registered activities a Laravel service scope on each attempt | Rust support shipped in 0.4.0 (sdk-rust#408) |
| Test fake | `dwlaraveltest.New(t, client)` with Laravel Go's `AssertStarted` vocabulary | `DurableWorkflow::fake()` with `assertWorkflowStarted`, `assertSignalSent` and more | `DurableWorkflow::fake(&app)` with `assert_workflow_started` and more | None |
| Workflow code in tests | `dwlaraveltest.Run`, with stubs for activities this worker doesn't register | `WorkerTestHarness` (core) | `WorkflowEnvironment` (core) | None, but the guides should point to it |
| Accidental runtime calls in tests | Refused under `APP_ENV=testing` unless a test opts in | Possible, if `.env` points at a runtime | Possible | Follow-up after the Go integration proves the rule |
| Default workflow timeouts | Unset so Server policy applies | Unset so Server policy applies | Unset so Server policy applies | PHP sdk-php#576 and Rust sdk-rust#404 |
| Default task queue | `default` | `default` | `default` from Laravel for Rust 0.4.0 | Tracked in .github#527 |
| Startup errors | All of these, plus unreachable runtime, credential and namespace messages (§5.11) | Unsupported Laravel or PHP refused; bad URL type refused; empty handlers refused | Config validated at boot; empty or duplicate registrations refused | Unreachable and `401` messages: #575 and #406 |
| Option names | `dwlaravel.ID`, `Queue`, `ExecutionTimeout` | `workflowId:`, `taskQueue:`, `executionTimeoutSeconds:` | `.id()`, `.queue()`, `.execution_timeout_seconds()` | The concepts and defaults match, and the spelling follows each language. Mapping table in §5.6 |
| Coexistence docs | §5.13, to become a "Coming from Laravel Go workflows" guide | [Laravel adoption](https://durable-workflow.com/docs/laravel-adoption/) covers embedded v2 and service mode | [Coming from Laravel workflows](https://github.com/durable-workflow/sdk-rust/blob/main/docs/coming-from-laravel-workflows.md) | Go docs page, with this integration |

<a id="tracked-gaps"></a>
**Published parity work**

| Release evidence | Issues |
| --- | --- |
| [PHP 3.42.0 release notes](https://github.com/durable-workflow/sdk-php/releases/tag/3.42.0) | Starts by type and operations by ID (sdk-php#572), worker command and options (#573), handler discovery (#574), and development credentials (#575) |
| [PHP 3.45.1 Laravel guide](https://github.com/durable-workflow/sdk-php/blob/3.45.1/docs/portal/frameworks/laravel.md) | Signed signal URLs (sdk-php#571) and Server-managed workflow timeout defaults (#576) |
| [Laravel for Rust 0.4.0 release notes](https://github.com/durable-workflow/sdk-rust/releases/tag/durable-workflow-laravel-0.4.0) | Re-exported SDK (sdk-rust#405), development credentials (#406), `start_once` (#407), and Laravel-scoped activities (#408) |

Related issues:

- sdk-rust #386–#391 and #396
- sdk-php #548–#552, #556, #557 and #569
- .github #527–#532
- docs #657–#659 and #662

## 5. The Laravel Go integration

### 5.1 Module and packages

| Path | Contents |
| --- | --- |
| `go.durable-workflow.com/sdk/integrations/laravel` | A separate module, with its own `go.mod`. Package `dwlaravel`: the package type, config, facade functions, the worker command, signal URLs and generators |
| `…/integrations/laravel/dwlaraveltest` | The test fake, the in-process runner and the dev-server harness |
| `…/integrations/laravel/cmd/install` | The optional installer (§5.2) |

It is a separate module for three reasons:

- The core module allows no third-party dependencies (see [AGENTS.md](../AGENTS.md)), and this
  module requires `go.laravel.com`.
- Laravel Go needs Go 1.27, while the core supports 1.26 and 1.27.
- Laravel Go is pre-1.0 and changes often (§5.14).

Releases are tagged `integrations/laravel/vX.Y.Z`.

The package is named `dwlaravel`, not `laravel`, because applications already import
`go.laravel.com` as `laravel`. It is not named `durableworkflow` either, because that is the core
package's name. The pattern follows Go adapter packages such as `otelhttp`. Examples import it as
`dwlaravel "go.durable-workflow.com/sdk/integrations/laravel"`.

### 5.2 Install

**Manual, the Laravel Go way (two steps):**

```shell
go get go.durable-workflow.com/sdk/integrations/laravel@latest
```

```go
// bootstrap/app.go
import (
	dwlaravel "go.durable-workflow.com/sdk/integrations/laravel"
	laravel "go.laravel.com"

	"app/durable"
)

func Options() laravel.Options {
	return laravel.Options{
		// ...
		Packages: []laravel.Package{
			dwlaravel.New(durable.Register),
		},
	}
}
```

**Optional installer (one command):**

```shell
go run go.durable-workflow.com/sdk/integrations/laravel/cmd/install@latest
```

The installer runs from the application's directory, and its changes are idempotent:

1. It runs `go get` for the module.
2. It creates `durable/durable.go` with an empty `Register` function,
   `func Register(r *worker.Registry) error { return nil }`, for the generators to append to.
3. It adds `dwlaravel.New(durable.Register)` to `Packages` in `bootstrap/app.go`, through a `go/ast`
   edit that leaves the rest of the file unchanged. If `Packages` is written in a form it can't
   edit safely, it prints the line to add instead.
4. It adds the `DURABLE_WORKFLOW_*` keys to `.env.example`, commented with their defaults, and
   to `.env`.
5. It adds a `dev:workflow` script to `package.json` and adds it to the `dev` script's
   `concurrently` list (§5.8).

It prints each change, and `--dry-run` shows them without writing. The result is the same
explicit wiring a person would write. The installer only saves the typing, in the same way that
`make:command` adds to `commands.All`.

### 5.3 Configuration and environment

Configuration is the `dwlaravel.Config` type, filled from the environment at the top of
`Register` and then changed by any functions passed to `New`
([packages.md: Configuration](https://laravel.com/go/docs/packages#configuration)):

```go
dwlaravel.New(durable.Register, func(cfg *dwlaravel.Config) {
	cfg.TaskQueue = "orders"
	cfg.Worker.MaxConcurrentActivities = 8
})
```

The variables and defaults are the same as in PHP and Rust. The first name in each row is
canonical and wins over the aliases after it, and an empty value counts as unset
([durable-workflow/.github#621](https://github.com/durable-workflow/.github/issues/621)):

| Variable | Default | `Config` field | PHP | Rust |
| --- | --- | --- | --- | --- |
| `DURABLE_WORKFLOW_SERVER_URL`, then `DURABLE_WORKFLOW_RUNTIME_URL` | `http://localhost:8080` | `RuntimeURL` | ✓ (no fallback) | ✓ |
| `DURABLE_WORKFLOW_NAMESPACE`, then `DURABLE_WORKFLOW_RUNTIME_NAMESPACE` | `default` | `Namespace` | ✓ (no fallback) | ✓ |
| `DURABLE_WORKFLOW_TASK_QUEUE` | `default` | `TaskQueue` | ✓ | ✓ after #396 |
| `DURABLE_WORKFLOW_AUTH_TOKEN`, then `DURABLE_WORKFLOW_TOKEN` | none, but see the `dev-token` rule | `Token` | ✓ | ✓ |
| `DURABLE_WORKFLOW_CLIENT_TOKEN` | none | `ClientToken` | ✓ | ✓ |
| `DURABLE_WORKFLOW_WORKER_TOKEN` | none | `WorkerToken` | ✓ | ✓ |
| `DURABLE_WORKFLOW_POLL_TIMEOUT_SECONDS` | `5`, from 0 to 60 | `PollTimeout` | config only (#573) | ✓ |
| `DURABLE_WORKFLOW_REQUEST_TIMEOUT_SECONDS` | the SDK's 60 seconds | `RequestTimeout` | ✓ | ✓ |
| `DURABLE_WORKFLOW_WORKER_ID` | generated | `WorkerID` | none (#573) | ✓ |

**Rules**

- **Runtime URL.** `RuntimeURL` is the Server origin or the complete Cloud namespace runtime URL,
  without `/api`, as in PHP and Rust.
- **Credentials by process role.** The application's client uses `Token` or `ClientToken` and
  never receives `WorkerToken`. Only `durable-workflow:work` uses `WorkerToken`, so web processes
  can run without the worker credential.
  - PHP's `DURABLE_WORKFLOW_PROCESS_ROLE` and `DURABLE_WORKFLOW_PROCESS_TOKEN` are not adopted.
    The role follows from the command, as in Rust.
  - `Config`'s `String` and `LogValue` redact all three tokens.
- **The `dev-token` rule** is the same rule filed for PHP (#575) and Rust (#406). It applies
  only when all of these hold:
  - `APP_ENV` is `local`. Laravel Go defaults it to `production`.
  - The runtime URL's host is `localhost`, `127.0.0.1` or `::1`.
  - None of the token variables is set.

  The integration then uses `dev-token`, which is `dw server:start-dev`'s default token, and logs
  this once at info level. The value is public, and loopback only reaches a server on the same
  machine.
- **Invalid values stop startup.** An invalid value, such as a poll timeout of 61, a URL that
  isn't `http` or `https`, or an empty queue, stops the application. The error names the
  variable, through Laravel Go's environment error list.
- **Not a Laravel Go queue setting.** `DURABLE_WORKFLOW_TASK_QUEUE` names a Durable Workflow task
  queue. It has nothing to do with `QUEUE_CONNECTION` or `DB_QUEUE`, even though both default to
  `default`. The guide says so.

### 5.4 Defining workflows and activities

Definitions live in the application's `durable/` package, beside Laravel Go's own `workflows/`.
Each wire name is explicit, and each definition is a name-only typed reference. Handlers are
separate functions, registered in `durable.Register` (§5.5). A workflow or activity that another
language implements is the same kind of reference: this worker just registers no handler for it.

```go
// durable/checkout.go
package durable

import (
	"context"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/workflow"
	"go.laravel.com/model"

	"app/models"
	"app/services"
)

type CheckoutInput struct {
	OrderID int64 `json:"order_id"`
}

type Invoice struct {
	OrderID    int64 `json:"order_id"`
	TotalCents int64 `json:"total_cents"`
}

type RenderedInvoice struct {
	Path string `json:"path"`
}

type Receipt struct {
	PDFPath string `json:"pdf_path"`
}

var (
	Checkout   = dw.Workflow[CheckoutInput, Receipt]("orders.checkout")
	ChargeCard = dw.Activity[CheckoutInput, Invoice]("orders.charge_card")

	// RenderInvoicePDF is implemented by the Laravel PHP application:
	// #[Activity('billing.render_invoice_pdf')]. No Go handler is registered for it.
	RenderInvoicePDF = dw.Activity[Invoice, RenderedInvoice]("billing.render_invoice_pdf")
)

// chargeCard runs in this application's durable-workflow:work process. Its ctx
// carries the Laravel application, as a queued job's does.
func chargeCard(ctx context.Context, in CheckoutInput) (Invoice, error) {
	order, err := model.Find[models.Order](ctx, in.OrderID)
	if err != nil {
		return Invoice{}, err
	}
	if _, err := services.From(ctx).Billing.Charge(ctx, order); err != nil {
		return Invoice{}, err
	}

	return Invoice{OrderID: order.ID, TotalCents: order.Total}, nil
}

func checkout(ctx workflow.Context, in CheckoutInput) (Receipt, error) {
	// pending core API
	invoice, err := workflow.ExecuteActivity(ctx, ChargeCard, in,
		workflow.ActivityOptions{StartToCloseTimeout: 30 * time.Second}).Get(ctx)
	if err != nil {
		return Receipt{}, err
	}

	// pending core API
	pdf, err := workflow.ExecuteActivity(ctx, RenderInvoicePDF, invoice,
		workflow.ActivityOptions{StartToCloseTimeout: 5 * time.Minute}).Get(ctx)
	if err != nil {
		return Receipt{}, err
	}

	return Receipt{PDFPath: pdf.Path}, nil
}
```

**How this lines up with Laravel Go, PHP and Rust**

- **Payloads.** Struct fields use `json` tags, as Laravel Go workflow and job fields do.
- **One input struct.** Every workflow, activity, signal, query and update takes one input
  struct, and the core refuses any other input type at registration and at `client.Start`. The
  struct is sent as one argument. A PHP activity receives it as one `array` parameter, which is
  the direction of sdk-rust#386.
- **Explicit names everywhere.** PHP's `#[Workflow('…')]` and Rust's
  `register_typed_workflow("…")` already require explicit names. Laravel Go's own workflows derive
  the name from the package path and type unless `WorkflowName()` is given. Durable Workflow
  always requires the name, because another language has to call it by that name.
- **A distinct workflow context.** The core gives workflow code its own `workflow.Context`, from
  `go.durable-workflow.com/sdk/workflow`, which is not a `context.Context`. The compiler therefore rejects
  `model.Find(ctx, …)` inside workflow code. Laravel Go's own `Handle` can only check such rules when the run executes
  ([Rules for `Handle`](https://laravel.com/go/docs/workflows#rules-for-handle)). A Laravel Go
  developer already knows the rules: replay from the top, and do I/O in steps.

**Package name clash.** The core's `workflow` package and Laravel Go's `go.laravel.com/workflow`
have the same name, and every generated workflow file imports the core's. The generators write
`durable/` files that import only the core packages. When a `durable/` file also needs Laravel
Go's package, it imports that one as `lgworkflow`.

**References to other languages.** A reference carries only a name and types, so a reference
with no handler registered in this worker is already the typed reference to a workflow or
activity in another SDK. Whether a call is served locally depends only on whether some worker's
registry binds a handler for that name. Workflow code calls a PHP activity the same way it calls
a Go activity, and the compiler checks the input and result types on the Go side. The v0
design's dynamic string calls remain for types the Go code doesn't describe.

Signals, queries and updates are references too. Their inputs are structs as well:

```go
type Decision string

const (
	Approved Decision = "approved"
	Rejected Decision = "rejected"
)

type ExpenseInput struct {
	ExpenseID    int64  `json:"expense_id"`
	ManagerEmail string `json:"manager_email"`
}

type ExpenseResult struct {
	Decision Decision `json:"decision"`
}

// DecisionInput is the decide signal's input.
type DecisionInput struct {
	Decision Decision `json:"decision"`
}

type StatusInput struct{}

var (
	ApproveExpense = dw.Workflow[ExpenseInput, ExpenseResult]("expenses.approve")
	Decide         = dw.Signal[DecisionInput]("decide")
	Status         = dw.Query[StatusInput, string]("status")
)
```

A signal, query or update handler is registered against the workflow that receives it, after that
workflow: `worker.RegisterSignal(r, ApproveExpense, Decide, fn)` with
`fn func(workflow.Context, DecisionInput) error`, and `worker.RegisterQuery(r, ApproveExpense,
Status, fn)` with `fn func(workflow.ReadOnlyContext, StatusInput) (string, error)`.

### 5.5 Registering

```go
// durable/durable.go
package durable

import (
	"errors"

	"go.durable-workflow.com/sdk/worker"
)

// Register binds this application's handlers. The make generators append to it.
func Register(r *worker.Registry) error {
	return errors.Join(
		worker.RegisterWorkflow(r, Checkout, checkout),
		worker.RegisterActivity(r, ChargeCard, chargeCard),
		worker.RegisterActivity(r, EmailManager, emailManager),
	)
}
```

`durable.Register` plays the part of `jobs.All` and `workflows.All`. `dwlaravel.New` keeps the
function, and `durable-workflow:work` calls it with a fresh `worker.Registry`. References with no
handler, such as `RenderInvoicePDF`, are not registered.

The generators follow Laravel Go's `make:job` pattern: they write the file and append a
`worker.Register…` line to `durable.Register`. Both names are explicit: the Go identifier and the
wire name. With `--remote`, the generator writes only the reference and its input and result
structs, and registers nothing.

```shell
laravel durable-workflow:make-workflow Checkout orders.checkout
laravel durable-workflow:make-activity ChargeCard orders.charge_card
laravel durable-workflow:make-activity RenderInvoicePDF billing.render_invoice_pdf --remote
```

**Mistakes the integration catches**

- **At `Register`, which stops startup.** `dwlaravel` calls `durable.Register` on a scratch
  registry, so the core's refusals surface before any command runs:
  - duplicate wire names or aliases, with both registration sites;
  - an input type that is not a struct;
  - a nil handler;
  - an empty name, or one longer than 255 bytes;
  - a workflow or command name with surrounding whitespace;
  - a signal, query or update whose workflow isn't registered first.
- **When the worker starts:** a `durable.Register` that registers nothing. Only the command
  refuses, so web processes still start.

### 5.6 Starting and talking to workflows from handlers

Package functions take the request (a `context.Context`) first, as Laravel Go's `workflow.Start(r, …)`
does:

```go
// handlers/checkout/checkout.go
package checkout

import (
	"fmt"
	"net/http"

	dwlaravel "go.durable-workflow.com/sdk/integrations/laravel"
	"go.laravel.com/web"

	"app/durable"
)

func Store(r *web.Request) *web.Response {
	orderID, err := r.PathInt("order")
	if err != nil {
		return web.Abort(http.StatusNotFound)
	}

	started, err := dwlaravel.StartOnce(r, fmt.Sprintf("order-%d", orderID),
		durable.Checkout, durable.CheckoutInput{OrderID: orderID})
	if err != nil {
		return web.Fail(err)
	}

	return web.JSON(map[string]any{
		"workflow_id": started.ID,
		"run_id":      started.RunID,
		"new":         started.Outcome == dwlaravel.StartedNew,
	})
}
```

| Call | Does |
| --- | --- |
| `dwlaravel.Start(ctx, ref, in, opts...)` | Starts on the configured queue with a generated ID. Returns a `*Run[Out]` with `ID()`, `RunID()` and `Result(ctx)` |
| `dwlaravel.StartOnce(ctx, id, ref, in, opts...)` | Starts with the `use-existing` duplicate policy. `Outcome` is `StartedNew` or `StartedExisting`, as in Laravel Go's `StartOnce` |
| `dwlaravel.Signal(ctx, id, signalRef, value)` | Sends a signal to the current run |
| `dwlaravel.Query(ctx, id, queryRef, in)` / `Update(ctx, id, updateRef, in)` | Runs a query or update and decodes the typed result |
| `dwlaravel.Cancel(ctx, id, reason)` | Requests cancellation |
| `dwlaravel.Describe(ctx, id)` | Status, run and history summary, the counterpart of `workflow.Find` |
| `dwlaravel.Workflow(ctx, id)` | A handle by ID, for anything else |
| `dwlaravel.Client(ctx)` | The core `*client.Client`, for operations the facade doesn't cover |

These calls work from handlers, jobs, listeners, commands and Laravel Go workflow steps, because
every one of those receives a context that carries the application.

**Workflows in other languages** are started the same way, through a reference with no Go handler:

```go
var CloseInvoice = dw.Workflow[CloseInvoiceInput, Posted]("billing.close_invoice")

run, err := dwlaravel.Start(r, durable.CloseInvoice, input)
```

**Start options** and their names in each language:

| Meaning | Go | PHP (`WorkflowStartOptions` / `start()`) | Rust (`StartOptions`) |
| --- | --- | --- | --- |
| Workflow ID | `dwlaravel.ID("order-42")`, or the `StartOnce` argument | `workflowId:` | `.id(…)` |
| Task queue | `dwlaravel.Queue("orders")` | `taskQueue:` | `.queue(…)` |
| Execution timeout | `dwlaravel.ExecutionTimeout(72 * time.Hour)` | `executionTimeoutSeconds:` | `.execution_timeout_seconds(…)` |
| Run timeout | `dwlaravel.RunTimeout(time.Hour)` | `runTimeoutSeconds:` | `.run_timeout_seconds(…)` |
| Reuse an open run | `dwlaravel.StartOnce` | `duplicatePolicy: 'use-existing'` | none yet (#407) |
| Memo and search attributes | `dwlaravel.Memo(…)`, `dwlaravel.SearchAttributes(…)` | `memo:`, `searchAttributes:` | not in the Laravel layer |

Go uses `time.Duration`. A timeout must be a whole number of seconds, at least 1. Anything else is
refused with an error, rather than rounded. Unset timeouts are not sent (§5.12).

### 5.7 Activities and the Laravel context

`durable-workflow:work` passes its command `ctx` to the core worker's `Run(ctx)`. That `ctx`
carries the application ([console.md](https://laravel.com/go/docs/console#writing-commands)).
The core derives each activity attempt's context from it, keeping its values and replacing its
cancellation. Inside an activity, `model.Find(ctx, …)`, `db.Transaction(ctx, …)`,
`services.From(ctx)`, `mail.To(…).Send(ctx, …)`, `config.From(ctx)` and `slog` work as they do in
a queued job.

Rust needs a hand-written `app.scope(...)` because its SDK tasks run outside the application
(sdk-rust#408). Go's `context` makes this the default.

### 5.8 The worker command

```shell
laravel durable-workflow:work
laravel durable-workflow:work --queue=orders --poll-timeout=10 --worker-id=web-1
./app durable-workflow:work            # production binary
```

**Behaviour**

- **Flags.** `--queue`, `--poll-timeout` and `--worker-id` override the configuration, as in Rust.
- **Laravel Go command hooks.** The command returns `LongRunning() true`, so it doesn't hold one
  endless trace span, and `WithTicks() true`, so the application's ticks run in it as they do in
  `queue:work`
  ([console.md](https://laravel.com/go/docs/console#long-running-commands),
  [tasks.md](https://laravel.com/go/docs/tasks#ticks)).
- **Shutdown.**
  - `Signals()` returns `console.ShutdownSignals()`. On the first signal, the worker stops
    polling and calls `Stop(ctx)`. It drains for up to `SERVER_SHUTDOWN_TIMEOUT`, Laravel Go's
    own shutdown budget (20 seconds by default,
    [`config/config.go:367`](https://github.com/laravel/go-framework/blob/v0.1.0/config/config.go#L367)),
    then exits 0.
  - Because the signal is trapped, a second signal would otherwise be ignored
    ([console.md](https://laravel.com/go/docs/console#handling-signals)). This command treats a
    second signal as "stop now": it abandons in-flight attempts, which lease expiry recovers.
- **Startup line.** After registering, the worker prints the same line as PHP, and as Rust after
  #390:

  ```text
  Registered and polling: runtime=127.0.0.1:8080 namespace=default queue=default workflows=[orders.checkout] activities=[orders.charge_card] credential_role=worker.
  ```
- **Resilience.** When the Server rejects one workflow task's commands, for example with HTTP 422,
  that task fails and the worker keeps polling. This is the PHP bug in sdk-php#569.
- **Refusals.** The command refuses to start when `durable.Register` registers nothing, or with
  an invalid override.

**`laravel dev`.** The installer follows the current scaffold's `dev:queue`
command. It adds a worker to `concurrently` and gives Air a separate build
directory:

```json
"dev": "concurrently --kill-others --names server,queue,vite,workflow --prefix-colors blue,green,magenta,yellow \"npm run dev:server\" \"npm run dev:queue\" \"npm run dev:vite\" \"npm run dev:workflow\"",
"dev:workflow": "go run github.com/air-verse/air@v1.67.4 -tmp_dir storage/framework/air-workflow -build.args_bin durable-workflow:work,--supervised"
```

The scaffold's `.air.toml` watches Go source, `go.mod`, `go.sum` and `.env`,
and sends an interrupt before replacing the built executable. The supervised
worker treats simultaneous signals from `concurrently` and Air as one drain
request. `laravel dev` runs `npm run dev` (§2), so the worker starts alongside
the server, queue worker and Vite. Custom development commands can start the
worker explicitly.

**Rejected alternative: run the worker inside `queue:work` through a tick.** Ticks are periodic
upkeep that never overlaps ([tasks.md](https://laravel.com/go/docs/tasks#ticks)). A tick that
never returns would misuse them, and it would put the worker credential and the worker's scaling
into the queue worker's process. A separate process keeps the credential split and lets the two
scale on their own.

### 5.9 Signed signal URLs

At parity with Rust's `signal_url`
([`signal_url.rs`](https://github.com/durable-workflow/sdk-rust/blob/d02f472a34e6ef9bb2f8d0fabe390f4c88c321de/integrations/laravel/src/signal_url.rs)):

```go
// Minting runs in an activity, because it reads the clock and APP_KEY.
var EmailManager = dw.Activity[ExpenseInput, dw.Unit]("expenses.email_manager")

func emailManager(ctx context.Context, in ExpenseInput) (dw.Unit, error) {
	info := worker.ActivityInfo(ctx) // pending core API
	approve, err := dwlaravel.SignalURL(ctx, info.WorkflowID, info.RunID,
		Decide, DecisionInput{Decision: Approved}, dwlaravel.Expires(3*24*time.Hour))
	if err != nil {
		return dw.Unit{}, err
	}

	return dw.Unit{}, mail.To(mail.Addr(in.ManagerEmail)).
		Send(ctx, mails.ApproveExpense{ApproveURL: approve})
}
```

**Behaviour**

- **Signing.** The URL is signed with `urls.TemporarySignedRoute`, which uses `APP_KEY`. The
  signature covers the workflow ID, run ID, signal name, arguments, a random per-URL request ID
  and the expiry. `dwlaravel.ExpiresAt(t)` is also available.
- **Routes.**
  - `Register` adds the route automatically with `app.Bare`, so no session or CSRF middleware
    runs. The path is `/durable-workflow/signal` and the route is named
    `durable-workflow.signal`.
  - The route runs `middleware.ValidateSignature`, `middleware.ThrottlePerMinute(30)` and a
    1 KiB body limit.
  - `cfg.SignalRoutes = false` turns the route off.
- **Methods.**
  - `GET` renders a confirmation page and sends nothing. The page is the package view
    `durable-workflow::confirm`, which an application overrides at
    `resources/views/vendor/durable-workflow/confirm.html`
    ([packages.md: Views](https://laravel.com/go/docs/packages#views)).
  - `HEAD` sends nothing.
  - `POST` sends the signal to exactly that run with the minted request ID, so posting twice
    records one signal.
- **Runtime support.** Without the Server capability `command_request_keys`, `POST` answers
  `501`. `dwlaravel.SignalURLsSupported(ctx)` lets an application check this at boot.
- **Size limit.** Arguments over 2 KiB of JSON are refused when the URL is minted.
- **Fake.** The fake records minted URLs and deliveries.

**How this differs from Laravel Go's resume URL.** Laravel Go's resume URL resumes on `GET`, and
its docs warn that a mail scanner can therefore resume the run. Here `GET` only confirms, as in
Rust. Signal URLs are the counterpart of `ResumeURL`. A `WebhookURL` maps to an ordinary route
that calls `dwlaravel.Signal` or `dwlaravel.Update`, where the application chooses
authentication and validation (§5.13).

### 5.10 Testing

**1. Fake, for handler tests.** The fake uses Laravel Go's vocabulary:

```go
func TestCheckoutStartsTheWorkflow(t *testing.T) {
	client := tests.New(t)
	workflows := dwlaraveltest.New(t, client)

	client.PostJSON("/api/orders/42/checkout", nil).AssertOK()

	workflows.AssertStarted(durable.Checkout, func(in durable.CheckoutInput) bool {
		return in.OrderID == 42
	})
}
```

- **Assertions.** `AssertStarted`, `AssertStartedTimes`, `AssertNotStarted` and
  `AssertNothingStarted` match `workflowtest`. `AssertSignalSent`, `AssertSignalNotSent`,
  `AssertQueried`, `AssertUpdated`, `AssertCancelled` and `AssertSignalURLMinted` cover the rest.
- **Canned answers.** `SetResult`, `SetQueryResult` and `SetUpdateResult` set results, and
  `SetOpen(id)` makes `StartOnce` report `StartedExisting`.
- **Test handle.** The fake takes `t`, because the framework's own test handle is internal (§2).

| Concept | Go fake | PHP fake | Rust fake |
| --- | --- | --- | --- |
| Started | `AssertStarted` | `assertWorkflowStarted` | `assert_workflow_started` |
| Signal sent | `AssertSignalSent` | `assertSignalSent` | `assert_signal_sent` |
| Canned result | `SetResult` | `setWorkflowResult` | `set_workflow_result` |

**2. Workflow code in-process.** These tests run on the core worker's own engine, not a separate
simulator:

```go
func TestCheckoutRendersTheInvoice(t *testing.T) {
	client := tests.New(t)
	order := client.Create(factories.Order)

	run := dwlaraveltest.Run(t, client, durable.Checkout, durable.CheckoutInput{OrderID: order.ID},
		dwlaraveltest.WithActivity(durable.RenderInvoicePDF,
			func(ctx context.Context, in durable.Invoice) (durable.RenderedInvoice, error) {
				return durable.RenderedInvoice{Path: "invoices/1.pdf"}, nil
			}),
	)

	run.AssertCompletedWith(durable.Receipt{PDFPath: "invoices/1.pdf"}).
		AssertActivityRan(durable.ChargeCard)
}
```

- **Activities registered in `durable.Register` run for real** with the test client's context, so
  `RefreshDatabase` transactions and `mailtest` or `queuetest` fakes apply.
- **Other activities must be stubbed.** A call to a reference with no registered handler and no
  stub fails the test and names the reference.
- **Timers are skipped.**
- **Signals and waits.** `run.Signal(durable.Decide, durable.DecisionInput{Decision: durable.Approved})` and
  `run.AssertWaitingForSignal(durable.Decide)` test waits.
- **Assertion names** follow `workflowtest`: `AssertCompleted`, `AssertCompletedWith`,
  `AssertFailed` and `AssertCancelled`.

**3. A real runtime, opt-in.**

```go
client := tests.New(t, dwlaraveltest.DevServer(t))
```

- **The runtime.** `DevServer` starts `dw server:start-dev --port=0 --data-dir=<t.TempDir()>`
  from a pinned `dw` version, verified by checksum, and stops it with the test.
- **The application.** It sets the runtime URL and token through `laraveltest.Env`, and runs a
  worker for `durable.Register` in the test.
- **Without `dw`.** If `dw` is not available, the test is skipped with a message. CI installs `dw`.

**No accidental runtime in tests.** Under `APP_ENV=testing`, calls fail when neither a fake nor
`DevServer` is installed. The message names both helpers. This holds even when `.env` points at
the developer's local runtime. Laravel Go tests otherwise read the same `.env`.

### 5.11 Startup checks and error messages

| Situation | When | Message (shape) |
| --- | --- | --- |
| A variable doesn't parse or is out of range | `Register`, which stops the application | Listed with Laravel Go's other environment errors, naming the variable |
| Duplicate wire name | `Register` | The core's `workflow registration "orders.checkout" at durable/durable.go:12 collides with durable/legacy.go:8` |
| Non-struct input | `Register` | The core's `signal registration "decide" at durable/durable.go:15: input type must be a struct` |
| `durable.Register` registers nothing | `durable-workflow:work` | `no workflows or activities are registered: add them to durable.Register (laravel durable-workflow:make-workflow)` |
| Runtime unreachable | First client call, worker registration | `can't reach the Durable Workflow runtime at http://localhost:8080 (connection refused): start one with "dw server:start-dev", or set DURABLE_WORKFLOW_SERVER_URL` |
| Credential refused | First client call, worker registration | `the runtime at http://localhost:8080 refused the worker credential (401): set DURABLE_WORKFLOW_WORKER_TOKEN or DURABLE_WORKFLOW_AUTH_TOKEN ("dw server:start-dev" uses dev-token)` |
| Namespace missing | Same | `namespace "billing" doesn't exist on http://localhost:8080: create it with "dw namespace:create billing", or set DURABLE_WORKFLOW_NAMESPACE` |
| Signal URLs unsupported | `POST` to a signal URL, or `SignalURLsSupported` | `501`, and a log line naming `command_request_keys` |

`Register` makes no network calls. It runs for every command and every test, and it may run more
than once ([packages.md](https://laravel.com/go/docs/packages#checks-at-startup)).

### 5.12 Shared defaults: task queue and timeouts

- **Task queue.** The default is `default` in all three integrations: the PHP SDK from 3.41.0,
  Rust from `durable-workflow-laravel` 0.4.0 (sdk-rust#396, PR #402), and Go from its first
  release. Applications on defaults can call one another's activities without naming a queue.
  [.github#527](https://github.com/durable-workflow/.github/issues/527) recorded the run in both
  directions.
- **Workflow timeouts.** Run and execution timeouts are unset unless the caller sets them. The
  Server treats an unset timeout as unbounded, subject to an optional per-namespace maximum
  ([.github#532](https://github.com/durable-workflow/.github/issues/532),
  [server#1473](https://github.com/durable-workflow/server/issues/1473)). Rust implements this in
  sdk-rust#404, and PHP in sdk-php#576.
- **Activity deadlines.** Go follows whatever rule
  [.github#528](https://github.com/durable-workflow/.github/issues/528) decides. That issue is
  still open.

### 5.13 Coexisting with Laravel Go's own workflows

**No shared names.** An application can use both features with no collisions:

| | Laravel Go workflows | Durable Workflow |
| --- | --- | --- |
| Application directory and where definitions are listed | `workflows/`, `workflows.All` | `durable/`, `durable.Register` |
| Registration | `laravel.Options.Workflows` | `laravel.Options.Packages` → `dwlaravel.New(durable.Register)` |
| Go package | `go.laravel.com/workflow` (as `lgworkflow` beside the core's) | `durableworkflow` (core, as `dw`), the core's `workflow` and `worker`, and `dwlaravel` |
| Commands | `workflow:list`, `workflow:show`, `workflow:retry`, `workflow:cancel`, `workflow:recover`, `workflow:prune` | `durable-workflow:work` and `durable-workflow:make-*`, with `dw workflow:*` for operations |
| Routes | `/_workflow/resume` | `/durable-workflow/signal` |
| Environment | `WORKFLOW_STORE`, `DB_WORKFLOW_CONNECTION` | `DURABLE_WORKFLOW_*` |
| Storage | `workflow_*` tables in the application's database | The runtime (Server or Cloud). No application tables |
| Processes | The existing `queue:work` | `durable-workflow:work` |

**When to use which**

| Use Laravel Go workflows when… | Use Durable Workflow when… |
| --- | --- |
| The whole process lives in this one Go application | The process crosses applications, for example a Laravel PHP app, a Laravel for Rust service and this Go app |
| You want nothing new to deploy: runs live in your database and advance on your queue workers | You want a runtime with its own history, timers and task queues, and the Waterline UI over every run |
| The run must start in the same database transaction as the business write (`workflow.Start` inside `db.Transaction`) | Steps must run in other languages, or on workers you scale separately |
| Steps, sleeps, typed tokens, inboxes and resume URLs cover the flow | You need child workflows, signals, queries and updates, continue-as-new, activity heartbeats, or versioning with patches and replay tests |
| You test with the `memory` store and `client.Travel` | You test with the core engine in-process, and against `dw server:start-dev` |

A service-mode SDK cannot start a run inside the application's own database transaction. The
alternative is an idempotent start: `StartOnce` with a business key, after the commit. The guide
states this limit.

**Using both together**

- **From a Laravel Go workflow, start a Durable Workflow run.** Do it inside a step, and use the
  step's key, which stays the same across tries, as the workflow ID. Each start then happens
  once:

  ```go
  _, err := run.Step("start invoice close", func(ctx context.Context) (string, error) {
      started, err := dwlaravel.StartOnce(ctx, workflow.CurrentStep(ctx).Key,
          durable.CloseInvoice, durable.CloseInvoiceInput{InvoiceID: c.InvoiceID})
      return started.ID, err
  })
  ```

  `CurrentStep(ctx).Key` "stays the same across tries"
  ([Retries and timeouts](https://laravel.com/go/docs/workflows#retries-and-timeouts)).
- **From a Durable Workflow activity, resume a Laravel Go run.** Call
  `workflow.Resume(ctx, token, value)`. The activity's `ctx` carries the application (§5.7).
- **From a Laravel Go listener or job, signal a Durable Workflow run** with `dwlaravel.Signal`.

**Concept map, for moving a workflow over**

| Laravel Go | Durable Workflow (Go) | Notes |
| --- | --- | --- |
| `type Checkout struct{…}` with `Handle(run *workflow.Run)` | `dw.Workflow[CheckoutInput, Receipt]("orders.checkout")`, and `worker.RegisterWorkflow(r, Checkout, func(ctx workflow.Context, in CheckoutInput) (Receipt, error))` | Explicit name, typed input struct and result |
| `run.Step("charge card", fn)` / `run.Do` | An activity reference, run from the workflow (pending core API) | An activity runs on any worker that polls its queue, in any language |
| `workflow.Tries`, `Backoff`, `Timeout`, `Fatal`, `RetryAfter` | Activity retry policy, `StartToClose` and `ScheduleToClose`, and non-retryable errors | Errors cross languages as data |
| `run.Go` | `All`, `Select` and `Parallel` over futures (v0 design §2, pending core API) | Activities run on any worker, not on the current one |
| `run.Sleep`, `SleepUntil` | A durable timer (pending core API) | A durable timer kept by the runtime |
| `run.WaitFor(token)`, `WaitWithin` | A `worker.RegisterSignal` handler for `Decide`, which updates workflow state that the workflow waits on | Signals are addressed by workflow ID and name, not by token |
| `run.Inbox(token)` | The same signal handler, called once per signal | No 1,000-read limit. Continue-as-new handles long histories |
| `workflow.Resume(r, token, v)` | `dwlaravel.Signal(r, id, Decide, DecisionInput{…})` | |
| `workflow.ResumeURL` | `dwlaravel.SignalURL` | `GET` confirms. `POST` sends once |
| `workflow.WebhookURL` | Your route, calling `dwlaravel.Signal` or `dwlaravel.Update` | You choose authentication and validation |
| `workflow.StartOnce(r, key, w)` | `dwlaravel.StartOnce(r, id, ref, in)` | |
| `workflow.Find`, `workflow:show` | `dwlaravel.Describe`, `dw workflow:describe`, Waterline | |
| `workflow.Cancel` | `dwlaravel.Cancel` | |
| `run.SetAttribute`, `--attribute` | Search attributes and memo | |
| `workflowtest.New`, `AssertStarted` | `dwlaraveltest.New(t, client)`, `AssertStarted` | |
| `workflowtest.Start`, `WithStep` | `dwlaraveltest.Run`, `WithActivity` | |
| `queue:work` advances runs | `durable-workflow:work` polls the runtime | |

**Moving a workflow over**

1. Define the Durable Workflow version under its own wire name, and route new starts to it.
2. Let Laravel Go runs that are already in flight finish. The two run side by side.
3. Replace steps with activities, sleeps with timers, and tokens and resume URLs with signals and
   signal URLs.
4. Move the tests from `workflowtest` to `dwlaraveltest`.

**Positioning text for the guide.** It is complementary, in the voice of the Rust guide:

> Laravel Go includes durable workflows: a struct whose `Handle` method records each step in your
> database and resumes from the last one, advanced by your queue workers. For processes that live
> inside one Go application, that is a good fit, with nothing extra to run. This integration is
> for the point where a process crosses applications or languages, or needs child workflows,
> signals, queries and updates, versioning, or a runtime with its own history and UI. Both can
> live in one application, and each can start or resume the other.

### 5.14 Tracking Laravel Go's beta

- **Go can't pin an exact version.** Laravel Go is pre-1.0 and "releases before 1.0 may include
  breaking changes" ([installation.md](https://laravel.com/go/docs/installation)). Rust pins
  `laravel-rust` exactly. Go modules use minimum version selection, so the integration can only
  require a minimum `go.laravel.com` version, and an application may resolve a newer one.
- **Compatibility table.** Each integration release lists the Laravel Go versions it is tested
  against.
- **Daily canary.** A scheduled CI job builds and tests against the newest `go.laravel.com` tag,
  as sdk-rust's Laravel for Rust canary does. A breaking Laravel Go minor version gets a matching
  integration release.
- **Small surface.** The integration uses only documented package APIs: `Registrar` methods,
  `config.Env`, `urls`, `middleware`, `console` and `laraveltest`. The rest of the framework is
  avoided.

### 5.15 What the integration needs from the core SDK

1. **A `client` package with no worker code.** Handlers import only the client; the README already
   requires this.
2. **Activity contexts derived from `Run(ctx)`.** Values are kept, and cancellation is the
   core's own. This is what lets Laravel services reach activities (§5.7).
3. **`Stop(ctx)` drains and returns.** The integration also needs an immediate stop for a second
   signal.
4. **The registry's workflow and activity names,** for the startup line.
5. **Workflow-side commands.** Running an activity or child workflow from a typed reference,
   durable timers, and the v0 design's futures. The examples mark these as pending core API. The
   references themselves are already on `main`, and a reference with no registered handler
   already serves as the reference to another language (§5.4).
6. **Start options.** ID, queue, execution and run timeouts (unset values are omitted), the
   duplicate policy with a new-or-existing outcome, memo, and search attributes.
7. **Signals with a caller request ID,** and a probe for the `command_request_keys` capability.
8. **SDK error types** for an unreachable runtime, a refused credential (with the HTTP status) and
   a missing namespace, so the integration can word its messages.
9. **An in-process test engine** with activity stubs, timer skipping and signal injection, plus
   the pinned `dw server:start-dev` harness that the README plans.
10. **A rejected workflow task fails only that task.** The worker keeps polling.

## 6. The first hour

The [runnable Go and PHP example](../integrations/laravel/examples/php-activity)
uses the published integration and automatic PHP handler discovery. The steps
below describe the first hour with the planned Laravel Go generators.

The goal is a Laravel Go application whose workflow calls an activity in a Laravel PHP
application, against a local runtime, in under an hour. Commands that depend on this
integration are marked *(after release)*. The PHP commands work today.

**0. Tools (about 10 minutes).** Go 1.27 or later, Node.js LTS, PHP 8.3 with `ext-pcntl`, and
Composer:

```shell
curl -fsSL https://laravel.com/install.sh | sh          # Laravel CLI
curl -fsSL https://durable-workflow.com/install.sh | sh # dw CLI
```

**1. A local runtime (1 minute).** In terminal 1:

```shell
dw server:start-dev
```

**2. The PHP application and its activity (about 10 minutes).**

```shell
composer create-project laravel/laravel billing
cd billing
composer require durable-workflow/sdk
php artisan vendor:publish --tag=durable-workflow-config
mkdir -p app/Activities
```

```php
<?php
// app/Activities/InvoiceActivities.php

namespace App\Activities;

use DurableWorkflow\Attribute\Activity;
use DurableWorkflow\Worker\ActivityContext;

final class InvoiceActivities
{
    #[Activity('billing.render_invoice_pdf')]
    public function render(ActivityContext $context, array $invoice): array
    {
        // Render with the application's existing PDF code...
        return ['path' => "invoices/{$invoice['order_id']}.pdf"];
    }
}
```

Add `App\Activities\InvoiceActivities::class` to `handlers` in `config/durable-workflow.php`.
After sdk-php#574 ships, discovery replaces this step. Then, in terminal 2:

```shell
DURABLE_WORKFLOW_TOKEN=dev-token php artisan durable-workflow:worker
```

After sdk-php#575 and sdk-php#573 ship, this becomes `php artisan durable-workflow:work`, with no
token. The worker prints `Registered and polling: … queue=default … activities=[billing.render_invoice_pdf]`.

**3. The Go application (about 15 minutes).**

```shell
laravel new shop --go
cd shop
laravel migrate
```

Set up Laravel Go's database first: PostgreSQL by default, or SQLite with the edits in its
[installation guide](https://laravel.com/go/docs/installation#databases-and-migrations). Durable
Workflow itself needs no tables. Then *(after release)*:

```shell
go run go.durable-workflow.com/sdk/integrations/laravel/cmd/install@latest
laravel durable-workflow:make-workflow Checkout orders.checkout
laravel durable-workflow:make-activity RenderInvoicePDF billing.render_invoice_pdf --remote
```

Fill in `durable/checkout.go` as in §5.4. For a first run, drop `ChargeCard` and its
`worker.RegisterActivity` line in `durable.Register`, and pass an `Invoice` straight to
`RenderInvoicePDF`. Then add a route and a handler:

```go
// routes/api.go
route.Post("/orders/{order}/checkout", checkout.Store)
```

Use the handler from §5.6 as `handlers/checkout/checkout.go`.

**4. Run it (5 minutes).** In terminal 3:

```shell
laravel dev     # server, queue, Vite and durable-workflow:work
```

In terminal 4:

```shell
curl -X POST http://127.0.0.1:8000/api/orders/42/checkout
dw env:set local --server=http://127.0.0.1:8080 --token=dev-token --make-default
dw workflow:describe order-42
```

The run completes with `{"pdf_path":"invoices/42.pdf"}`. It needed no `.env` edits, no named
queue and no timeouts. Stop the PHP worker in the middle of a run and start it again: the run
continues where it was. To call a Rust activity instead, register it in a Laravel for Rust
application with `worker.register_typed_activity("billing.render_invoice_pdf", …)`, and run
`laravel durable-workflow:work` there. The Go code doesn't change.

**5. Test it (10 minutes).** Write the two tests from §5.10 and run `go test ./...`.

## 7. Decisions for review

1. **Package name `dwlaravel`, module root at `integrations/laravel`.** The alternative is a
   subdirectory, so the import path ends in the package name. That gives a longer path for no
   behavioural gain.
2. **The `dev-token` rule** (local environment, loopback host, no token). The same rule is
   proposed for PHP (#575) and Rust (#406), and should be decided once for all three.
3. **An installer that edits `bootstrap/app.go` and `package.json`.** It is optional, and the
   manual path stays documented. The alternative is to print instructions only.
4. **Automatic signal routes** through `app.Bare`, with an opt-out. Rust requires the
   application to add the routes.
5. **The test guard** that refuses runtime calls under `APP_ENV=testing` without a fake or
   `DevServer`. PHP and Rust could adopt it after Go proves it.
6. **Core API.** The design uses the references and registration on `main`, as specified in
   [`docs/v0-design.md`](v0-design.md): name-only references (`dw.Workflow`, `dw.Activity`,
   `dw.Signal`, `dw.Query`, `dw.Update`), handlers bound with `worker.Register…`, one input
   struct, and `workflow.Context`. Only the workflow-side commands marked as pending core API
   remain to be named by the core.

## 8. Unverified claims

- That Laravel Go workflows have no web UI. The docs describe none, but this is an absence in
  the docs, not in source.
- The core Go SDK calls marked `// pending core API`: running an activity, durable timers and
  futures, and `worker.ActivityInfo`. The references, registration functions, `workflow.Context`
  and `client.Start` shown here are on `main`.

**Integration acceptance.** On a fresh app generated by Laravel CLI 0.5.1,
`laravel dev` started the supervised worker. A workflow ran before a source edit
and again after the replacement worker registered. Stopping the development
loop let the worker finish an active activity within the configured shutdown
budget and left no worker process. The test used the integration source and
published Native Server 3.36.0. [SDK Go #94](https://github.com/durable-workflow/sdk-go/pull/94)
