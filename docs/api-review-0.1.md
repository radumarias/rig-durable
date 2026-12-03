# API review before 0.1.0

Row D-11: "API review before the first release: naming, what is public, error types,
feature flags, semver hazards. Findings are fixed in the same row". Done when: "Review
file merged; every finding is fixed or accepted by the owner".

This file reviews the public surface of `rig-durable` at the merge of D-10 and D-07
(`3bd9e35`), and decides [issue #25](https://github.com/radumarias/rig-durable/issues/25),
the fencing token in the tool context. Each finding gives the item, the problem, the
proposal, and whether making the change after 0.1.0 would be a breaking change. A
finding marked **owner** needs the owner's decision; the proposal is the recommendation.
The advisor reviewed the findings before any code changed; its points and what was done
about each are at the end, and so is the outcome of each finding.

"Breaking later" asks: if this is left as it is for 0.1.0, does changing it afterwards
break users? In 0.x a breaking change costs a minor release (0.1 to 0.2), and every Rig
upgrade already costs one (finding 27), so the bar is "cheap now, costly later", not
"never".

## The public surface

Everything is exported from the crate root; the modules are private except
`conformance` (feature `conformance`) and `kind`.

| Group | Items | Findings |
|---|---|---|
| The driver | `DurableAgent` (`new`, `start`, `stream`, `resume`, `resume_stream`, `suspend`, `abandon`, `delete`, `open_runs`, `agent`, `storage`), `DurableOptions`, `RunInput` (`new`, `with_history`), `Progress` | 3, 4, 5, 12, 17, 18, 33 |
| Errors | `RunError`, `BuildError`, `StorageError`, `DecodeError`, `RunIdError` | 6, 18, 19, 20, 21, 22 |
| Identity | `RunId` (`new`, `as_str`, `MAX_LEN`, `TryFrom<String>`, `Into<String>`, `AsRef<str>`, `Display`, `Ord`), `RunIdError`, `Seq` (`ZERO`, `new`, `get`, `next`), `IdempotencyKey` | 6, 9, 10, 25, 32 |
| Events | `Event` (`kind`, `encode`), `RunStarted`, `RunResumed`, `RunSuspended`, `ModelCallStarted`, `ModelCallFinished`, `ModelCallInterrupted`, `ModelOutcome`, `StreamedAnswer`, `ToolCallStarted`, `ToolCallFinished`, `ToolCallInterrupted`, `ToolOutcome`, `ToolReplay`, `RunFinished`, `RunSummary`, `RunFailure`, `FailureKind`, `RunOptions`, `RetryPolicy`, `Versions` (`current`), `LOG_FORMAT`, `RIG_AGENT_VERSION`, `kind`, `check_format` | 1, 6, 7, 12, 30, 34 |
| Storage | `Storage` (and its impl for `Arc<S>`), `NewEvent`, `StoredEvent` (`from_new`, `decode`, `decode_summary`), `Fence`, `Lease`, `Acquired` | 8, 13, 14 |
| Backends | `MemoryStorage` (`new`, `fail_append`, `appends`), `AppendFault`, `InjectedFault`; `SqliteStorage` (`open`, `open_in_memory`, `fail_next_append`; feature `sqlite`); `OpfsStorage` (`open`, `fail_next_append`; feature `browser`) | 2, 8, 14, 30 |
| Time | `Clock`, `SystemClock` | 5, 15, 16 |
| Conformance | `conformance::{run, run_with_faults, Case (ALL, FAULTS, name), Report (is_ok, failed_cases, assert_ok), Failure, AppendFaults}` | 7, 15, 26 |
| Features | `conformance`, `sqlite`, `browser`; no default features | 11, 23, 24, 29, 35 |
| Package | `Cargo.toml` metadata, `rust-version` | 31, 36 |

## Findings

### What is public, and naming

| # | Item | Problem | Proposal | Breaking later |
|---|---|---|---|---|
| 1 | `rig_durable::check_format` | A free function at the crate root with a generic name. Only the crate calls it, before decoding. | Make it `pub(crate)`. `StoredEvent::decode` already checks the format first. | Yes |
| 2 | `SqliteStorage::fail_next_append`, `OpfsStorage::fail_next_append` | Fault injection, a test hook, is an inherent method of the two production backends, always compiled, and a duplicate of `conformance::AppendFaults::fail_next_append`. Once public, it is a promise that every release of a production backend can fail on purpose. The two examples are its only users outside tests. | Remove the inherent methods. The hook stays as each backend's `AppendFaults` impl, behind the `conformance` feature, where the backend tests use it. The two examples simulate the crash by dropping the run's future once the tool has done its work, which is how a crash looks to the crate (the docs of `stream` and section 14 of the design note) and needs no hook. `MemoryStorage::fail_append` and `appends` stay: that backend is for tests, and the kill tests use them. | Yes |
| 3 | Rig types in signatures | To call `DurableAgent::new`, `start`, or to implement `Storage`, a user names `rig_agent::Agent`, `rig_core::tool::ToolContext`, `rig_core::completion::Message`, `rig_core::wasm_compat::WasmBoxedFuture` and others, so must add `rig-agent` and `rig-core` as dependencies at exactly the version this build pins. | Re-export both crates at the root: `pub use rig_agent;` and `pub use rig_core;`, documented as the Rig crates this build pins. The README and the crate docs use them. The pin's cost is stated in finding 31. | Removing them later is breaking; adding them is not |
| 4 | `DurableAgent::resume(&self, id: &RunId, ..)` | `start`, `stream` and `resume_stream` take `RunId` by value, `resume` takes `&RunId` and clones it. `suspend`, `abandon` and `delete` borrow, and need no ownership. | `resume(id: RunId, ..)`, as the other three that drive a run (C-CALLER-CONTROL: take ownership when it is needed). `for run in durable.open_runs().await? { durable.resume(run, ..) }` then reads naturally. | Yes |
| 5 | `DurableOptions::{lease_ttl_ms, suspend_grace_ms}`, `RetryPolicy::{base_delay_ms, max_delay_ms}`, `Clock`, `Storage` | Durations are `u64` milliseconds, not `std::time::Duration`. | Accept as is. One unit across the log, the `Clock` and `Storage`; the `_ms` suffix names it; `RetryPolicy` is recorded in the log, where milliseconds are a plain number and `Duration` would serialise as `{secs, nanos}`. | Yes, so it is decided now |
| 34 | `rig_durable::kind` | A module with a generic name at the root. | Accept as is: it holds the stored kind of each event, which backends compare against (`kind::RUN_FINISHED`), and `rig_durable::kind::RUN_FINISHED` reads as what it is. | Yes |

### Growth: `#[non_exhaustive]`

| # | Item | Problem | Proposal | Breaking later |
|---|---|---|---|---|
| 6 | Enums users match: `Event`, `ModelOutcome`, `ToolOutcome`, `ToolReplay`, `FailureKind`, `StorageError`, `DecodeError`, `RunIdError` | Not `#[non_exhaustive]`. Each will plausibly grow: a new event kind or replay class (D-14's forks and submission states), a new failure class (Rig's `PromptError` is itself non-exhaustive), a new storage or decode error, a new id rule. Each addition would break every exhaustive `match`. `RunError`, `BuildError`, `Progress` and `conformance::Case` already have it. | Add `#[non_exhaustive]` to each. Users still build `ToolReplay` values for `RunOptions::tool_replay`, and backends still build `StorageError` values; `StorageError::backend(error)` builds a `Backend` from any error. | Yes |
| 7 | Structs users read but never build: the event structs (`RunStarted`, `RunResumed`, `RunSuspended`, `ModelCallStarted`, `ModelCallFinished`, `ModelCallInterrupted`, `ToolCallStarted`, `ToolCallFinished`, `ToolCallInterrupted`, `RunFinished`, `StreamedAnswer`, `RunSummary`, `RunFailure`, `Versions`), and `conformance::{Report, Failure}` | All fields public, no `#[non_exhaustive]`. A field added with a new `LOG_FORMAT`, or to a report, breaks every struct literal and every pattern without `..`. They reach users through `Progress::Committed`, `StoredEvent::decode`, `RunError::Failed` and the suite's report, and nothing in the API takes one from the user. | Add `#[non_exhaustive]`. Fields stay public to read. `Event::encode` stays public: it re-encodes an event read from a log, which a test or a tool that copies or edits logs needs. | Yes |
| 8 | Types backends build: `NewEvent`, `StoredEvent`, `Fence`, `Lease`, `Acquired`, `AppendFault`, `InjectedFault` | Plain public fields and exhaustive enums. | Accept as is. A backend outside the crate must build them, which `#[non_exhaustive]` forbids. A change to any of them is a change to the `Storage` contract, breaking for every backend anyway. `AppendFault` stays exhaustive on purpose: a backend's `AppendFaults` impl matches it, and a non-exhaustive enum would let a new fault fall into a wildcard and be silently ignored. | n/a |
| 9 | **owner: accepted on 2026-12-03.** `IdempotencyKey` | Two problems. **Scope.** The key is `{run}/{turn}/{index}`, unique only within one log and one life of a run id. Two logs that use the same run id, such as two devices or two users each with a `chat-1`, give the same keys; and a run id started again after `delete`, which the design allows (section 12), gives the keys of the deleted run again. A service that deduplicates on the key then drops the second run's effect silently, which is the failure the key exists to prevent. **Shape.** Its fields are public and it is not `#[non_exhaustive]`, so adding a part to it later is breaking, and its Display form and JSON are a wire format: a newer build that runs a `Safe` call again must give the same key as the build that started it. | Recommended: (a) a random part, `start`, drawn when the run starts and recorded in `RunStarted`: 32 lowercase hex digits (a UUID v4 in its simple form, a `String`; `uuid` stays out of the API). The key becomes `{run}/{start}/{turn}/{index}`, at most 183 bytes with a 128-byte run id. The crate is unreleased and no format-1 log needs to be kept, so format 1 changes in place: `start` is a required field and there is one key form. A take reads `start` from the committed `RunStarted`, never from a value a racing `start` drew in memory. (b) `IdempotencyKey` is `#[non_exhaustive]`, with `IdempotencyKey::new(run, start, turn, index)` for tool authors' tests, and its fields readable. A run's keys never change across versions. The other choices: format 2 with an upcast of format 1, only if logs written by unreleased builds must be kept; or documenting the scope only, which leaves the silent collision. | Yes, both |
| 10 | `RunId::new` | The rules are 1 to 128 bytes and no `/`; control characters, line breaks included, are allowed. The id is the head of the key's Display form, which tools put into HTTP headers and logs. Tightening the rule later would refuse ids already stored, which then fail to decode. | Refuse control characters (`char::is_control`) too, with a new `RunIdError::ControlCharacter`. Document on `IdempotencyKey` that a key with a non-ASCII run id is not a valid HTTP header value (`HeaderValue::from_str` refuses it), and that some services cap keys at 64 characters, so a tool may pass a hash of the key. | Yes |
| 11 | **owner: accepted on 2026-12-03.** Feature `browser` | Its backend is `OpfsStorage`, while feature `sqlite` gives `SqliteStorage`. The name says where it runs, not what it stores in; a later browser backend on another store (IndexedDB, say) would not fit under it, and a feature name cannot be removed without a breaking release. | Rename it `opfs` before 0.1.0: the feature names the backend, as `sqlite` does. The `compile_error!` texts, the docs.rs note, the README, CI and the two browser crates follow. The other choice is to keep `browser`, which reads well to someone who knows only that they target a browser. | Yes |
| 12 | **owner: accepted on 2026-12-03.** `DurableOptions`, `RunOptions`, `RetryPolicy`, `RunInput` | All fields public, no `#[non_exhaustive]`, and users build them with struct literals (`DurableOptions { owner, ..DurableOptions::default() }`). These are the types most likely to grow (a renewal interval, a per-run spec, telemetry), and each new field breaks every literal that names all fields. `#[non_exhaustive]` also forbids `..Default::default()` outside the crate, so it needs setters. `RetryPolicy` is `Copy`, so a later field that is not `Copy` breaks too. | Recommended: `#[non_exhaustive]` on all four, with `with_*` setters (`DurableOptions::default().with_owner("w").with_reclaim_own_leases(true)`); `RunInput` has `new` and `with_history` already. Fields stay public to read. `RetryPolicy` drops `Copy`. Every `..Default::default()` in the README, the examples and the tests becomes setters. The other choice is to keep the literals and accept a breaking release for each new field, which in 0.x costs a minor version, as every Rig upgrade does anyway. | Yes |

### Traits: sealed or open

| # | Item | Problem | Proposal | Breaking later |
|---|---|---|---|---|
| 13 | `Storage` | Open by design: backends outside the crate are expected (D-14's Durable Object backend). Two hazards: a new method breaks every backend unless it has a default body, and `impl Storage for Arc<S>` must forward every method, or an `Arc<S>` silently runs the default instead of `S`'s own. | Accept unsealed. Say both in the trait docs: a method is added with a default when a safe default exists, and otherwise in a breaking release; the `Arc` impl forwards every method. | n/a |
| 14 | `StorageError::Backend(Box<dyn Error + Send + Sync>)` | The SQLite and OPFS backends box private error types, so a user cannot downcast to `rusqlite::Error`. | Accept as is: it keeps `rusqlite` and `sqlite-wasm-rs`, both 0.x, out of the public API. After finding 20 the cause is reachable through `source()` as a `dyn Error`. | No |
| 15 | `Clock`, `conformance::AppendFaults` | Open traits. | Accept as is: tests implement `Clock`, and backends implement `AppendFaults`. No trait of the crate needs to be sealed: none relies on knowing all its implementations. | n/a |

### `Send`, `Unpin` and `WasmCompat` bounds

| # | Item | Problem | Proposal | Breaking later |
|---|---|---|---|---|
| 16 | `Storage`, `Clock` | Their bounds and futures are Rig's `WasmCompatSend`, `WasmCompatSync` and `WasmBoxedFuture`, so their signatures follow Rig's definitions. | Accept as is: the design's choice (section 14), so that a run's future is `Send` natively exactly when Rig's handler futures are; the exact Rig pin keeps them from drifting silently. Finding 3 gives implementors the names. | n/a |
| 17 | `DurableAgent` futures | `start`, `resume`, `suspend`, `abandon`, `delete` and `open_runs` are `async fn`, so whether their futures are `Send` is inferred. On `wasm32` nothing is `Send`, as documented. | Accept as is; finding 18 pins the inferred part. | n/a |
| 18 | Auto traits: `DurableAgent<S>`, the error types, the futures | Inferred, so an internal change can drop them silently. `tests/agent.rs` (`runs_are_send`) checks that the futures are `Send` with `MemoryStorage` only. A host that shares one `DurableAgent` across tasks needs it `Send + Sync`, and `anyhow` or `Box<dyn Error + Send + Sync>` need the errors `Send + Sync + 'static`. `cargo-semver-checks` checks auto traits of types, not of the futures of `async fn`. | Extend the test: `DurableAgent<MemoryStorage>` and `DurableAgent<Arc<dyn Storage>>` are `Send + Sync`; `RunError`, `BuildError`, `StorageError`, `DecodeError` and `RunIdError` are `Error + Send + Sync + 'static`; the futures are `Send` with `Arc<dyn Storage>` too, and with `SqliteStorage` under `sqlite`. | n/a |
| 33 | `DurableAgent::stream`, `DurableAgent::resume_stream` | They return `impl Stream + WasmCompatSend + '_`, which is a `PollFn` over pinned boxes and so `Unpin` by accident. Users can rely on it (`stream.next().await` needs `Unpin`), and an internal change that drops it breaks them unseen by `cargo-semver-checks`. | Promise it: `+ Unpin` in both signatures, and in the `runs_are_send` test. | Yes |

### Errors and their sources

| # | Item | Problem | Proposal | Breaking later |
|---|---|---|---|---|
| 19 | `RunError::Storage`, `RunError::LeaseLost` | `From<StorageError>` turns `Fenced` into `LeaseLost`, so `RunError::Storage` never holds `Fenced`; only the `From` impl says so. | Say it on the `Storage` variant too. | No |
| 20 | `RunError::Encode`, `RunError::Incompatible`, `DecodeError::Json`, `StorageError::Backend`, `RunError::ModelUnavailable` | No single rule for a wrapped error. The first three print the cause in their message and also return it from `source()`, so a reporter that walks the chain (`anyhow`'s `{:#}`, `eyre`) prints it twice. The last two print it and return no `source()`. | One rule, the Rust error-handling project group's: a wrapped error is returned by `source()` and not repeated in the message. `Encode`, `Incompatible` and `Json` drop it from the message; `Backend` and `ModelUnavailable` gain `#[source]` and drop it from the message. `RunError::Storage` and `RunError::Decode` stay `transparent`, so `{error}` of a storage failure prints only "storage backend failed": the examples and the README print the chain, and the docs of `RunError` say to. | The text is not semver, but what `source()` returns is behaviour users code against |
| 21 | `DecodeError::TooNew` and `RunError::LogTooNew` | A too-new event reaches a `DurableAgent` caller as `LogTooNew`, checked before decoding, never as `Decode(TooNew)`; `TooNew` comes only from `StoredEvent::decode` called directly. Not said. | Say it on both. | No |
| 22 | `RunError`, `BuildError` | Naming and shape. | Accept as is: `RunError` for what a run returns and `BuildError` for what `new` refuses; messages are lowercase with no final period; both are `#[non_exhaustive]`. | n/a |

### Feature flags and the `conformance` API

| # | Item | Problem | Proposal | Breaking later |
|---|---|---|---|---|
| 23 | `sqlite` and `browser` refuse the other target with `compile_error!` | `--all-features` fails on every target. docs.rs is configured around it; `cargo-semver-checks`' default feature choice, `cargo hack` and an IDE's "all features" are not. | Accept as is: the error says what to do, and a feature that is a silent no-op on the wrong target would fail later and less clearly (on `wasm32`, `rusqlite` without `sqlite-wasm-rs` as a direct dependency fails to link). Tools get the feature list (finding 29). | No |
| 35 | The target predicates | The gates in `lib.rs` test `target_arch = "wasm32"`; `Cargo.toml` uses that for the browser dependencies and `all(target_arch = "wasm32", target_os = "unknown")` for `uuid`'s `js` feature. The browser backend needs `wasm32-unknown-unknown`; on another `wasm32` target its gate and its dependencies would disagree. | One predicate for the browser backend in both places, `all(target_arch = "wasm32", target_os = "unknown")`, with the `compile_error!` on any other target; `sqlite` keeps `not(target_arch = "wasm32")`. | No |
| 24 | No default features | | Accept as is: `MemoryStorage` is always there, and a file-backed backend is a choice of target. | Adding a default later is not breaking; removing one is |
| 25 | `IdempotencyKey`'s context key `rig_durable.idempotency_key` | A string tools read the key under, and a wire format. Not said to be stable. `IdempotencyKey` has `#[serde(deny_unknown_fields)]`: the tool context stores JSON and `ToolContext::get` decodes it, so a tool built against an older rig-durable fails to read a key that gained a field. | Promise the context key, with the form of the key (finding 9), in the docs and in "Versions and stability" (finding 31). Drop `deny_unknown_fields` from the context values (not from the log events), and say that their fields are only ever added. | Yes |
| 26 | `conformance` as public API | The suite is a promise to backend authors. A case added to `Case::ALL` can fail a backend that passed, after an upgrade that looks like a patch. `Case` is `#[non_exhaustive]`; `Report` and `Failure` are not (finding 7). | Say in the module docs that a case is added or tightened only in a minor release (0.x) and named in the changelog. | Policy |

### Semver ties to Rig and other crates

| # | Item | Problem | Proposal | Breaking later |
|---|---|---|---|---|
| 27 | Rig types in the public API | `rig_agent::Agent`, `rig_agent::run::{PromptResponse, RunSpec, PreparedRequest, ModelTurn}`, `rig_agent::run::streamed::StreamedTurn`, `rig_core::completion::{Message, ModelRef, Usage, ResponseIdentity, FinishReason}`, `rig_core::error::ErrorReport`, `rig_core::message::CallId`, `rig_core::tool::{ToolContext, ToolResult}`, the impl of `rig_core::tool::ContextValue`, `rig_core::streaming::{Item, StreamEvent}`, `rig_core::effect::HandlerKey`, and `rig_core::wasm_compat::{WasmBoxedFuture, WasmCompatSend, WasmCompatSync}` are in signatures, in public fields and in the log. With `rig-core` and `rig-agent` pinned at `=0.47.2`, every Rig upgrade is a breaking release of rig-durable, and may make unfinished runs `Incompatible` (section 13). | Accept as is: a fixed decision ("Rig types stay visible where a user needs them") and the exact pin of section 2.2. Say it in "Versions and stability" (finding 31): each release pins one Rig version; a Rig upgrade is a new minor version, and its changelog says whether unfinished runs carry over. | n/a |
| 28 | Other crates in the API | `serde_json::Error` (`RunError::Encode`, `DecodeError::Json`, `Event::encode`), `serde_json::Value` (`StreamedAnswer::raw`), `serde`'s traits, and `futures::Stream` in return types. | Accept as is: `serde` and `serde_json` are 1.x, and `Stream` is the futures 0.3 trait Rig uses too. `rusqlite`, `sqlite-wasm-rs`, `sqlite-wasm-vfs`, `uuid` and `thiserror` are not exposed. | n/a |

### `cargo-semver-checks` readiness

| # | Item | Problem | Proposal | Breaking later |
|---|---|---|---|---|
| 29 | The crate | No release on crates.io yet, so there is no baseline. Its default feature choice enables `browser` on the host and stops at the `compile_error!`. `OpfsStorage` exists only on `wasm32`. | Run it with the features listed: `cargo semver-checks --only-explicit-features --features conformance,sqlite`, against `--baseline-rev` until 0.1.0 is published and against crates.io after. In this row, install it and run it against `origin/main` to show that it builds the crate and reports this row's breaking changes. A CI job needs the published baseline, so it is not added here; D-12 or a later row adds it. `OpfsStorage` is not checked by it: its surface is `open` and the `Storage` impl. | n/a |

### Docs and package

| # | Item | Problem | Proposal | Breaking later |
|---|---|---|---|---|
| 30 | Crate docs and item docs | Item docs cite "design note, section N", and the crate docs name `docs/design.md`, with no link; on docs.rs the reader cannot follow them, and `docs/` is not in the package. The module docs of `sqlite`, `opfs`, `event`, `storage`, `id` and `memory` are not rendered, since the modules are private, so what the `sqlite` and `browser` features need and give, and the encoding rules of the log (JSON tagged by `"type"`, unknown fields refused, `LOG_FORMAT`), are not on docs.rs. `OpfsStorage` is never on docs.rs, which builds for a native target. Feature-gated items do not say their feature. | Link the design note by its absolute GitHub URL in the crate docs. Move the feature, target and encoding facts onto `SqliteStorage`, `OpfsStorage` and `Event`. Add a "Features" table to the crate docs (feature, target, what it gives) and say how to build `OpfsStorage`'s docs: `cargo doc --target wasm32-unknown-unknown --features browser`. Mark gated items with `doc(cfg)` on docs.rs: `#![cfg_attr(docsrs, feature(doc_cfg))]` and `rustdoc-args = ["--cfg", "docsrs"]`. | No |
| 31 | Crate docs and README | Nothing says what is stable across versions. | A "Versions and stability" section: the Rig pin and what a Rig upgrade means (finding 27), and that the exact pin makes a dependent that needs `rig-core` `^0.47.3` fail to resolve; a newer build reads an older log, and an older build refuses a newer one, untouched (`LogTooNew`); the key's form and the context keys are stable (findings 9, 25, 32); conformance cases change only in a minor release (finding 26); the minimum supported Rust version (1.97.1) is raised only in a minor release. | No |
| 36 | `Cargo.toml` `description` | "backed by an append-only SQLite event log", but no feature is on by default and the default backend keeps the log in memory. | "Durable, crash-and-resume runs for Rig agents, on an append-only event log, with SQLite backends for native targets and the browser". | No |

### Issue #25: a fencing token in the tool context

| # | Item | Problem | Proposal | Breaking later |
|---|---|---|---|---|
| 32 | New: `FencingToken` | Section 26.6's edge. A worker frozen between an `Unsafe` call's intent and its effect can start the effect after a newer take answered the call "may or may not have taken effect". If the model checks, finds nothing and calls the tool again, that is a new call with a new key, and both can take effect. The key cannot help, and a check cannot see an effect that has not happened yet. Only the outside system can refuse the late effect, and only if it can tell an older take from a newer one. | **Decided: add it before 0.1.0, as `{ run, start, epoch }`, with finding 9(a).** Keyed by the run id alone it would be wrong: two logs with a `chat-1` would let a system that saw epoch 5 from one refuse every effect of the other's run at epoch 1. With `start`, the token names one run, and the promise is that epochs increase within one run start. If the owner declines 9(a), the token waits for 0.1.x, since without `start` its docs could only warn that a legitimate run may be refused. See below. | Adding it later would not be breaking; it is added now because its docs are where `IdempotencyKey` and `ToolReplay::Unsafe` already send the reader |

**The type.** Beside `IdempotencyKey`, with the same shape: `#[non_exhaustive]`, a
constructor for tests, readable fields, no `deny_unknown_fields`.

```rust
/// The take of a run's lease that runs a tool call.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[non_exhaustive]
pub struct FencingToken {
    /// The run of the call.
    pub run: RunId,
    /// The run's random start id, as in its `IdempotencyKey`.
    pub start: String,
    /// The epoch of the take: higher than that of every earlier take of this run.
    pub epoch: u64,
}

impl FencingToken {
    pub fn new(run: RunId, start: impl Into<String>, epoch: u64) -> Self;
}

impl rig_core::tool::ContextValue for FencingToken {
    const KEY: &'static str = "rig_durable.fencing_token";
}
```

The driver puts it in each tool call's context beside the key, from the take's `Fence`
and the run's `RunStarted`, and never records it. It holds no lease owner, which is an
internal lease detail: the epoch alone orders the takes of a run.

**What it promises.** Within one run start, every take of the run's lease has a higher
epoch than every earlier take, also across `release` and a reclaim by the same owner
(section 26.2, E1, which the conformance suite checks on every backend). Nothing is
promised across a `delete`: a backend may prune the lease rows of deleted runs, and a
run started again has a new `start`. The key is the same on every attempt of a call;
the token is the same for every call of one take, and higher in a later take.

**What its docs tell a tool.** To make an older take's late effect refusable, a tool
passes the token to the outside system with every request, reads included. The system
keeps, for each `(run, start)`, the highest epoch it has seen, and refuses an effect
whose epoch is lower; it compares and stores the epoch atomically with the effect. Once
any request of the newer take has reached it, the model's check after an "interrupted"
answer for example, no late effect of an older take is accepted there. A check that goes
to another system does not protect this one. Three limits:

- If the run's storage is restored from an older backup, epochs go back, and the system
  refuses the run's legitimate effects until the epoch passes its high-water mark. A
  wiped storage gives the run a new `start`, which is harmless.
- `abandon` of a run whose worker is frozen runs no tool, so nothing newer reaches the
  system and a late effect of the frozen worker is not refused.
- A tool that cannot reach such a system gains nothing from the token and may ignore
  it; the edge then stays as section 26.6 states it.

**Tests.** A tool sees the token with the run, its start and the take's epoch; a `Safe`
call run again after a crash sees the same key and a higher epoch. In the two-worker
tests, a frozen worker's late effect carries a lower epoch than the take that answered
its call "interrupted".

## Outcomes

Phase 2 fixed the findings in this row. "Accepted" findings keep the item as it is, for
the reason given above; the owner confirms them with this file. The three owner
findings are implemented as recommended, each in its own commit, so that a different
decision is one revert; the owner accepted all three on 2026-12-03.

| # | Outcome |
|---|---|
| 1 | Fixed: `check_format` is `pub(crate)` |
| 2 | Fixed: the inherent `fail_next_append` methods are gone; the backends' `AppendFaults` impls remain, behind `conformance`; both examples crash by dropping the run's future |
| 3 | Fixed: `rig_durable::rig_agent` and `rig_durable::rig_core`; the crate docs, the README and the examples use them |
| 4 | Fixed: `resume(id: RunId, ..)` |
| 5 | Accepted |
| 6 | Fixed, with `StorageError::backend` |
| 7 | Fixed; `Event::encode` stays public and says what for |
| 8 | Accepted |
| 9 | owner: accepted on 2026-12-03. Implemented as recommended (commit "a random start id in every idempotency key"): `RunStarted.start`, keys `{run}/{start}/{turn}/{index}`, `IdempotencyKey::new`, `#[non_exhaustive]`. A test checks that a retried `start` by another worker keeps the committed start id and refuses another input. Decoding a `RunStarted` checks that `start` is 32 lowercase hex digits (`DecodeError::InvalidStart`); the constructors of the key and the token do not check it, and say so |
| 10 | Fixed: `RunIdError::ControlCharacter`; the header and length notes are on `IdempotencyKey` |
| 11 | owner: accepted on 2026-12-03. Implemented as recommended (commit "rename the browser feature to opfs") |
| 12 | owner: accepted on 2026-12-03. Implemented as recommended (commit "non_exhaustive options with setters"); `RetryPolicy` is no longer `Copy` |
| 13 | Fixed: the `Storage` docs |
| 14 | Accepted |
| 15 | Accepted |
| 16 | Accepted |
| 17 | Accepted |
| 18 | Fixed: `runs_are_send` covers `Unpin`, `Send + Sync` of `DurableAgent` over `MemoryStorage` and `Arc<dyn Storage>`, the futures over `Arc<dyn Storage>` and the error types; `sqlite_runs_are_send` covers `SqliteStorage` |
| 19 | Fixed |
| 20 | Fixed; the examples, the browser test harness and the README print the chain, and so does a message recorded in the log: a run that ends because an event cannot be recorded keeps the whole cause, serde's error included, in its `RunFailure.message` |
| 21 | Fixed |
| 22 | Accepted |
| 23 | Accepted |
| 24 | Accepted |
| 25 | Fixed: stated on `IdempotencyKey` and `FencingToken`; neither refuses unknown fields, which their tests check |
| 26 | Fixed: the `conformance` module docs |
| 27 | Accepted; stated in "Versions and stability" |
| 28 | Accepted |
| 29 | Done as proposed: `cargo-semver-checks` 0.52.0, built from crates.io, runs on the crate with `--only-explicit-features --features conformance,sqlite --baseline-rev 3bd9e35`. At version 0.0.1 every change may break, so it skips all 279 checks; with `--release-type patch` it runs 235 and reports this row's breaking changes: a removed derive (`Copy` on `RetryPolicy`), enums and structs marked `#[non_exhaustive]`, a variant added to an exhaustive enum (`RunIdError`), the renamed feature, and the removed `check_format`. It does not see a changed parameter type (`resume`), an added `Unpin`, or the removed inherent `fail_next_append`, which a trait method of the same name now covers under `conformance`. The CI job is left to D-12 or later, once a baseline is published |
| 30 | Fixed: the design-note link, the backends' docs, the `Event` docs, the features table, `doc(cfg)` on docs.rs |
| 31 | Fixed: "Versions and stability" in the crate docs and the README |
| 32 | Fixed (commit "a fencing token in the tool context"), on top of finding 9's start id: `FencingToken { run, start, epoch }` under `rig_durable.fencing_token`, documented as above. A test checks a call run again by a later take: same key, higher epoch. The two-worker audit checks every effect's token: its epoch is that of the take that committed its intent, and a late effect's is below the holder's. With the token's epoch fixed at 1, the two-worker tests and the agent test fail |
| 33 | Fixed: `+ Unpin` on both streams |
| 34 | Accepted |
| 35 | Fixed: one predicate in `lib.rs` and `Cargo.toml` |
| 36 | Fixed |

## Owner decisions

The coordinator implements the recommendation while the owner decides; each owner change
is its own commit, so that it can be reverted:

- #12 (`ec54c8a`) and #11 (`e49c520`) each revert alone. #11 conflicts only in the
  bullets of the design note's section 27.
- #9 reverts as two separate reverts: first `4dfc2c5` (the fencing token, which needs
  `start`), then `d1082af`. Both at once with `--no-commit` conflict in the code.

| # | Decision | Recommendation | Status |
|---|---|---|---|
| 9 | Make `IdempotencyKey` unique across logs and across a reused run id, or only document its scope | (a) a random `start` in `RunStarted`, format 1 changed in place, one key form; (b) `#[non_exhaustive]` with `IdempotencyKey::new` | owner: accepted on 2026-12-03 |
| 11 | Name of the browser feature | Rename `browser` to `opfs` | owner: accepted on 2026-12-03 |
| 12 | How the options grow | `#[non_exhaustive]` with `with_*` setters on `DurableOptions`, `RunOptions`, `RetryPolicy` and `RunInput`; `RetryPolicy` drops `Copy` | owner: accepted on 2026-12-03 |

## Review

The advisor reviewed the findings before any code changed. It found most proposals
right, two to reshape (9 and 32) and three hazards missing. Each point and what was done:

| # | Point | Done |
|---|---|---|
| B1 | Blocking. Finding 9's migration is wrong: the crate is unreleased, no format-1 log needs keeping. Change format 1 in place, with a required `start` and one key form; format 2 with an upcast only if the owner has logs to keep | Finding 9 reshaped |
| B2 | Blocking. Finding 32 inherits finding 9's scope problem and fails worse: keyed by run id, a system that saw epoch 5 from one log refuses every effect of another log's run at epoch 1. The token is `{ run, start, epoch }`, the high-water mark is per `(run, start)`, and the promise is "within one run start", not "across delete", which would forbid pruning lease rows. If 9(a) is declined, defer the token | Finding 32 reshaped |
| B3 | Blocking. `deny_unknown_fields` on a context value defeats the stability promise: an older tool fails to decode a key that gained a field | Finding 25: dropped from `IdempotencyKey` and `FencingToken`, fields only ever added |
| B4 | Blocking. `#[non_exhaustive]` on the key and the token leaves tool authors unable to build one for tests; say what type `start` is | Constructors `IdempotencyKey::new` and `FencingToken::new`; `start` is a `String` of 32 lowercase hex digits (findings 9, 32) |
| B5 | Blocking. Missed hazard: `stream` and `resume_stream` are `Unpin` by accident | Finding 33 |
| B6 | Blocking. Finding 32's docs omit that the system compares and stores the epoch atomically with the effect, that a storage restored from a backup rolls epochs back, and that `abandon` during a freeze stays unfenced | Added to finding 32's docs |
| 1 | Finding 9: read `start` from the committed `RunStarted`, never from what a racing `start` drew; `same_input` compares only prompt and history, so `RunIdReused` is unaffected; test both | Stated in finding 9; tests added |
| 2 | Finding 10: also document that a non-ASCII id makes the key unusable as an HTTP header value, and that some services cap keys at 64 characters | Finding 10 |
| 3 | Finding 1: `check_format` is only called by the crate; make it `pub(crate)` | Finding 1 |
| 4 | `rig_durable::kind` is a generic root name: rename it or accept it explicitly | Finding 34: accepted |
| 5 | Finding 20: `{e}` of a storage error prints only its own message; make the examples and the README print the chain; consider `StorageError::backend` | Findings 20 and 6 |
| 6 | Finding 7: with the event structs unbuildable outside, say why `Event::encode` stays public | Finding 7: it re-encodes events read from a log |
| 7 | Finding 12: `RetryPolicy` is `Copy`; drop it now or note it | Finding 12: dropped with the owner change |
| 8 | Finding 23: the gates test `target_arch = "wasm32"` and `Cargo.toml` also `target_os = "unknown"`; use one predicate | Finding 35 |
| 9 | Finding 30: `doc(cfg)` on docs.rs; the design-note link must be an absolute URL | Finding 30 |
| 10 | Finding 31: state the MSRV policy | Finding 31 |
| 11 | Finding 3: the `=0.47.2` pin makes a dependent that needs `^0.47.3` fail to resolve | Finding 31 |
| 12 | The surface table omits some items; none needs a change | Table completed |
| 13 | The `Cargo.toml` description names SQLite, which is not the default | Finding 36 |
