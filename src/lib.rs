//! Durable, crash-and-resume runs for [Rig](https://github.com/0xPlaygrounds/rig) agents.
//!
//! `rig-durable` wraps a Rig agent so that every step of a run is appended to an event
//! log before it takes effect. After a restart the run is replayed from the log and
//! continues where it stopped, and no tool call with side effects runs twice.
//!
//! The design follows [Pi Durable](https://github.com/earendil-works/pi/tree/main/packages/durable)
//! (`@earendil-works/pi-durable`, by the Pi authors): commit the intent, perform the
//! effect, commit the outcome. Many thanks to them; the [design note] says what is taken
//! from it and what differs.
//!
//! [design note]: https://github.com/radumarias/rig-durable/blob/main/docs/design.md
//!
//! # Quick start
//!
//! Build a Rig [`Agent`](rig_agent::Agent) as usual, wrap it in a [`DurableAgent`] with a
//! [`Storage`], and give each run an id of your choice. This one keeps its log in memory
//! and uses a scripted model, so that it runs offline; use a file-backed storage and a
//! real model in an application.
//!
//! The Rig crates this build pins are re-exported as [`rig_agent`] and [`rig_core`].
//!
//! ```
//! use futures::executor::block_on;
//! use rig_durable::rig_agent::AgentBuilder;
//! use rig_durable::rig_agent::test_utils::{MockCompletionModel, MockTurn};
//! use rig_durable::rig_core::tool::ToolContext;
//! use rig_durable::{DurableAgent, DurableOptions, MemoryStorage, RunId, RunInput};
//!
//! let model = MockCompletionModel::from_turns([MockTurn::text("Hello from a durable run.")]);
//! let agent = AgentBuilder::new(model).preamble("Be brief.").build();
//! let durable = DurableAgent::new(agent, MemoryStorage::new(), DurableOptions::default())?;
//!
//! let run = RunId::new("chat-1")?;
//! // Calling `start` again with the same id and input finds the run instead of
//! // starting another, so a retried call is safe.
//! let response = block_on(durable.start(run, RunInput::new("Say hello"), ToolContext::new()))?;
//! assert_eq!(response.output(), "Hello from a durable run.");
//! # Ok::<(), Box<dyn std::error::Error>>(())
//! ```
//!
//! After a crash, start the process again over the same log, list the runs that were
//! cut off with [`DurableAgent::open_runs`] and continue each with
//! [`DurableAgent::resume`]. The `resume` example in the repository does this on a SQLite
//! file, with a tool that crashes the process right after it has done its work, and the
//! `examples/browser` crate does it in the browser:
//!
//! ```text
//! cargo run --example resume --features sqlite
//! node examples/browser/run.mjs
//! ```
//!
//! # How a run is made durable
//!
//! [`DurableAgent`] drives a Rig agent's runs itself, through Rig's `AgentRun` state
//! machine: it appends each prompt, model call and tool call to the run's log as an
//! [`Event`] before acting on it, and each outcome before using it. A tool finds the
//! call's [`IdempotencyKey`] in its `ToolContext`, the same on every attempt, to pass to
//! a service that deduplicates, and a [`FencingToken`], higher in each later take of the
//! run, to pass to a service that refuses a late effect of an older take.
//!
//! A tool call the run stopped during is answered "interrupted, may or may not have taken
//! effect" and is not run again, unless the tool is annotated as read-only or
//! idempotent. A model call the run stopped during is sent again with its recorded
//! request.
//!
//! # Where the log is kept, and the features
//!
//! The log is kept by a [`Storage`]. No feature is on by default.
//!
//! | Feature | Targets | Gives |
//! |---|---|---|
//! | (none) | all | [`MemoryStorage`]: the log in memory, for tests and runs that need not survive the process |
//! | `sqlite` | native only | `SqliteStorage`: a SQLite file, with a bundled SQLite |
//! | `opfs` | `wasm32-unknown-unknown` only | `OpfsStorage`: a SQLite file in the browser's Origin Private File System, in a dedicated Web Worker |
//! | `conformance` | all | the `conformance` module: the suite that every [`Storage`] backend must pass |
//! | `mcp` | native only | the `mcp` module: MCP tools through `rig-rmcp`, recorded and replayed like any other tool, their servers' hints not trusted by default |
//!
//! `sqlite` and `mcp` are a compile error on `wasm32`, and `opfs` on other targets, so
//! list the features instead of using `--all-features`. `OpfsStorage`'s docs are not on
//! docs.rs, which builds for a native target; `cargo doc --target wasm32-unknown-unknown
//! --features opfs` builds them.
//!
//! # Starting, resuming and stopping
//!
//! [`DurableAgent::start`] and [`DurableAgent::stream`] start a run, or find the run a
//! retried call started. [`DurableAgent::resume`] and [`DurableAgent::resume_stream`]
//! continue a run that a crash, a dropped future or [`DurableAgent::suspend`] stopped, by
//! replaying its log, and [`DurableAgent::abandon`] ends one that cannot go on.
//! [`DurableAgent::fork`] makes a new run from the steps of another before a turn, to
//! answer again without running the earlier tools again. A tool whose work outlives
//! the call (a CI job, a person's approval) publishes a [`Submitted`] handle, and a
//! [`LongPoll`] registered with [`DurableAgent::with_long_poll`] reads the work's state:
//! after a restart the work is polled again instead of being answered "interrupted",
//! and a run that would wait long parks itself ([`RunError::Parked`]). A run is
//! driven by one worker at a time, which holds its lease and renews it while it drives
//! the run; another worker takes the run over only once the lease has lapsed, and the
//! first is then fenced out of the log. The design is in the [design note]; the item
//! docs cite its sections.
//!
//! # Versions and stability
//!
//! - Each release pins one exact Rig version (`rig-core` and `rig-agent` `=0.47.2`),
//!   whose types are in this crate's API and in its log. A dependent that needs another
//!   Rig version fails to resolve. Upgrading Rig is a new minor release (`0.1` to
//!   `0.2`), and its changelog says whether unfinished runs written by the previous one
//!   carry over (design note, section 13).
//! - Every event records its log format ([`LOG_FORMAT`]). A build reads the logs of
//!   older builds; an older build refuses a newer log and leaves it untouched
//!   ([`RunError::LogTooNew`]).
//! - The form of an [`IdempotencyKey`], the context keys tools read and, with `mcp`, the
//!   MCP `_meta` keys are stable.
//! - A conformance case is added or tightened only in a minor release.
//! - The minimum supported Rust version, 1.97.1, is raised only in a minor release.
//! - With `sqlite` or `opfs`, `rusqlite` 0.43 is in the API (`from_connection` on
//!   `SqliteStorage` and `OpfsStorage`) and is re-exported as `rusqlite`. Upgrading it is
//!   a new minor release.

#![forbid(unsafe_code)]
#![cfg_attr(docsrs, feature(doc_cfg))]

mod agent;
mod clock;
#[cfg(any(test, feature = "conformance"))]
pub mod conformance;
mod driver;
mod error;
mod event;
mod id;
mod long;
#[cfg(all(feature = "mcp", not(target_arch = "wasm32")))]
#[cfg_attr(docsrs, doc(cfg(feature = "mcp")))]
pub mod mcp;
mod memory;
#[cfg(all(feature = "opfs", target_arch = "wasm32", target_os = "unknown"))]
mod opfs;
// The browser backend runs the native backend's SQL, so it builds this module too.
#[cfg(any(
    all(feature = "sqlite", not(target_arch = "wasm32")),
    all(feature = "opfs", target_arch = "wasm32", target_os = "unknown")
))]
mod sqlite;
mod storage;

#[cfg(all(feature = "sqlite", target_arch = "wasm32"))]
compile_error!(
    "the `sqlite` feature is the native backend and does not build for wasm32; \
     do not use `--all-features` there, list the features instead"
);

#[cfg(all(feature = "mcp", target_arch = "wasm32"))]
compile_error!(
    "the `mcp` feature (MCP tools through `rig-rmcp`) is native only and does not build \
     for wasm32; do not use `--all-features` there, list the features instead"
);

#[cfg(all(
    feature = "opfs",
    not(all(target_arch = "wasm32", target_os = "unknown"))
))]
compile_error!(
    "the `opfs` feature is the OPFS backend and builds for wasm32-unknown-unknown only; \
     do not use `--all-features` on another target, list the features instead"
);

/// The `rig-agent` crate this build pins, whose types are in this crate's API.
pub use rig_agent;
/// The `rig-core` crate this build pins, whose types are in this crate's API.
pub use rig_core;
/// The `rusqlite` crate this build uses, whose `Connection` a host hands to
/// `SqliteStorage::from_connection` or `OpfsStorage::from_connection`.
#[cfg(any(
    all(feature = "sqlite", not(target_arch = "wasm32")),
    all(feature = "opfs", target_arch = "wasm32", target_os = "unknown")
))]
#[cfg_attr(docsrs, doc(cfg(any(feature = "sqlite", feature = "opfs"))))]
pub use rusqlite;

pub use agent::{DroppedCall, DurableAgent, DurableOptions, Forked, Progress, RunInput};
pub use clock::{Clock, SystemClock};
pub use error::{BuildError, RunError};

pub use event::{
    DecodeError, Event, FailureKind, ForkOrigin, LOG_FORMAT, ModelCallFinished,
    ModelCallInterrupted, ModelCallStarted, ModelOutcome, RIG_AGENT_VERSION, RetryPolicy,
    RunFailure, RunFinished, RunOptions, RunResumed, RunStarted, RunSummary, RunSuspended,
    StreamedAnswer, ToolCallFinished, ToolCallInterrupted, ToolCallStarted, ToolCallSubmitted,
    ToolOutcome, ToolReplay, Versions, kind,
};
pub use id::{FencingToken, IdempotencyKey, RunId, RunIdError, Seq};
pub use long::{LongPoll, Polled, Submitted};
pub use memory::{AppendFault, InjectedFault, MemoryStorage};
#[cfg(all(feature = "opfs", target_arch = "wasm32", target_os = "unknown"))]
pub use opfs::OpfsStorage;
#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
pub use sqlite::SqliteStorage;
pub use storage::{Acquired, Fence, Lease, NewEvent, Storage, StorageError, StoredEvent};
