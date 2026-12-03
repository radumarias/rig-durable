//! Durable, crash-and-resume runs for [Rig](https://github.com/0xPlaygrounds/rig) agents.
//!
//! `rig-durable` wraps a Rig agent so that every step of a run is appended to an event
//! log before it takes effect. After a restart the run is replayed from the log and
//! continues where it stopped, and no tool call with side effects runs twice.
//!
//! The design follows [Pi Durable](https://github.com/earendil-works/pi/tree/main/packages/durable)
//! (`@earendil-works/pi-durable`, by the Pi authors): commit the intent, perform the
//! effect, commit the outcome. Many thanks to them; `docs/design.md` in the repository
//! says what is taken from it and what differs.
//!
//! # Quick start
//!
//! Build a Rig [`Agent`](rig_agent::Agent) as usual, wrap it in a [`DurableAgent`] with a
//! [`Storage`], and give each run an id of your choice. This one keeps its log in memory
//! and uses a scripted model, so that it runs offline; use a file-backed storage and a
//! real model in an application.
//!
//! ```
//! use futures::executor::block_on;
//! use rig_agent::AgentBuilder;
//! use rig_agent::test_utils::{MockCompletionModel, MockTurn};
//! use rig_core::tool::ToolContext;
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
//! a service that deduplicates.
//!
//! A tool call the run stopped during is answered "interrupted, may or may not have taken
//! effect" and is not run again, unless the tool is annotated as read-only or
//! idempotent. A model call the run stopped during is sent again with its recorded
//! request.
//!
//! # Where the log is kept
//!
//! The log is kept by a [`Storage`]. [`MemoryStorage`] keeps it in memory. With the
//! `sqlite` feature, on native targets, `SqliteStorage` keeps it in a SQLite file. With
//! the `browser` feature, on `wasm32` in a dedicated Web Worker, `OpfsStorage` keeps it in
//! a SQLite file in the browser's Origin Private File System. With the `conformance`
//! feature, the `conformance` module holds the suite that every [`Storage`] backend must
//! pass.
//!
//! # Starting, resuming and stopping
//!
//! [`DurableAgent::start`] and [`DurableAgent::stream`] start a run, or find the run a
//! retried call started. [`DurableAgent::resume`] and [`DurableAgent::resume_stream`]
//! continue a run that a crash, a dropped future or [`DurableAgent::suspend`] stopped, by
//! replaying its log, and [`DurableAgent::abandon`] ends one that cannot go on. A run is
//! driven by one worker at a time, which holds its lease and renews it while it drives
//! the run; another worker takes the run over only once the lease has lapsed, and the
//! first is then fenced out of the log. The design is in `docs/design.md` in the
//! repository.

#![forbid(unsafe_code)]

mod agent;
mod clock;
#[cfg(any(test, feature = "conformance"))]
pub mod conformance;
mod driver;
mod error;
mod event;
mod id;
mod memory;
#[cfg(all(feature = "browser", target_arch = "wasm32"))]
mod opfs;
// The browser backend runs the native backend's SQL, so it builds this module too.
#[cfg(any(
    all(feature = "sqlite", not(target_arch = "wasm32")),
    all(feature = "browser", target_arch = "wasm32")
))]
mod sqlite;
mod storage;

#[cfg(all(feature = "sqlite", target_arch = "wasm32"))]
compile_error!(
    "the `sqlite` feature is the native backend and does not build for wasm32; \
     do not use `--all-features` there, list the features instead"
);

#[cfg(all(feature = "browser", not(target_arch = "wasm32")))]
compile_error!(
    "the `browser` feature is the OPFS backend and builds for wasm32 only; \
     do not use `--all-features` on a native target, list the features instead"
);

pub use agent::{DurableAgent, DurableOptions, Progress, RunInput};
pub use clock::{Clock, SystemClock};
pub use error::{BuildError, RunError};

pub use event::{
    DecodeError, Event, FailureKind, LOG_FORMAT, ModelCallFinished, ModelCallInterrupted,
    ModelCallStarted, ModelOutcome, RIG_AGENT_VERSION, RetryPolicy, RunFailure, RunFinished,
    RunOptions, RunResumed, RunStarted, RunSummary, RunSuspended, StreamedAnswer, ToolCallFinished,
    ToolCallInterrupted, ToolCallStarted, ToolOutcome, ToolReplay, Versions, check_format, kind,
};
pub use id::{IdempotencyKey, RunId, RunIdError, Seq};
pub use memory::{AppendFault, InjectedFault, MemoryStorage};
#[cfg(all(feature = "browser", target_arch = "wasm32"))]
pub use opfs::OpfsStorage;
#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
pub use sqlite::SqliteStorage;
pub use storage::{Acquired, Fence, Lease, NewEvent, Storage, StorageError, StoredEvent};
