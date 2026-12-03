//! Durable, crash-and-resume runs for [Rig](https://github.com/0xPlaygrounds/rig) agents.
//!
//! `rig-durable` wraps a Rig agent so that every step of a run is appended to an event
//! log before it takes effect. After a restart the run is replayed from the log and
//! continues where it stopped, and no tool call runs twice.
//!
//! [`DurableAgent`] drives a Rig agent's runs itself, through Rig's
//! `AgentRun` state machine: it appends each prompt, model call and tool call to the
//! run's log as an [`Event`] before acting on it, and each outcome before using it. A tool
//! finds the call's [`IdempotencyKey`] in its `ToolContext`.
//!
//! The log is kept by a [`Storage`]. [`MemoryStorage`] keeps it in memory. With the
//! `sqlite` feature, on native targets, [`SqliteStorage`] keeps it in a SQLite file. With
//! the `browser` feature, on `wasm32` in a dedicated Web Worker, `OpfsStorage` keeps it in
//! a SQLite file in the browser's Origin Private File System. With the `conformance`
//! feature, the `conformance` module holds the suite that every [`Storage`] backend must
//! pass.
//!
//! [`DurableAgent::start`] and [`DurableAgent::stream`] start a run, or find the run a
//! retried call started. [`DurableAgent::resume`] and [`DurableAgent::resume_stream`]
//! continue a run that a crash, a dropped future or [`DurableAgent::suspend`] stopped, by
//! replaying its log, and [`DurableAgent::abandon`] ends one that cannot go on. Leases
//! are not renewed yet while a run is driven: until they are, a step that outlasts
//! `lease_ttl_ms` lets a waiting worker take the run over. The design is in
//! `docs/design.md` in the repository.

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
