//! Durable, crash-and-resume runs for [Rig](https://github.com/0xPlaygrounds/rig) agents.
//!
//! `rig-durable` wraps a Rig agent so that every step of a run is appended to an event
//! log before it takes effect. After a restart the run is replayed from the log and
//! continues where it stopped, and no tool call runs twice.
//!
//! This release holds the core types: the identity types ([`RunId`], [`Seq`],
//! [`IdempotencyKey`]), the [`Event`]s of a run's log with their encoding and
//! [`LOG_FORMAT`], the [`Storage`] trait, and [`MemoryStorage`]. With the `conformance`
//! feature, the `conformance` module holds the suite that every [`Storage`] backend must
//! pass. With the `sqlite` feature, on native targets, [`SqliteStorage`] keeps the log in
//! a SQLite file. The driver arrives in later releases. The design is in `docs/design.md` in the
//! repository.

#![forbid(unsafe_code)]

#[cfg(any(test, feature = "conformance"))]
pub mod conformance;
mod event;
mod id;
mod memory;
#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
mod sqlite;
mod storage;

#[cfg(all(feature = "sqlite", target_arch = "wasm32"))]
compile_error!(
    "the `sqlite` feature is the native backend and does not build for wasm32; \
     do not use `--all-features` there, list the features instead"
);

pub use event::{
    DecodeError, Event, FailureKind, LOG_FORMAT, ModelCallFinished, ModelCallInterrupted,
    ModelCallStarted, ModelOutcome, RIG_AGENT_VERSION, RetryPolicy, RunFailure, RunFinished,
    RunOptions, RunResumed, RunStarted, RunSummary, RunSuspended, StreamedAnswer, ToolCallFinished,
    ToolCallInterrupted, ToolCallStarted, ToolOutcome, ToolReplay, Versions, check_format, kind,
};
pub use id::{IdempotencyKey, RunId, RunIdError, Seq};
pub use memory::{AppendFault, InjectedFault, MemoryStorage};
#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
pub use sqlite::SqliteStorage;
pub use storage::{Acquired, Fence, Lease, NewEvent, Storage, StorageError, StoredEvent};
