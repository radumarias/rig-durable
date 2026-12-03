//! The [`Storage`] trait, its rows and its errors (design note, sections 11 and 12).

use std::sync::Arc;

use rig_core::wasm_compat::{WasmBoxedFuture as BoxFuture, WasmCompatSend, WasmCompatSync};

use crate::id::{RunId, Seq};

/// An event to append, already encoded by [`Event::encode`](crate::Event::encode).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NewEvent {
    /// The log format the body is written in ([`LOG_FORMAT`](crate::LOG_FORMAT)).
    pub format: u16,
    /// The event's kind, one of the names in [`kind`](crate::kind).
    pub kind: &'static str,
    /// Wall-clock time from the clock, in milliseconds since the Unix epoch. For people:
    /// no decision reads it.
    pub at_ms: u64,
    /// The event, as JSON.
    pub body: String,
}

/// An event as a backend stores it. Decode it with [`StoredEvent::decode`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoredEvent {
    /// Position in the run's log.
    pub seq: Seq,
    /// The log format the body is written in.
    pub format: u16,
    /// The event's kind, one of the names in [`kind`](crate::kind).
    pub kind: String,
    /// Wall-clock time at append, in milliseconds since the Unix epoch.
    pub at_ms: u64,
    /// The event, as JSON.
    pub body: String,
}

impl StoredEvent {
    /// The stored form of `event`, as a backend would return it at `seq`.
    pub fn from_new(seq: Seq, event: &NewEvent) -> Self {
        Self {
            seq,
            format: event.format,
            kind: event.kind.to_owned(),
            at_ms: event.at_ms,
            body: event.body.clone(),
        }
    }
}

/// Who holds a lease, and which take of it. An append is accepted only while the
/// lease row holds both.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Fence {
    /// The lease owner's id.
    pub owner: String,
    /// Raised by one at every take of the run's lease; never decreases.
    pub epoch: u64,
}

/// A lease on one run, held by one worker.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Lease {
    /// The leased run.
    pub run: RunId,
    /// The holder and the take.
    pub fence: Fence,
    /// When a waiting worker may take the run over. Never checked at append.
    pub expires_at_ms: u64,
}

/// The answer of [`Storage::acquire`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Acquired {
    /// The lease was taken.
    Taken(Lease),
    /// Another owner holds the lease.
    Held {
        /// The holder.
        owner: String,
        /// When the holder's lease expires, unless it is renewed.
        expires_at_ms: u64,
    },
}

/// An error from a [`Storage`] call.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum StorageError {
    /// The lease row holds another owner or epoch.
    #[error("the run's lease was taken by another owner or epoch")]
    Fenced,
    /// The `after` given to [`Storage::append`] was not the run's last seq.
    #[error("the run's last seq is {last}")]
    Conflict {
        /// The run's last seq.
        last: Seq,
    },
    /// [`Storage::delete`] of a run whose last event is not `RunFinished`.
    #[error("the run is not finished")]
    NotFinished,
    /// The backend failed. The backend's error is the `source()`.
    #[error("the storage backend failed")]
    Backend(#[source] Box<dyn std::error::Error + Send + Sync>),
}

impl StorageError {
    /// A [`StorageError::Backend`] holding `error`.
    pub fn backend(error: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> Self {
        StorageError::Backend(error.into())
    }
}

/// Where a run's events and its lease row are kept.
///
/// Storage stores encoded events and does not decode them. Every implementation must
/// pass the conformance suite, `rig_durable::conformance` with the `conformance`
/// feature. `append` returns `Ok` only once its events are durable.
///
/// A worker renews its lease beside the run it drives, so a `renew` future may be
/// polled while an `append` or `load` future of the same worker is pending: the calls
/// must not wait on each other, for example by holding a lock across an `.await`. Each
/// call must return, or fail after a timeout: a `renew` that never returns stops the
/// renewal of its take, whose lease then lapses while the take goes on.
///
/// The futures are `Send` on native targets and not on Wasm, as
/// [`WasmBoxedFuture`](rig_core::wasm_compat::WasmBoxedFuture) is.
///
/// **Implementing a backend.** The trait is open, for backends outside this crate. A
/// method added to it later comes with a default body when a safe default exists, and
/// otherwise in a breaking release. The impl for `Arc<S>` forwards every method, so an
/// `Arc` of a backend behaves as the backend; a backend that wraps another should
/// forward every method too, defaults included.
pub trait Storage: WasmCompatSend + WasmCompatSync {
    /// Appends `events` as `after + 1 ..` in one transaction, if the lease row holds
    /// `fence` and the run's last seq is `after`. When this returns `Ok`, the events are
    /// durable. Returns the last seq.
    ///
    /// Refuses with [`StorageError::Fenced`] when the lease row holds another owner or
    /// epoch (or there is no row), then with [`StorageError::Conflict`] when `after` is
    /// not the last seq. Expiry is not checked.
    fn append<'a>(
        &'a self,
        run: &'a RunId,
        fence: &'a Fence,
        after: Seq,
        events: &'a [NewEvent],
    ) -> BoxFuture<'a, Result<Seq, StorageError>>;

    /// The events after `after`, in seq order. Empty for an unknown run.
    fn load<'a>(
        &'a self,
        run: &'a RunId,
        after: Seq,
    ) -> BoxFuture<'a, Result<Vec<StoredEvent>, StorageError>>;

    /// Takes the lease when there is none, when it has expired (`now_ms >=
    /// expires_at_ms`) or was released, or, only when `reclaim` is true, when `owner`
    /// already holds it. Every take raises the epoch by one.
    fn acquire<'a>(
        &'a self,
        run: &'a RunId,
        owner: &'a str,
        ttl_ms: u64,
        now_ms: u64,
        reclaim: bool,
    ) -> BoxFuture<'a, Result<Acquired, StorageError>>;

    /// Extends the lease to `now_ms + ttl_ms` if the row still holds its owner and
    /// epoch, also after expiry. `None` when the lease was taken by someone else.
    fn renew<'a>(
        &'a self,
        lease: &'a Lease,
        ttl_ms: u64,
        now_ms: u64,
    ) -> BoxFuture<'a, Result<Option<Lease>, StorageError>>;

    /// Ends the lease if the row still holds its owner and epoch; keeps the row and its
    /// epoch. Does nothing otherwise.
    fn release<'a>(&'a self, lease: &'a Lease) -> BoxFuture<'a, Result<(), StorageError>>;

    /// Deletes the events of a run whose last event is `run_finished`, and refuses any
    /// other run with [`StorageError::NotFinished`]. `Ok` for an unknown run. Keeps its
    /// lease row.
    fn delete<'a>(&'a self, run: &'a RunId) -> BoxFuture<'a, Result<(), StorageError>>;

    /// Runs whose last event is not `run_finished`, in [`RunId`] order (the byte order
    /// of the ids). A run with no events is not listed.
    fn open_runs(&self) -> BoxFuture<'_, Result<Vec<RunId>, StorageError>>;
}

impl<S: Storage + ?Sized> Storage for Arc<S> {
    fn append<'a>(
        &'a self,
        run: &'a RunId,
        fence: &'a Fence,
        after: Seq,
        events: &'a [NewEvent],
    ) -> BoxFuture<'a, Result<Seq, StorageError>> {
        (**self).append(run, fence, after, events)
    }

    fn load<'a>(
        &'a self,
        run: &'a RunId,
        after: Seq,
    ) -> BoxFuture<'a, Result<Vec<StoredEvent>, StorageError>> {
        (**self).load(run, after)
    }

    fn acquire<'a>(
        &'a self,
        run: &'a RunId,
        owner: &'a str,
        ttl_ms: u64,
        now_ms: u64,
        reclaim: bool,
    ) -> BoxFuture<'a, Result<Acquired, StorageError>> {
        (**self).acquire(run, owner, ttl_ms, now_ms, reclaim)
    }

    fn renew<'a>(
        &'a self,
        lease: &'a Lease,
        ttl_ms: u64,
        now_ms: u64,
    ) -> BoxFuture<'a, Result<Option<Lease>, StorageError>> {
        (**self).renew(lease, ttl_ms, now_ms)
    }

    fn release<'a>(&'a self, lease: &'a Lease) -> BoxFuture<'a, Result<(), StorageError>> {
        (**self).release(lease)
    }

    fn delete<'a>(&'a self, run: &'a RunId) -> BoxFuture<'a, Result<(), StorageError>> {
        (**self).delete(run)
    }

    fn open_runs(&self) -> BoxFuture<'_, Result<Vec<RunId>, StorageError>> {
        (**self).open_runs()
    }
}
