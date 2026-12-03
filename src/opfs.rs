//! A browser SQLite [`Storage`] in the Origin Private File System (design note, sections
//! 12, 14 and 23). Enabled by the `browser` feature; built for `wasm32` only.
//!
//! It is the native backend's code, `SqliteStorage`, on SQLite compiled to Wasm by
//! `sqlite-wasm-rs`, with its file in OPFS through the sync-access-handle pool VFS of
//! `sqlite-wasm-vfs`. Only the opening differs.

use std::cell::RefCell;
use std::collections::HashMap;
use std::rc::{Rc, Weak};

use futures_util::lock::Mutex;
use rig_core::wasm_compat::WasmBoxedFuture as BoxFuture;
use rusqlite::{Connection, OpenFlags};
use sqlite_wasm_rs::WasmOsCallback;
use sqlite_wasm_rs::vfs::VfsFilesManager;
use sqlite_wasm_vfs::sahpool::{self, OpfsSAHPoolCfgBuilder};

use crate::id::{RunId, Seq};
use crate::sqlite::SqliteStorage;
use crate::storage::{Acquired, Fence, Lease, NewEvent, Storage, StorageError, StoredEvent};

/// The SQLite name of the VFS this module installs.
const VFS: &str = "rig-durable-opfs";

/// The OPFS directory that holds the VFS's pool of files.
const DIRECTORY: &str = "rig-durable";

/// The journal mode. The pool VFS has no shared memory, so SQLite cannot use a WAL on it
/// except in exclusive locking mode; the rollback journal is the mode the VFS is made
/// for (section 23).
const JOURNAL: &str = "delete";

/// Free pool slots kept beyond the files in use: one for a database being created, one
/// for its rollback journal, which exists during each write transaction, and one spare
/// for a statement journal that spills to a file.
const SPARE_SLOTS: usize = 3;

/// Makes [`OpfsStorage::open`] calls in one worker run one at a time, so that two of
/// them never open one database twice or manage the pool at once.
static OPENING: Mutex<()> = Mutex::new(());

thread_local! {
    /// The databases open in this worker, by name.
    static OPEN: RefCell<HashMap<String, Weak<Opened>>> = RefCell::new(HashMap::new());
}

/// Keeps events and lease rows in a SQLite database in the browser's Origin Private
/// File System (OPFS), so that a run survives a reload of the page and a restart of the
/// browser.
///
/// With the `browser` feature, on `wasm32-unknown-unknown` only: the feature is a
/// compile error on any other target. It is SQLite compiled to Wasm by `sqlite-wasm-rs`,
/// running the native backend's SQL, with its file in OPFS through the sync-access-handle
/// pool VFS of `sqlite-wasm-vfs`. Its docs are not on docs.rs, which builds for a native
/// target: `cargo doc --target wasm32-unknown-unknown --features browser` builds them.
///
/// **One dedicated worker.** OPFS sync access handles exist only in a dedicated Web
/// Worker, so [`open`](Self::open) works only there, in a secure context (`https:` or
/// `http://localhost`). The storage, the `DurableAgent` and the agent run in that one
/// worker (design note, section 14). Nothing here is `Send`; a storage is shared within
/// the worker by cloning it.
///
/// **One worker per database.** The first `open` in a worker installs a pool VFS that
/// takes an exclusive sync access handle on each of its files, in the OPFS directory
/// `rig-durable`. While that worker lives, every other worker of the origin, in this tab
/// or another, fails to open, with a [`StorageError::Backend`] that holds the browser's
/// `NoModificationAllowedError`. That lock is what lets a host with a stable owner id
/// reclaim its own leases (section 11). When the page is reloaded the old worker's
/// handles may outlive it for a moment, so a host retries a failed `open` for a few
/// seconds; a host with several tabs elects one worker to open the database, for example
/// with a Web Lock, and forwards the other tabs' calls to it.
///
/// **One connection per database.** The pool VFS does not coordinate two connections to
/// one file, so a second `open` of a name already open in this worker returns a handle
/// to the same connection, as a clone does.
///
/// **Durability.** The database uses a rollback journal (`journal_mode = DELETE`) with
/// `synchronous = FULL`: a commit flushes the journal and the database file through the
/// access handle's `flush()` before `append` returns `Ok`. The browser tests check that
/// the log survives a reload, a restart of the browser, and the browser being killed
/// while it appends; they cannot check a power cut, and no claim is made for one. A
/// browser may evict the origin's storage under pressure unless the page has called
/// `navigator.storage.persist()`, which is the host's call to make.
///
/// The SQL is that of the native backend: every write is one transaction, done in the
/// first poll of its future, so a dropped future has done its work completely or not at
/// all. Errors from the browser are stringified into
/// [`StorageError::Backend`], since a JavaScript value is neither `Send` nor an `Error`.
#[derive(Clone, Debug)]
#[cfg_attr(docsrs, doc(cfg(feature = "browser")))]
pub struct OpfsStorage {
    inner: Rc<Opened>,
}

/// One open database, registered in [`OPEN`] while it lives.
#[derive(Debug)]
struct Opened {
    name: String,
    sql: SqliteStorage,
}

impl Drop for Opened {
    fn drop(&mut self) {
        // The entry is this database's own: a name is opened again only once no
        // `Opened` of it is alive. The connection closes after this, with `sql`.
        let _ = OPEN.try_with(|open| open.borrow_mut().remove(&self.name));
    }
}

/// An error from the browser or the pool VFS, as text.
#[derive(Debug, thiserror::Error)]
#[error("{what}: {message}")]
struct OpfsError {
    what: &'static str,
    message: String,
}

fn opfs_error(what: &'static str, error: impl std::fmt::Display) -> StorageError {
    StorageError::Backend(Box::new(OpfsError {
        what,
        message: error.to_string(),
    }))
}

impl OpfsStorage {
    /// Opens the database `name` in OPFS, creating it and its tables if they are
    /// missing, or returns the one already open under that name in this worker.
    ///
    /// `name` is a file name in the pool, such as `"runs.db"`, of at most 499 bytes;
    /// the pool keeps its files in the OPFS directory `rig-durable`. Sets
    /// `journal_mode = DELETE` and `synchronous = FULL`, creates or migrates the tables
    /// as the native backend does, and refuses a database written by a newer version of
    /// this crate.
    ///
    /// Fails with [`StorageError::Backend`] outside a dedicated worker, outside a secure
    /// context, and while another worker holds the pool.
    pub async fn open(name: &str) -> Result<Self, StorageError> {
        if name.is_empty() || name == ":memory:" {
            return Err(opfs_error(
                "open",
                format!("{name:?} does not name a database file"),
            ));
        }
        let _opening = OPENING.lock().await;
        if let Some(inner) = OPEN.with(|open| open.borrow().get(name).and_then(Weak::upgrade)) {
            return Ok(Self { inner });
        }
        // Installs the pool on the first call in this worker and reuses it after.
        let config = OpfsSAHPoolCfgBuilder::new()
            .vfs_name(VFS)
            .directory(DIRECTORY)
            .build();
        let pool = sahpool::install::<WasmOsCallback>(&config, false)
            .await
            .map_err(|error| opfs_error("install the OPFS pool", error))?;
        let files = pool
            .len()
            .map_err(|error| opfs_error("list the OPFS pool", error))?;
        pool.ensure_capacity(files + SPARE_SLOTS)
            .await
            .map_err(|error| opfs_error("grow the OPFS pool", error))?;
        // No `SQLITE_OPEN_URI`: a `file:` name must not choose another VFS.
        let flags = OpenFlags::SQLITE_OPEN_READ_WRITE
            | OpenFlags::SQLITE_OPEN_CREATE
            | OpenFlags::SQLITE_OPEN_NO_MUTEX;
        let conn = Connection::open_with_flags_and_vfs(name, flags, VFS)?;
        let sql = SqliteStorage::init(conn, Some(JOURNAL))?;
        let inner = Rc::new(Opened {
            name: name.to_owned(),
            sql,
        });
        OPEN.with(|open| {
            open.borrow_mut()
                .insert(name.to_owned(), Rc::downgrade(&inner))
        });
        Ok(Self { inner })
    }
}

impl Storage for OpfsStorage {
    fn append<'a>(
        &'a self,
        run: &'a RunId,
        fence: &'a Fence,
        after: Seq,
        events: &'a [NewEvent],
    ) -> BoxFuture<'a, Result<Seq, StorageError>> {
        self.inner.sql.append(run, fence, after, events)
    }

    fn load<'a>(
        &'a self,
        run: &'a RunId,
        after: Seq,
    ) -> BoxFuture<'a, Result<Vec<StoredEvent>, StorageError>> {
        self.inner.sql.load(run, after)
    }

    fn acquire<'a>(
        &'a self,
        run: &'a RunId,
        owner: &'a str,
        ttl_ms: u64,
        now_ms: u64,
        reclaim: bool,
    ) -> BoxFuture<'a, Result<Acquired, StorageError>> {
        self.inner.sql.acquire(run, owner, ttl_ms, now_ms, reclaim)
    }

    fn renew<'a>(
        &'a self,
        lease: &'a Lease,
        ttl_ms: u64,
        now_ms: u64,
    ) -> BoxFuture<'a, Result<Option<Lease>, StorageError>> {
        self.inner.sql.renew(lease, ttl_ms, now_ms)
    }

    fn release<'a>(&'a self, lease: &'a Lease) -> BoxFuture<'a, Result<(), StorageError>> {
        self.inner.sql.release(lease)
    }

    fn delete<'a>(&'a self, run: &'a RunId) -> BoxFuture<'a, Result<(), StorageError>> {
        self.inner.sql.delete(run)
    }

    fn open_runs(&self) -> BoxFuture<'_, Result<Vec<RunId>, StorageError>> {
        self.inner.sql.open_runs()
    }
}

#[cfg(any(test, feature = "conformance"))]
impl crate::conformance::AppendFaults for OpfsStorage {
    /// Fails the next append on this database, as the native backend does: with
    /// [`AppendFault::BeforeCommit`](crate::AppendFault::BeforeCommit) the events are written into the transaction and it
    /// is rolled back; with [`AppendFault::AfterCommit`](crate::AppendFault::AfterCommit) the append commits and then
    /// fails.
    fn fail_next_append(&self, fault: crate::AppendFault) {
        self.inner.sql.set_fault(fault);
    }
}
