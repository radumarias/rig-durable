//! A browser SQLite [`Storage`] in the Origin Private File System (design note, sections
//! 12, 14 and 23). Enabled by the `opfs` feature; built for `wasm32` only.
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
use sqlite_wasm_vfs::sahpool::{self, OpfsSAHError, OpfsSAHPoolCfgBuilder};

use crate::id::{RunId, Seq};
use crate::sqlite::SqliteStorage;
use crate::storage::{Acquired, Fence, Lease, NewEvent, Storage, StorageError, StoredEvent};

/// The SQLite name of the VFS this module installs over [`DIRECTORY`]. The VFS over any
/// other directory `d` is named `rig-durable-opfs:d`.
const VFS: &str = "rig-durable-opfs";

/// The OPFS directory that holds the pool of [`OpfsStorage::open`].
const DIRECTORY: &str = "rig-durable";

/// The journal mode. The pool VFS has no shared memory, so SQLite cannot use a WAL on it
/// except in exclusive locking mode; the rollback journal is the mode the VFS is made
/// for (section 23).
const JOURNAL: &str = "delete";

/// Free pool slots kept beyond the files in use: one for a database being created, one
/// for its rollback journal, which exists during each write transaction, and one spare
/// for a statement journal that spills to a file.
const SPARE_SLOTS: usize = 3;

/// Makes [`OpfsStorage::open_in`] calls in one worker run one at a time, so that two of
/// them never open one database twice or manage a pool at once.
static OPENING: Mutex<()> = Mutex::new(());

/// A database opened by [`OpfsStorage::open_in`]: its pool's directory, normalized, and
/// its name in the pool.
type Key = (String, String);

thread_local! {
    /// The databases [`OpfsStorage::open_in`] opened in this worker, by directory and name.
    static OPEN: RefCell<HashMap<Key, Weak<Opened>>> = RefCell::new(HashMap::new());
}

/// Keeps events and lease rows in a SQLite database in the browser's Origin Private
/// File System (OPFS), so that a run survives a reload of the page and a restart of the
/// browser.
///
/// With the `opfs` feature, on `wasm32-unknown-unknown` only: the feature is a
/// compile error on any other target. It is SQLite compiled to Wasm by `sqlite-wasm-rs`,
/// running the native backend's SQL, with its file in OPFS through the sync-access-handle
/// pool VFS of `sqlite-wasm-vfs`. Its docs are not on docs.rs, which builds for a native
/// target: `cargo doc --target wasm32-unknown-unknown --features opfs` builds them.
///
/// **One dedicated worker.** OPFS sync access handles exist only in a dedicated Web
/// Worker, so [`open`](Self::open) works only there, in a secure context (`https:` or
/// `http://localhost`). The storage, the `DurableAgent` and the agent run in that one
/// worker (design note, section 14). Nothing here is `Send`; a storage is shared within
/// the worker by cloning it.
///
/// **Three ways to open.** [`open`](Self::open) keeps the database in rig-durable's own
/// pool, in the OPFS directory `rig-durable`. [`open_in`](Self::open_in) keeps it in a
/// pool over a directory the host names, such as one per vault or per account, so that
/// workers serving different directories run side by side.
/// [`from_connection`](Self::from_connection) takes a connection the host opened itself,
/// for example on the pool that holds the host's own data.
///
/// **One worker per directory.** A pool takes an exclusive sync access handle on each
/// file of its directory. While a worker has a directory's pool installed, every other
/// worker of the origin, in this tab or another, fails to open a database in that
/// directory, with a [`StorageError::Backend`] that holds the browser's
/// `NoModificationAllowedError`; a worker with another directory is not affected. That
/// lock is what lets a host with a stable owner id reclaim its own leases (section 11).
/// When the page is reloaded the old worker's handles may outlive it for a moment, so a
/// host retries a failed open for a few seconds; a host with several tabs on one
/// directory elects one worker to open it, for example with a Web Lock, and forwards the
/// other tabs' calls to it.
///
/// **One connection per database.** The pool VFS does not coordinate two connections to
/// one file, so a second `open` or `open_in` of a database already open in this worker
/// returns a handle to the same connection, as a clone does. A host that passes its own
/// connection to `from_connection` keeps to the same rule itself.
///
/// **Durability.** A database from `open` or `open_in` uses a rollback journal
/// (`journal_mode = DELETE`) with `synchronous = FULL`: a commit flushes the journal and
/// the database file through the access handle's `flush()` before `append` returns `Ok`.
/// The browser tests check that the log survives a reload, a restart of the browser,
/// and the browser being killed while it appends; they cannot check a power cut, and no
/// claim is made for one. A browser may evict the origin's storage under pressure unless
/// the page has called `navigator.storage.persist()`, which is the host's call to make.
///
/// The SQL is that of the native backend: every write is one transaction, done in the
/// first poll of its future, so a dropped future has done its work completely or not at
/// all. Errors from the browser are stringified into
/// [`StorageError::Backend`], since a JavaScript value is neither `Send` nor an `Error`.
#[derive(Clone, Debug)]
#[cfg_attr(docsrs, doc(cfg(feature = "opfs")))]
pub struct OpfsStorage {
    inner: Rc<Opened>,
}

/// One open database, registered in [`OPEN`] while it lives when `open_in` opened it.
#[derive(Debug)]
struct Opened {
    key: Option<Key>,
    sql: SqliteStorage,
}

impl Drop for Opened {
    fn drop(&mut self) {
        // The entry is this database's own: a database is opened again only once no
        // `Opened` of it is alive. The connection closes after this, with `sql`.
        if let Some(key) = &self.key {
            let _ = OPEN.try_with(|open| open.borrow_mut().remove(key));
        }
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

/// `directory` as the pool VFS normalizes it: its components without empty ones, joined
/// by `/`. Refuses what the pool would refuse: no component, `.`, `..` or a NUL.
fn normalize(directory: &str) -> Result<String, StorageError> {
    let parts: Vec<_> = directory
        .split('/')
        .filter(|part| !part.is_empty())
        .collect();
    if parts.is_empty()
        || parts
            .iter()
            .any(|part| matches!(*part, "." | "..") || part.contains('\0'))
    {
        return Err(opfs_error(
            "open",
            format!("{directory:?} does not name an OPFS directory"),
        ));
    }
    Ok(parts.join("/"))
}

/// The SQLite name of the VFS over the normalized `directory`.
fn vfs_name(directory: &str) -> String {
    if directory == DIRECTORY {
        VFS.to_owned()
    } else {
        format!("{VFS}:{directory}")
    }
}

impl OpfsStorage {
    /// Opens the database `name` in OPFS, creating it and its tables if they are
    /// missing, or returns the one already open under that name in this worker.
    ///
    /// The same as [`open_in`](Self::open_in) with the directory `rig-durable`: the pool
    /// keeps its files there, so one worker of the origin at a time can use it.
    ///
    /// Fails with [`StorageError::Backend`] outside a dedicated worker, outside a secure
    /// context, and while another worker holds the pool.
    pub async fn open(name: &str) -> Result<Self, StorageError> {
        Self::open_in(DIRECTORY, name).await
    }

    /// Opens the database `name` in a pool over the OPFS directory `directory`, creating
    /// the directory, the database and its tables if they are missing, or returns the one
    /// already open under that directory and name in this worker.
    ///
    /// `directory` is a path from the origin's OPFS root, such as `"my-app/vault-1"`;
    /// empty components are ignored, and `.`, `..` and NUL are refused. `name` is a file
    /// name in the pool, such as `"agent.sqlite3"`, of at most 499 bytes. Each directory
    /// has its own pool, so a worker on one directory does not lock out a worker on
    /// another, and two directories may hold databases of the same name. The pool is
    /// installed on the first open in the directory in this worker, under the SQLite VFS
    /// name `rig-durable-opfs:<directory>` (`rig-durable-opfs` for `rig-durable`), and
    /// reused by every later open there; it stays installed while the worker lives.
    ///
    /// Sets `journal_mode = DELETE` and `synchronous = FULL`, creates or migrates the
    /// tables as the native backend does, and refuses a database written by a newer
    /// version of this crate.
    ///
    /// Fails with [`StorageError::Backend`] outside a dedicated worker, outside a secure
    /// context, while another worker holds the directory's pool, and when a pool that
    /// this crate did not install already holds the directory in this worker: a host
    /// that has its own pool there opens the database on that pool and passes the
    /// connection to [`from_connection`](Self::from_connection).
    pub async fn open_in(directory: &str, name: &str) -> Result<Self, StorageError> {
        if name.is_empty() || name == ":memory:" {
            return Err(opfs_error(
                "open",
                format!("{name:?} does not name a database file"),
            ));
        }
        let directory = normalize(directory)?;
        let key = (directory, name.to_owned());
        let _opening = OPENING.lock().await;
        if let Some(inner) = OPEN.with(|open| open.borrow().get(&key).and_then(Weak::upgrade)) {
            return Ok(Self { inner });
        }
        // Installs the directory's pool on its first open in this worker and reuses it
        // after.
        let vfs = vfs_name(&key.0);
        let config = OpfsSAHPoolCfgBuilder::new()
            .vfs_name(&vfs)
            .directory(&key.0)
            .build();
        let pool = match sahpool::install::<WasmOsCallback>(&config, false).await {
            Ok(pool) => pool,
            Err(OpfsSAHError::DirectoryInUse(directory)) => {
                return Err(opfs_error(
                    "install the OPFS pool",
                    format!(
                        "another pool in this worker holds the directory {directory:?}; \
                         open the database on that pool and pass the connection to \
                         OpfsStorage::from_connection"
                    ),
                ));
            }
            Err(error) => return Err(opfs_error("install the OPFS pool", error)),
        };
        if pool.is_paused() {
            pool.resume()
                .await
                .map_err(|error| opfs_error("resume the OPFS pool", error))?;
        }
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
        let conn = Connection::open_with_flags_and_vfs(name, flags, vfs.as_str())?;
        let sql = SqliteStorage::init(conn, Some(JOURNAL))?;
        let inner = Rc::new(Opened {
            key: Some(key.clone()),
            sql,
        });
        OPEN.with(|open| open.borrow_mut().insert(key, Rc::downgrade(&inner)));
        Ok(Self { inner })
    }

    /// Keeps the log on `conn`, a connection the host opened in this worker, creating
    /// the tables if they are missing.
    ///
    /// For a host that keeps the log beside its own data, on a VFS it installed and
    /// manages, such as an OPFS sync-access-handle pool over its own directory. The
    /// database must hold only this log, since the schema is kept in `PRAGMA
    /// user_version` and the tables are named `events` and `leases`: a database that has
    /// tables of its own and no schema version of this crate is refused. The connection
    /// is the storage's from then on, and the host opens no other connection to that
    /// file while it lives, since the pool VFS does not coordinate two connections to
    /// one file.
    ///
    /// The journal mode is the host's to choose, `DELETE` (the default, and the mode the
    /// pool VFS is made for), `TRUNCATE` or `PERSIST`; a mode that keeps no journal on
    /// disk, `OFF` or `MEMORY`, is refused, since `append` must not return `Ok` before its
    /// events are durable. On the connection this sets a busy timeout of five seconds and
    /// `synchronous = FULL`. Creates or migrates the tables as [`open`](Self::open) does,
    /// and refuses a database written by a newer version of this crate. On a pool VFS,
    /// the host keeps free slots for the log: one for its rollback journal during each
    /// write and one for a statement journal, beyond the database file itself.
    ///
    /// The connection is a `rusqlite` 0.43 one, re-exported as
    /// [`rig_durable::rusqlite`](crate::rusqlite). The storage, like one from `open`,
    /// stays in this worker.
    pub fn from_connection(conn: Connection) -> Result<Self, StorageError> {
        let sql = SqliteStorage::init_host(conn)?;
        Ok(Self {
            inner: Rc::new(Opened { key: None, sql }),
        })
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
