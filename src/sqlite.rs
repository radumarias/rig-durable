//! A native SQLite [`Storage`], on `rusqlite` with a bundled SQLite (design note,
//! sections 11, 12, 14 and 22). Enabled by the `sqlite` feature.
//!
//! The browser backend, [`OpfsStorage`](crate::OpfsStorage) with the `opfs` feature,
//! runs this same code on `wasm32`, with `rusqlite` on `sqlite-wasm-rs`, and only opens
//! its connection differently (section 23).
//!
//! The log is a file that survives the process. Opening it sets `journal_mode = WAL` and
//! `synchronous = FULL`, so that `append` returns `Ok` only once its events are on disk,
//! also across a power cut (owner decision 3, section 18).

#[cfg(not(target_arch = "wasm32"))]
use std::path::Path;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use rig_core::wasm_compat::WasmBoxedFuture as BoxFuture;
use rusqlite::{Connection, OptionalExtension, Transaction, TransactionBehavior};

use crate::event::kind;
use crate::id::{RunId, Seq};
use crate::memory::{AppendFault, InjectedFault};
use crate::storage::{Acquired, Fence, Lease, NewEvent, Storage, StorageError, StoredEvent};

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests;

/// The schema version this build writes, kept in `PRAGMA user_version`. 0 is a database
/// with no tables yet. Opening a database with a higher version is refused.
const SCHEMA_VERSION: i64 = 1;

/// How long a call waits for another connection's write lock, in milliseconds. Another
/// process, or a second `SqliteStorage` on the same file, may hold it for a commit.
const BUSY_TIMEOUT: Duration = Duration::from_secs(5);

/// Keeps events and lease rows in a SQLite database file.
///
/// With the `sqlite` feature, on native targets only: the feature is a compile error on
/// `wasm32`, where `OpfsStorage` (feature `opfs`) is the file-backed backend. SQLite
/// is bundled and built from source, so no system SQLite is needed. [`open`](Self::open)
/// sets `journal_mode = WAL` and `synchronous = FULL`, so that `append` returns `Ok` only
/// once its events are on disk, also across a power cut. A host that opens the
/// database itself hands its connection to [`from_connection`](Self::from_connection).
///
/// ```
/// use rig_durable::{Acquired, Seq, SqliteStorage, Storage};
///
/// # let dir = std::env::temp_dir().join(format!("rig-durable-doc-{}", std::process::id()));
/// # std::fs::create_dir_all(&dir).unwrap();
/// # let path = dir.join("runs.db");
/// futures::executor::block_on(async {
///     let storage = SqliteStorage::open(&path).unwrap();
///     let run = rig_durable::RunId::new("chat-1").unwrap();
///     let Acquired::Taken(lease) = storage.acquire(&run, "worker", 30_000, 0, false).await.unwrap()
///     else { unreachable!() };
///     assert_eq!(storage.load(&run, Seq::ZERO).await.unwrap(), []);
///     assert_eq!(lease.fence.epoch, 1);
/// });
/// # std::fs::remove_dir_all(&dir).unwrap();
/// ```
///
/// **Threads.** The `Connection` is `Send` but not `Sync`, so it sits in a `Mutex` and
/// every call takes the lock for the whole of its work. A call does that work, one
/// transaction at most, in the first poll of its future and never holds the guard
/// across an `.await`. So a future that is dropped has done its work completely or not
/// at all, as the conformance suite checks, and two runs on one storage never
/// interleave inside a transaction. The calls are blocking: a commit waits for an
/// fsync, and a write lock held by another process is waited for up to five seconds. A
/// host that minds can run the calls with `spawn_blocking`.
///
/// **Processes.** One file may be opened by several processes or storages. Every
/// transaction that writes starts with `BEGIN IMMEDIATE`, so the fence and the seq are
/// read under the write lock, and a second process cannot slip in between the check and
/// the insert. The log survives a crash of the process: a commit that returned is in the
/// file, and the WAL is replayed by the next open.
///
/// Clones share one connection.
///
/// An integer that does not fit SQLite's signed 64 bits, such as a `now_ms` past
/// `i64::MAX`, is refused with [`StorageError::Backend`].
#[derive(Clone, Debug)]
#[cfg_attr(docsrs, doc(cfg(feature = "sqlite")))]
pub struct SqliteStorage {
    inner: Arc<Inner>,
}

#[derive(Debug)]
struct Inner {
    conn: Mutex<Connection>,
    /// The fault for the next append, set through `conformance::AppendFaults`.
    fault: Mutex<Option<AppendFault>>,
}

/// What a backend error of this module is. It is reported inside
/// [`StorageError::Backend`].
#[derive(Debug, thiserror::Error)]
enum SqliteError {
    #[error(transparent)]
    Sqlite(#[from] rusqlite::Error),
    #[error("the database has schema version {found}, this build supports up to {supported}")]
    SchemaTooNew { found: i64, supported: i64 },
    #[error("the database would not switch to journal mode {wanted} and uses `{got}`")]
    JournalMode { wanted: &'static str, got: String },
    #[error("{what} {value} does not fit in an SQLite integer")]
    OutOfRange { what: &'static str, value: u64 },
    #[error("the database holds an invalid {0}")]
    Corrupt(String),
    #[error(
        "the connection's journal mode `{mode}` keeps no journal on disk, so a commit is not durable"
    )]
    NotDurable { mode: String },
    #[error("the database has tables and no rig-durable schema version, so it is not a log")]
    NotALog,
}

impl From<SqliteError> for StorageError {
    fn from(error: SqliteError) -> Self {
        StorageError::Backend(Box::new(error))
    }
}

impl From<rusqlite::Error> for StorageError {
    fn from(error: rusqlite::Error) -> Self {
        SqliteError::Sqlite(error).into()
    }
}

fn int(what: &'static str, value: u64) -> Result<i64, StorageError> {
    i64::try_from(value).map_err(|_| SqliteError::OutOfRange { what, value }.into())
}

fn uint(what: &'static str, value: i64) -> Result<u64, StorageError> {
    u64::try_from(value).map_err(|_| SqliteError::Corrupt(format!("{what} {value}")).into())
}

fn injected(fault: AppendFault) -> StorageError {
    StorageError::Backend(Box::new(InjectedFault(fault)))
}

impl SqliteStorage {
    /// Opens the database at `path`, creating it and its tables if they are missing.
    ///
    /// Sets `journal_mode = WAL` and `synchronous = FULL`, and refuses a file that will
    /// not use the WAL (some network file systems cannot), since the durability promise
    /// is made for it. Creates or migrates the tables as `PRAGMA user_version` says, in
    /// one transaction, and refuses a database written by a newer version of this crate.
    #[cfg(not(target_arch = "wasm32"))]
    pub fn open(path: impl AsRef<Path>) -> Result<Self, StorageError> {
        Self::init(Connection::open(path)?, Some("wal"))
    }

    /// A new database in memory, gone when the last clone is dropped. For tests; it has
    /// no WAL and no file.
    #[cfg(not(target_arch = "wasm32"))]
    pub fn open_in_memory() -> Result<Self, StorageError> {
        Self::init(Connection::open_in_memory()?, None)
    }

    /// Keeps the log on `conn`, a connection the host opened, creating the tables if they
    /// are missing.
    ///
    /// For a host that opens the database itself: on its own path or VFS, with its own
    /// flags, or beside its own data. The database must hold only this log, since the
    /// schema is kept in `PRAGMA user_version` and the tables are named `events` and
    /// `leases`: a database that has tables of its own and no schema version of this
    /// crate is refused. The connection is the storage's from then on: nothing else may
    /// write to that database file, except another `SqliteStorage`.
    ///
    /// The journal mode is the host's to choose, `WAL` or a rollback journal; a mode that
    /// keeps no journal on disk, `OFF` or `MEMORY` (as every database in memory has), is
    /// refused, since `append` must not return `Ok` before its events are durable. On the
    /// connection this sets a busy timeout of five seconds and `synchronous = FULL`.
    /// Creates or migrates the tables as [`open`](Self::open) does, and refuses a database
    /// written by a newer version of this crate.
    ///
    /// The connection is a `rusqlite` 0.43 one, re-exported as
    /// [`rig_durable::rusqlite`](crate::rusqlite).
    ///
    /// ```
    /// use rig_durable::SqliteStorage;
    /// use rig_durable::rusqlite::Connection;
    ///
    /// # let dir = std::env::temp_dir().join(format!("rig-durable-doc-host-{}", std::process::id()));
    /// # std::fs::create_dir_all(&dir).unwrap();
    /// // The host opens the file as it opens its own databases.
    /// let conn = Connection::open(dir.join("agent.sqlite3")).unwrap();
    /// conn.pragma_update(None, "journal_mode", "WAL").unwrap();
    /// let storage = SqliteStorage::from_connection(conn).unwrap();
    /// # drop(storage);
    /// # std::fs::remove_dir_all(&dir).unwrap();
    /// ```
    #[cfg(not(target_arch = "wasm32"))]
    pub fn from_connection(conn: Connection) -> Result<Self, StorageError> {
        Self::init_host(conn)
    }

    /// Sets up `conn`: the busy timeout, `journal` as the journal mode unless it is
    /// `None` (a database in memory), `synchronous = FULL`, and the tables. Refuses a
    /// database that will not switch to `journal`.
    pub(crate) fn init(
        conn: Connection,
        journal: Option<&'static str>,
    ) -> Result<Self, StorageError> {
        conn.busy_timeout(BUSY_TIMEOUT)?;
        if let Some(wanted) = journal {
            let got: String =
                conn.pragma_update_and_check(None, "journal_mode", wanted, |row| row.get(0))?;
            if !got.eq_ignore_ascii_case(wanted) {
                return Err(SqliteError::JournalMode { wanted, got }.into());
            }
        }
        Self::setup(conn, false)
    }

    /// Sets up `conn`, a connection the host opened, keeping its journal mode: refuses
    /// `OFF` and `MEMORY`, and a database with tables of its own and no schema version
    /// of this crate. Then as [`init`](Self::init).
    pub(crate) fn init_host(conn: Connection) -> Result<Self, StorageError> {
        conn.busy_timeout(BUSY_TIMEOUT)?;
        let mode: String = conn.pragma_query_value(None, "journal_mode", |row| row.get(0))?;
        if ["off", "memory"]
            .iter()
            .any(|kept| mode.eq_ignore_ascii_case(kept))
        {
            return Err(SqliteError::NotDurable { mode }.into());
        }
        Self::setup(conn, true)
    }

    /// The part of [`init`](Self::init) and [`init_host`](Self::init_host) after the
    /// journal mode: `synchronous = FULL` and the tables.
    fn setup(mut conn: Connection, host: bool) -> Result<Self, StorageError> {
        // Per connection: not kept in the file.
        conn.pragma_update(None, "synchronous", "FULL")?;
        migrate(&mut conn, host)?;
        Ok(Self {
            inner: Arc::new(Inner {
                conn: Mutex::new(conn),
                fault: Mutex::new(None),
            }),
        })
    }

    /// Makes the next [`append`](Storage::append) call on this storage, or any clone,
    /// fail with `fault`. The error is a [`StorageError::Backend`] holding an
    /// [`InjectedFault`]. With [`AppendFault::BeforeCommit`] the events are written into
    /// the transaction and it is rolled back, and the fault replaces whatever error the
    /// append would have reported. With [`AppendFault::AfterCommit`] the append commits
    /// and then fails; a fenced or conflicting append reports that error instead.
    #[cfg(any(test, feature = "conformance"))]
    pub(crate) fn set_fault(&self, fault: AppendFault) {
        *self
            .inner
            .fault
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(fault);
    }

    /// Runs `work` with the connection, holding the lock until it returns.
    fn with<T>(
        &self,
        work: impl FnOnce(&mut Connection) -> Result<T, StorageError>,
    ) -> Result<T, StorageError> {
        // A panic while the guard was held rolled its transaction back (a `Transaction`
        // rolls back when dropped), so the connection is still sound.
        let mut guard: MutexGuard<'_, Connection> = self
            .inner
            .conn
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        work(&mut guard)
    }
}

/// Creates the tables, or brings an older database up to [`SCHEMA_VERSION`], in one
/// transaction. A later version adds its step after the `< 1` one. On a connection the
/// host opened (`host`), a database with no schema version and tables of its own is not
/// a log and is refused, untouched.
fn migrate(conn: &mut Connection, host: bool) -> Result<(), StorageError> {
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let found: i64 = tx.pragma_query_value(None, "user_version", |row| row.get(0))?;
    if found > SCHEMA_VERSION {
        return Err(SqliteError::SchemaTooNew {
            found,
            supported: SCHEMA_VERSION,
        }
        .into());
    }
    if host && found < 1 {
        let tables: i64 =
            tx.query_row("SELECT COUNT(*) FROM sqlite_schema", [], |row| row.get(0))?;
        if tables > 0 {
            return Err(SqliteError::NotALog.into());
        }
    }
    if found < 1 {
        tx.execute_batch(
            "CREATE TABLE IF NOT EXISTS events (
                run TEXT NOT NULL, seq INTEGER NOT NULL, format INTEGER NOT NULL,
                kind TEXT NOT NULL, at_ms INTEGER NOT NULL, body TEXT NOT NULL,
                PRIMARY KEY (run, seq)) WITHOUT ROWID;
             CREATE TABLE IF NOT EXISTS leases (
                run TEXT PRIMARY KEY, owner TEXT NOT NULL, epoch INTEGER NOT NULL,
                expires_at_ms INTEGER NOT NULL) WITHOUT ROWID;",
        )?;
    }
    if found < SCHEMA_VERSION {
        tx.pragma_update(None, "user_version", SCHEMA_VERSION)?;
    }
    tx.commit()?;
    Ok(())
}

/// A lease row: its owner, epoch and expiry.
struct LeaseRow {
    owner: String,
    epoch: i64,
    expires_at_ms: i64,
}

impl LeaseRow {
    fn read(tx: &Transaction<'_>, run: &RunId) -> Result<Option<Self>, StorageError> {
        Ok(tx
            .prepare("SELECT owner, epoch, expires_at_ms FROM leases WHERE run = ?1")?
            .query_row([run.as_str()], |row| {
                Ok(Self {
                    owner: row.get(0)?,
                    epoch: row.get(1)?,
                    expires_at_ms: row.get(2)?,
                })
            })
            .optional()?)
    }

    fn holds(&self, fence: &Fence) -> bool {
        self.owner == fence.owner && u64::try_from(self.epoch).is_ok_and(|e| e == fence.epoch)
    }
}

/// The body of `append`, inside a transaction it does not end.
fn append_in(
    tx: &Transaction<'_>,
    run: &RunId,
    fence: &Fence,
    after: Seq,
    events: &[NewEvent],
) -> Result<Seq, StorageError> {
    if !LeaseRow::read(tx, run)?.is_some_and(|row| row.holds(fence)) {
        return Err(StorageError::Fenced);
    }
    let last: i64 = tx
        .prepare("SELECT COALESCE(MAX(seq), 0) FROM events WHERE run = ?1")?
        .query_row([run.as_str()], |row| row.get(0))?;
    let last = Seq::new(uint("seq", last)?);
    if last != after {
        return Err(StorageError::Conflict { last });
    }
    let mut seq = last;
    let mut insert = tx.prepare(
        "INSERT INTO events (run, seq, format, kind, at_ms, body)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
    )?;
    for event in events {
        seq = seq.next();
        insert.execute((
            run.as_str(),
            int("seq", seq.get())?,
            event.format,
            event.kind,
            int("at_ms", event.at_ms)?,
            &event.body,
        ))?;
    }
    Ok(seq)
}

fn load_from(conn: &Connection, run: &RunId, after: Seq) -> Result<Vec<StoredEvent>, StorageError> {
    // No seq is past `i64::MAX`, so an `after` beyond it matches nothing either way.
    let after = i64::try_from(after.get()).unwrap_or(i64::MAX);
    let mut query = conn.prepare(
        "SELECT seq, format, kind, at_ms, body FROM events
         WHERE run = ?1 AND seq > ?2 ORDER BY seq",
    )?;
    let mut rows = query.query((run.as_str(), after))?;
    let mut events = Vec::new();
    while let Some(row) = rows.next()? {
        let format: i64 = row.get(1)?;
        events.push(StoredEvent {
            seq: Seq::new(uint("seq", row.get(0)?)?),
            format: u16::try_from(format)
                .map_err(|_| SqliteError::Corrupt(format!("format {format}")))?,
            kind: row.get(2)?,
            at_ms: uint("at_ms", row.get(3)?)?,
            body: row.get(4)?,
        });
    }
    Ok(events)
}

fn acquire_in(
    conn: &mut Connection,
    run: &RunId,
    owner: &str,
    ttl_ms: u64,
    now_ms: u64,
    reclaim: bool,
) -> Result<Acquired, StorageError> {
    let now = int("now_ms", now_ms)?;
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let epoch = match LeaseRow::read(&tx, run)? {
        None => 0,
        Some(row) if now >= row.expires_at_ms || (reclaim && row.owner == owner) => row.epoch,
        Some(row) => {
            return Ok(Acquired::Held {
                owner: row.owner,
                expires_at_ms: uint("expires_at_ms", row.expires_at_ms)?,
            });
        }
    };
    let epoch = uint("epoch", epoch)? + 1;
    let expires_at_ms = now_ms.saturating_add(ttl_ms);
    tx.prepare(
        "INSERT INTO leases (run, owner, epoch, expires_at_ms) VALUES (?1, ?2, ?3, ?4)
         ON CONFLICT (run) DO UPDATE SET
            owner = excluded.owner, epoch = excluded.epoch,
            expires_at_ms = excluded.expires_at_ms",
    )?
    .execute((
        run.as_str(),
        owner,
        int("epoch", epoch)?,
        int("expires_at_ms", expires_at_ms)?,
    ))?;
    tx.commit()?;
    Ok(Acquired::Taken(Lease {
        run: run.clone(),
        fence: Fence {
            owner: owner.to_owned(),
            epoch,
        },
        expires_at_ms,
    }))
}

fn renew_in(
    conn: &mut Connection,
    lease: &Lease,
    ttl_ms: u64,
    now_ms: u64,
) -> Result<Option<Lease>, StorageError> {
    let expires_at_ms = now_ms.saturating_add(ttl_ms);
    let (epoch, expires) = (
        i64::try_from(lease.fence.epoch),
        int("expires_at_ms", expires_at_ms)?,
    );
    let Ok(epoch) = epoch else {
        return Ok(None);
    };
    // One statement: it takes the write lock, checks the holder and updates, atomically.
    let changed = conn
        .prepare(
            "UPDATE leases SET expires_at_ms = ?4 WHERE run = ?1 AND owner = ?2 AND epoch = ?3",
        )?
        .execute((lease.run.as_str(), &lease.fence.owner, epoch, expires))?;
    Ok((changed > 0).then(|| Lease {
        expires_at_ms,
        ..lease.clone()
    }))
}

fn release_in(conn: &mut Connection, lease: &Lease) -> Result<(), StorageError> {
    let Ok(epoch) = i64::try_from(lease.fence.epoch) else {
        return Ok(());
    };
    conn.prepare(
        "UPDATE leases SET expires_at_ms = 0 WHERE run = ?1 AND owner = ?2 AND epoch = ?3",
    )?
    .execute((lease.run.as_str(), &lease.fence.owner, epoch))?;
    Ok(())
}

fn delete_in(conn: &mut Connection, run: &RunId) -> Result<(), StorageError> {
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let last: Option<String> = tx
        .prepare("SELECT kind FROM events WHERE run = ?1 ORDER BY seq DESC LIMIT 1")?
        .query_row([run.as_str()], |row| row.get(0))
        .optional()?;
    match last {
        None => return Ok(()),
        Some(last) if last != kind::RUN_FINISHED => return Err(StorageError::NotFinished),
        Some(_) => {}
    }
    // The lease row stays: the epoch of a run never decreases (section 11).
    tx.prepare("DELETE FROM events WHERE run = ?1")?
        .execute([run.as_str()])?;
    tx.commit()?;
    Ok(())
}

fn open_runs_in(conn: &Connection) -> Result<Vec<RunId>, StorageError> {
    // With `MAX`, SQLite takes the bare column `kind` from the row that holds the
    // maximum, so this is the kind of each run's last event. `ORDER BY` on a text column
    // is `BINARY`, the byte order of the ids.
    let mut query = conn.prepare(
        "SELECT run FROM (SELECT run, kind, MAX(seq) FROM events GROUP BY run)
         WHERE kind <> ?1 ORDER BY run",
    )?;
    let mut rows = query.query([kind::RUN_FINISHED])?;
    let mut runs = Vec::new();
    while let Some(row) = rows.next()? {
        let id: String = row.get(0)?;
        runs.push(
            RunId::new(id.as_str()).map_err(|_| SqliteError::Corrupt(format!("run id {id:?}")))?,
        );
    }
    Ok(runs)
}

impl Storage for SqliteStorage {
    fn append<'a>(
        &'a self,
        run: &'a RunId,
        fence: &'a Fence,
        after: Seq,
        events: &'a [NewEvent],
    ) -> BoxFuture<'a, Result<Seq, StorageError>> {
        Box::pin(async move {
            let fault = self
                .inner
                .fault
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .take();
            self.with(|conn| {
                let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
                let result = append_in(&tx, run, fence, after, events);
                match (fault, result) {
                    // The events are written and then rolled back, so the rollback is
                    // what is tested. Dropping `tx` rolls it back.
                    (Some(AppendFault::BeforeCommit), _) => {
                        Err(injected(AppendFault::BeforeCommit))
                    }
                    (_, Err(error)) => Err(error),
                    (fault, Ok(last)) => {
                        tx.commit()?;
                        fault.map_or(Ok(last), |fault| Err(injected(fault)))
                    }
                }
            })
        })
    }

    fn load<'a>(
        &'a self,
        run: &'a RunId,
        after: Seq,
    ) -> BoxFuture<'a, Result<Vec<StoredEvent>, StorageError>> {
        Box::pin(async move { self.with(|conn| load_from(conn, run, after)) })
    }

    fn acquire<'a>(
        &'a self,
        run: &'a RunId,
        owner: &'a str,
        ttl_ms: u64,
        now_ms: u64,
        reclaim: bool,
    ) -> BoxFuture<'a, Result<Acquired, StorageError>> {
        Box::pin(
            async move { self.with(|conn| acquire_in(conn, run, owner, ttl_ms, now_ms, reclaim)) },
        )
    }

    fn renew<'a>(
        &'a self,
        lease: &'a Lease,
        ttl_ms: u64,
        now_ms: u64,
    ) -> BoxFuture<'a, Result<Option<Lease>, StorageError>> {
        Box::pin(async move { self.with(|conn| renew_in(conn, lease, ttl_ms, now_ms)) })
    }

    fn release<'a>(&'a self, lease: &'a Lease) -> BoxFuture<'a, Result<(), StorageError>> {
        Box::pin(async move { self.with(|conn| release_in(conn, lease)) })
    }

    fn delete<'a>(&'a self, run: &'a RunId) -> BoxFuture<'a, Result<(), StorageError>> {
        Box::pin(async move { self.with(|conn| delete_in(conn, run)) })
    }

    fn open_runs(&self) -> BoxFuture<'_, Result<Vec<RunId>, StorageError>> {
        Box::pin(async move { self.with(|conn| open_runs_in(conn)) })
    }
}

#[cfg(any(test, feature = "conformance"))]
impl crate::conformance::AppendFaults for SqliteStorage {
    /// Fails the next append on this storage or any clone. With
    /// [`AppendFault::BeforeCommit`] the events are written into the transaction and it
    /// is rolled back; with [`AppendFault::AfterCommit`] the append commits and then
    /// fails, unless it is fenced or conflicts, which it then reports instead.
    fn fail_next_append(&self, fault: AppendFault) {
        self.set_fault(fault);
    }
}
