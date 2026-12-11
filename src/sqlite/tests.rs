use std::path::Path;
use std::process::Command;

use futures::executor::block_on;

use super::*;
use crate::conformance::{self, AppendFaults};
use crate::event::LOG_FORMAT;

fn run_id(id: &str) -> RunId {
    RunId::new(id).unwrap()
}

fn event(kind: &'static str, n: u64) -> NewEvent {
    NewEvent {
        format: LOG_FORMAT,
        kind,
        at_ms: 1_000 + n,
        body: format!("{{\"type\":\"{kind}\",\"n\":{n}}}"),
    }
}

fn take(storage: &SqliteStorage, run: &RunId, owner: &str, now_ms: u64) -> Lease {
    match block_on(storage.acquire(run, owner, 1_000, now_ms, false)).unwrap() {
        Acquired::Taken(lease) => lease,
        held => panic!("not taken: {held:?}"),
    }
}

/// A directory that holds the database files of one test.
fn dir() -> tempfile::TempDir {
    tempfile::tempdir().unwrap()
}

fn pragma(storage: &SqliteStorage, name: &str) -> String {
    storage
        .with(|conn| {
            Ok(conn
                .query_row(&format!("PRAGMA {name}"), [], |row| {
                    row.get::<_, rusqlite::types::Value>(0)
                })
                .map(|value| match value {
                    rusqlite::types::Value::Integer(n) => n.to_string(),
                    rusqlite::types::Value::Text(s) => s,
                    other => format!("{other:?}"),
                })?)
        })
        .unwrap()
}

#[test]
fn the_conformance_suite_passes_on_a_database_file() {
    let dir = dir();
    let mut n = 0;
    let report = block_on(conformance::run_with_faults(|| {
        n += 1;
        let path = dir.path().join(format!("case-{n}.db"));
        async move { SqliteStorage::open(path).unwrap() }
    }));
    report.assert_ok();
    assert_eq!(
        report.passed.len(),
        conformance::Case::ALL.len() + conformance::Case::FAULTS.len()
    );
}

#[test]
fn the_conformance_suite_passes_in_memory() {
    block_on(conformance::run_with_faults(|| async {
        SqliteStorage::open_in_memory().unwrap()
    }))
    .assert_ok();
}

#[test]
fn open_sets_wal_full_and_the_schema_version() {
    let dir = dir();
    let storage = SqliteStorage::open(dir.path().join("runs.db")).unwrap();
    assert_eq!(pragma(&storage, "journal_mode"), "wal");
    // 2 is FULL.
    assert_eq!(pragma(&storage, "synchronous"), "2");
    assert_eq!(pragma(&storage, "user_version"), SCHEMA_VERSION.to_string());
}

#[test]
fn a_database_of_a_newer_version_is_refused_and_left_alone() {
    let dir = dir();
    let path = dir.path().join("runs.db");
    drop(SqliteStorage::open(&path).unwrap());
    let newer = SCHEMA_VERSION + 1;
    Connection::open(&path)
        .unwrap()
        .pragma_update(None, "user_version", newer)
        .unwrap();
    let error = SqliteStorage::open(&path).unwrap_err();
    let error = std::error::Error::source(&error).unwrap().to_string();
    assert!(error.contains("schema version"), "{error}");
    let conn = Connection::open(&path).unwrap();
    let version: i64 = conn
        .pragma_query_value(None, "user_version", |row| row.get(0))
        .unwrap();
    assert_eq!(version, newer);
}

#[test]
fn opening_twice_keeps_the_data() {
    let dir = dir();
    let path = dir.path().join("runs.db");
    let run = run_id("r1");
    let first = SqliteStorage::open(&path).unwrap();
    let lease = take(&first, &run, "w", 0);
    block_on(first.append(
        &run,
        &lease.fence,
        Seq::ZERO,
        &[event(kind::RUN_STARTED, 1)],
    ))
    .unwrap();
    // A second storage on the same file, while the first is open.
    let second = SqliteStorage::open(&path).unwrap();
    assert_eq!(block_on(second.load(&run, Seq::ZERO)).unwrap().len(), 1);
}

/// The conformance suite on connections a host opened, one file per case, in the
/// journal mode `journal` (`None` keeps the default, a rollback journal).
fn host_conformance(journal: Option<&str>) {
    let dir = dir();
    let mut n = 0;
    let report = block_on(conformance::run_with_faults(|| {
        n += 1;
        let path = dir.path().join(format!("host-{n}.db"));
        async move {
            let conn = Connection::open(path).unwrap();
            if let Some(mode) = journal {
                conn.pragma_update(None, "journal_mode", mode).unwrap();
            }
            SqliteStorage::from_connection(conn).unwrap()
        }
    }));
    report.assert_ok();
    assert_eq!(
        report.passed.len(),
        conformance::Case::ALL.len() + conformance::Case::FAULTS.len()
    );
}

#[test]
fn the_conformance_suite_passes_on_a_host_connection() {
    host_conformance(None);
}

#[test]
fn the_conformance_suite_passes_on_a_host_connection_in_wal_mode() {
    host_conformance(Some("wal"));
}

#[test]
fn a_host_connection_keeps_its_journal_mode_and_gets_full_sync() {
    let dir = dir();
    for (mode, want) in [
        (None, "delete"),
        (Some("wal"), "wal"),
        (Some("truncate"), "truncate"),
    ] {
        let conn = Connection::open(dir.path().join(format!("{want}.db"))).unwrap();
        if let Some(mode) = mode {
            conn.pragma_update(None, "journal_mode", mode).unwrap();
        }
        let storage = SqliteStorage::from_connection(conn).unwrap();
        assert_eq!(pragma(&storage, "journal_mode"), want);
        // 2 is FULL.
        assert_eq!(pragma(&storage, "synchronous"), "2");
        assert_eq!(pragma(&storage, "user_version"), SCHEMA_VERSION.to_string());
    }
}

#[test]
fn a_host_connection_without_a_journal_on_disk_is_refused() {
    let dir = dir();
    let path = dir.path().join("off.db");
    let conn = Connection::open(&path).unwrap();
    conn.pragma_update(None, "journal_mode", "off").unwrap();
    for conn in [Connection::open_in_memory().unwrap(), conn] {
        let error = SqliteStorage::from_connection(conn).unwrap_err();
        let error = std::error::Error::source(&error).unwrap().to_string();
        assert!(error.contains("journal mode"), "{error}");
    }
    // Nothing was written: the file has no tables.
    let tables: i64 = Connection::open(&path)
        .unwrap()
        .query_row("SELECT COUNT(*) FROM sqlite_schema", [], |row| row.get(0))
        .unwrap();
    assert_eq!(tables, 0);
}

#[test]
fn a_host_database_with_tables_of_its_own_is_refused_and_left_alone() {
    let dir = dir();
    let path = dir.path().join("host.db");
    let conn = Connection::open(&path).unwrap();
    conn.execute_batch("CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT)")
        .unwrap();
    let error = SqliteStorage::from_connection(conn).unwrap_err();
    let error = std::error::Error::source(&error).unwrap().to_string();
    assert!(error.contains("not a log"), "{error}");
    let conn = Connection::open(&path).unwrap();
    let tables: Vec<String> = conn
        .prepare("SELECT name FROM sqlite_schema ORDER BY name")
        .unwrap()
        .query_map([], |row| row.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(tables, ["notes"]);
    let version: i64 = conn
        .pragma_query_value(None, "user_version", |row| row.get(0))
        .unwrap();
    assert_eq!(version, 0);
}

#[test]
fn a_host_connection_and_open_read_the_same_log() {
    let dir = dir();
    let path = dir.path().join("runs.db");
    let lease = write_log(&SqliteStorage::open(&path).unwrap());
    let host = SqliteStorage::from_connection(Connection::open(&path).unwrap()).unwrap();
    check_data(&host);
    // And the other way round: what the host connection appends, `open` reads.
    block_on(host.append(
        &lease.run,
        &lease.fence,
        Seq::new(3),
        &[event(kind::RUN_FINISHED, 4)],
    ))
    .unwrap();
    drop(host);
    let reopened = SqliteStorage::open(&path).unwrap();
    assert_eq!(block_on(reopened.open_runs()).unwrap(), []);
    assert_eq!(
        block_on(reopened.load(&lease.run, Seq::ZERO))
            .unwrap()
            .len(),
        4
    );
}

/// What the restart tests write: a leased run with three events and a finished run.
fn write_log(storage: &SqliteStorage) -> Lease {
    let run = run_id("chat-1");
    let lease = take(storage, &run, "worker-1", 10_000);
    let events = [
        event(kind::RUN_STARTED, 1),
        event(kind::MODEL_CALL_STARTED, 2),
        event(kind::MODEL_CALL_FINISHED, 3),
    ];
    assert_eq!(
        block_on(storage.append(&run, &lease.fence, Seq::ZERO, &events)).unwrap(),
        Seq::new(3)
    );
    let done = run_id("chat-0");
    let done_lease = take(storage, &done, "worker-1", 10_000);
    let finished = [event(kind::RUN_STARTED, 1), event(kind::RUN_FINISHED, 2)];
    block_on(storage.append(&done, &done_lease.fence, Seq::ZERO, &finished)).unwrap();
    block_on(storage.release(&done_lease)).unwrap();
    lease
}

/// Checks the events of what [`write_log`] wrote, through a storage that has just opened
/// the file. Changes nothing.
fn check_data(storage: &SqliteStorage) {
    let run = run_id("chat-1");
    let want: Vec<_> = [
        event(kind::RUN_STARTED, 1),
        event(kind::MODEL_CALL_STARTED, 2),
        event(kind::MODEL_CALL_FINISHED, 3),
    ]
    .iter()
    .zip(1..)
    .map(|(e, seq)| StoredEvent::from_new(Seq::new(seq), e))
    .collect();
    assert_eq!(block_on(storage.load(&run, Seq::ZERO)).unwrap(), want);
    assert_eq!(
        block_on(storage.load(&run, Seq::new(2))).unwrap(),
        want[2..]
    );
    assert_eq!(block_on(storage.open_runs()).unwrap(), [run]);
    assert_eq!(
        block_on(storage.load(&run_id("chat-0"), Seq::ZERO))
            .unwrap()
            .len(),
        2
    );
}

/// Checks the lease rows of what [`write_log`] wrote, which `epoch` takes have been made
/// of since, and then takes both runs once more. Returns the epoch of that take.
fn check_leases(storage: &SqliteStorage, taken_before: u64) -> u64 {
    let (run, done) = (run_id("chat-1"), run_id("chat-0"));
    // The lease of `chat-1` is still held, by the owner and until the time it was given;
    // that of `chat-0` was released.
    if taken_before == 1 {
        let Acquired::Held {
            owner,
            expires_at_ms,
        } = block_on(storage.acquire(&run, "worker-2", 1_000, 10_500, false)).unwrap()
        else {
            panic!("the lease should still be held");
        };
        assert_eq!((owner.as_str(), expires_at_ms), ("worker-1", 11_000));
    }
    let now = 1_000_000 * taken_before;
    let epoch = taken_before + 1;
    assert_eq!(take(storage, &run, "worker-2", now).fence.epoch, epoch);
    assert_eq!(take(storage, &done, "worker-2", now).fence.epoch, epoch);
    epoch
}

#[test]
fn data_survives_closing_and_reopening() {
    let dir = dir();
    let path = dir.path().join("runs.db");
    let storage = SqliteStorage::open(&path).unwrap();
    let lease = write_log(&storage);
    drop(storage);

    let storage = SqliteStorage::open(&path).unwrap();
    check_data(&storage);
    check_leases(&storage, 1);

    // The old fence is refused: the epoch moved on.
    let stale = block_on(storage.append(
        &run_id("chat-1"),
        &lease.fence,
        Seq::new(3),
        &[event(kind::RUN_SUSPENDED, 4)],
    ));
    assert!(matches!(stale, Err(StorageError::Fenced)), "{stale:?}");
}

/// The environment variable that turns [`restart_child`] from a no-op into a child.
const CHILD_ENV: &str = "RIG_DURABLE_SQLITE_RESTART_CHILD";
const CHILD_TEST: &str = "sqlite::tests::restart_child";

/// Runs [`restart_child`] in a new process, on the test binary itself.
fn child(mode: &str, path: &Path) -> std::process::Output {
    Command::new(std::env::current_exe().unwrap())
        .args(["--exact", CHILD_TEST, "--test-threads=1", "--nocapture"])
        .env(CHILD_ENV, format!("{mode}:{}", path.display()))
        .output()
        .unwrap()
}

/// Run by [`data_survives_a_process_restart`] in other processes. Alone, it does
/// nothing.
#[test]
fn restart_child() {
    let Ok(spec) = std::env::var(CHILD_ENV) else {
        return;
    };
    let (mode, path) = spec.split_once(':').unwrap();
    let storage = SqliteStorage::open(path).unwrap();
    match mode {
        "write-and-crash" => {
            write_log(&storage);
            // A crash: no drop, no checkpoint, no clean close. Everything `append`
            // returned for is already committed.
            std::process::abort();
        }
        "read-and-take" => {
            check_data(&storage);
            check_leases(&storage, 1);
        }
        other => panic!("unknown mode {other}"),
    }
}

#[test]
fn data_survives_a_process_restart() {
    let dir = dir();
    let path = dir.path().join("runs.db");

    // Process 1 writes the log and dies without closing the database. A writer that did
    // not run at all would exit cleanly, so the abort proves it ran to its end.
    let out = child("write-and-crash", &path);
    assert!(
        !out.status.success(),
        "the writer should have aborted: {out:?}"
    );

    // Process 2 reads the same log and lease rows, takes both leases (epoch 2), and
    // exits normally. It must have run the test, not matched none.
    let out = child("read-and-take", &path);
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(out.status.success(), "the reader failed: {out:?}");
    assert!(stdout.contains("restart_child ... ok"), "{stdout}");

    // This process, the third, sees the same log and the epochs process 2 left.
    let storage = SqliteStorage::open(&path).unwrap();
    check_data(&storage);
    assert_eq!(check_leases(&storage, 2), 3);
}

#[test]
fn two_storages_on_one_file_fence_each_other() {
    let dir = dir();
    let path = dir.path().join("runs.db");
    let run = run_id("r1");
    let (a, b) = (
        SqliteStorage::open(&path).unwrap(),
        SqliteStorage::open(&path).unwrap(),
    );
    let old = take(&a, &run, "a", 0);
    block_on(a.append(&run, &old.fence, Seq::ZERO, &[event(kind::RUN_STARTED, 1)])).unwrap();
    // `b` takes the lease over once it has expired.
    assert!(matches!(
        block_on(b.acquire(&run, "b", 1_000, 500, false)).unwrap(),
        Acquired::Held { .. }
    ));
    let new = take(&b, &run, "b", 1_000);
    assert_eq!(new.fence.epoch, 2);
    // `a` is fenced, and the log is the one `b` sees.
    let late = block_on(a.append(
        &run,
        &old.fence,
        Seq::new(1),
        &[event(kind::RUN_RESUMED, 2)],
    ));
    assert!(matches!(late, Err(StorageError::Fenced)), "{late:?}");
    assert_eq!(
        block_on(b.append(
            &run,
            &new.fence,
            Seq::new(1),
            &[event(kind::RUN_RESUMED, 2)]
        ))
        .unwrap(),
        Seq::new(2)
    );
    assert_eq!(block_on(a.load(&run, Seq::ZERO)).unwrap().len(), 2);
}

#[test]
fn a_value_past_the_sqlite_integer_range_is_an_error() {
    let storage = SqliteStorage::open_in_memory().unwrap();
    let run = run_id("r1");
    let result = block_on(storage.acquire(&run, "w", 1, u64::MAX, false));
    assert!(
        matches!(result, Err(StorageError::Backend(_))),
        "{result:?}"
    );
    let lease = take(&storage, &run, "w", 0);
    let mut late = event(kind::RUN_STARTED, 1);
    late.at_ms = u64::MAX;
    let result = block_on(storage.append(&run, &lease.fence, Seq::ZERO, &[late]));
    assert!(
        matches!(result, Err(StorageError::Backend(_))),
        "{result:?}"
    );
    // The failed append wrote nothing.
    assert!(block_on(storage.load(&run, Seq::ZERO)).unwrap().is_empty());
}

#[test]
fn an_injected_fault_is_used_once_and_survives_a_clone() {
    let storage = SqliteStorage::open_in_memory().unwrap();
    let run = run_id("r1");
    let lease = take(&storage, &run, "w", 0);
    storage.clone().fail_next_append(AppendFault::AfterCommit);
    let one = [event(kind::RUN_STARTED, 1)];
    let result = block_on(storage.append(&run, &lease.fence, Seq::ZERO, &one));
    let Err(StorageError::Backend(error)) = result else {
        panic!("expected an injected fault, got {result:?}");
    };
    assert!(error.downcast_ref::<InjectedFault>().is_some());
    // The fault is spent: the next append is not affected.
    assert_eq!(
        block_on(storage.append(
            &run,
            &lease.fence,
            Seq::new(1),
            &[event(kind::RUN_RESUMED, 2)]
        ))
        .unwrap(),
        Seq::new(2)
    );
}
