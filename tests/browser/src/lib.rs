//! The browser tests of `rig_durable::OpfsStorage`. Each export runs inside the dedicated
//! worker of `web/worker.js` and answers JSON for `run.mjs` to check. Numbers are
//! returned as `f64`, which JavaScript reads without `BigInt`.

#[path = "../../../examples/common/mod.rs"]
mod common;

use std::cell::RefCell;
use std::fmt::Display;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use common::{ANSWER, Crash, PROMPT, Transcript, agent, chain, first_model, second_model};
use rig_durable::rig_core::tool::ToolContext;
use rig_durable::rusqlite::{Connection, OpenFlags};
use rig_durable::{
    Acquired, DurableAgent, DurableOptions, LOG_FORMAT, Lease, NewEvent, OpfsStorage, RunId,
    RunInput, Seq, Storage, StorageError, StoredEvent, conformance, kind,
};
use serde_json::{Value, json};
use sqlite_wasm_rs::WasmOsCallback;
use sqlite_wasm_vfs::sahpool::{self, OpfsSAHPoolCfgBuilder};
use wasm_bindgen::prelude::*;

/// The lease ttl of the reload test, in milliseconds.
const TTL: u64 = 60_000;

fn js(error: impl Display) -> JsValue {
    JsValue::from_str(&error.to_string())
}

/// An error and its sources, as one line.
fn err(error: impl std::error::Error) -> JsValue {
    let mut line = error.to_string();
    let mut source = error.source();
    while let Some(cause) = source {
        line.push_str(": ");
        line.push_str(&cause.to_string());
        source = cause.source();
    }
    JsValue::from_str(&line)
}

fn run_id(id: &str) -> RunId {
    RunId::new(id).expect("a valid run id")
}

fn event(kind: &'static str, n: u64) -> NewEvent {
    NewEvent {
        format: LOG_FORMAT,
        kind,
        at_ms: 1_700_000_000_000 + n,
        // Not ASCII, so that a backend that mangles text is seen.
        body: format!("{{\"n\":{n},\"text\":\"événement {n} ✓\"}}"),
    }
}

fn stored(events: &[StoredEvent]) -> Value {
    events
        .iter()
        .map(|e| json!([e.seq.get(), e.format, e.kind, e.at_ms, e.body]))
        .collect()
}

async fn take(
    storage: &OpfsStorage,
    run: &RunId,
    owner: &str,
    now_ms: u64,
) -> Result<Lease, JsValue> {
    match storage
        .acquire(run, owner, TTL, now_ms, false)
        .await
        .map_err(err)?
    {
        Acquired::Taken(lease) => Ok(lease),
        held => Err(js(format!("{owner} could not take {run}: {held:?}"))),
    }
}

#[wasm_bindgen(start)]
fn start() {
    console_error_panic_hook::set_once();
}

/// Opens the database `name` as `how` says: `"open"` with [`OpfsStorage::open`],
/// `"open_in"` with [`OpfsStorage::open_in`] in the directory [`DIRECTORY`], and `"host"`
/// with [`OpfsStorage::from_connection`] on a connection opened on the host's own pool.
async fn open_as(how: &str, name: &str) -> Result<OpfsStorage, JsValue> {
    match how {
        "open" => OpfsStorage::open(name).await.map_err(err),
        "open_in" => OpfsStorage::open_in(DIRECTORY, name).await.map_err(err),
        "host" => OpfsStorage::from_connection(host_connection(name).await?).map_err(err),
        _ => Err(js(format!("no way to open called {how:?}"))),
    }
}

/// The directory of the `"open_in"` conformance run.
const DIRECTORY: &str = "app/conformance";

/// The VFS name and the OPFS directory of the host's own pool, which a host such as a
/// notes app installs for its own databases.
const HOST_VFS: &str = "host-app";
const HOST_DIRECTORY: &str = "host-app/data";

/// A connection to `name` on the host's pool, opened as a host opens its own databases.
/// The host installs its pool and keeps free slots in it: one for the new file, one for
/// its rollback journal and one for a statement journal.
async fn host_connection(name: &str) -> Result<Connection, JsValue> {
    let config = OpfsSAHPoolCfgBuilder::new()
        .vfs_name(HOST_VFS)
        .directory(HOST_DIRECTORY)
        .build();
    let pool = sahpool::install::<WasmOsCallback>(&config, false)
        .await
        .map_err(err)?;
    let files = sqlite_wasm_rs::vfs::VfsFilesManager::len(&pool).map_err(err)?;
    pool.ensure_capacity(files + 3).await.map_err(err)?;
    Connection::open_with_flags_and_vfs(
        name,
        OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_CREATE,
        HOST_VFS,
    )
    .map_err(err)
}

/// Runs the conformance suite with faults, on a new database `{prefix}-{n}.db` per case,
/// each opened as `how` says (see [`open_as`]).
#[wasm_bindgen]
pub async fn conformance(how: String, prefix: String) -> Result<String, JsValue> {
    // An open that fails is reported here; inside the suite it could only panic.
    drop(open_as(&how, &format!("{prefix}-0.db")).await?);
    let mut n = 0;
    let report = conformance::run_with_faults(|| {
        n += 1;
        let name = format!("{prefix}-{n}.db");
        let how = how.clone();
        async move {
            open_as(&how, &name)
                .await
                .unwrap_or_else(|error| panic!("open {name}: {error:?}"))
        }
    })
    .await;
    Ok(json!({
        "expected": conformance::Case::ALL.len() + conformance::Case::FAULTS.len(),
        "passed": report.passed.iter().map(|case| case.name()).collect::<Vec<_>>(),
        "failed": report
            .failed
            .iter()
            .map(|failure| json!({ "case": failure.case.name(), "message": failure.message }))
            .collect::<Vec<_>>(),
    })
    .to_string())
}

/// What `open_in` answers for the directory of the host's pool, which is installed in
/// this worker under a VFS name of the host's: the error's text.
#[wasm_bindgen]
pub async fn open_in_host_directory() -> Result<String, JsValue> {
    drop(host_connection("probe.db").await?);
    match OpfsStorage::open_in(HOST_DIRECTORY, "log.db").await {
        Ok(_) => Err(js("open_in opened a directory the host's pool holds")),
        Err(error) => Ok(chain(&error)),
    }
}

/// Writes the reload test's data into the new database `name`: run `survivor` with five
/// events, three under `tab-a` at epoch 1 and two under `tab-b`, which took the lease
/// over at epoch 2; and run `finished`, which ends with `run_finished`. Returns
/// [`state`].
#[wasm_bindgen]
pub async fn write(name: String) -> Result<String, JsValue> {
    let storage = OpfsStorage::open(&name).await.map_err(err)?;
    let run = run_id("survivor");
    let a = take(&storage, &run, "tab-a", 1_000).await?;
    let events: Vec<_> = (1..=3)
        .map(|n| event(kind::MODEL_CALL_STARTED, n))
        .collect();
    let last = storage
        .append(&run, &a.fence, Seq::ZERO, &events)
        .await
        .map_err(err)?;
    // `tab-a`'s lease expired at 61 000.
    let b = take(&storage, &run, "tab-b", 100_000).await?;
    let events: Vec<_> = (4..=5).map(|n| event(kind::TOOL_CALL_STARTED, n)).collect();
    storage
        .append(&run, &b.fence, last, &events)
        .await
        .map_err(err)?;

    let done = run_id("finished");
    let lease = take(&storage, &done, "tab-a", 1_000).await?;
    let events = [event(kind::RUN_STARTED, 1), event(kind::RUN_FINISHED, 2)];
    storage
        .append(&done, &lease.fence, Seq::ZERO, &events)
        .await
        .map_err(err)?;
    state(&storage).await
}

/// Opens `name` and returns [`state`].
#[wasm_bindgen]
pub async fn read(name: String) -> Result<String, JsValue> {
    let storage = OpfsStorage::open(&name).await.map_err(err)?;
    state(&storage).await
}

/// What the database holds, read without changing it: the log of `survivor`; who holds
/// its lease, as a third owner sees it before expiry; whether `tab-b`'s epoch-2 lease is
/// still the row's (renewed to the same expiry); whether `tab-a`'s epoch-1 fence is
/// refused; and the open runs.
async fn state(storage: &OpfsStorage) -> Result<String, JsValue> {
    let run = run_id("survivor");
    let log = storage.load(&run, Seq::ZERO).await.map_err(err)?;
    let held = match storage
        .acquire(&run, "tab-c", TTL, 100_001, false)
        .await
        .map_err(err)?
    {
        Acquired::Held {
            owner,
            expires_at_ms,
        } => json!({ "owner": owner, "expires_at_ms": expires_at_ms }),
        taken => return Err(js(format!("tab-c took the live lease: {taken:?}"))),
    };
    let lease_b = Lease {
        run: run.clone(),
        fence: rig_durable::Fence {
            owner: "tab-b".into(),
            epoch: 2,
        },
        expires_at_ms: 100_000 + TTL,
    };
    let renewed = storage
        .renew(&lease_b, TTL, 100_000)
        .await
        .map_err(err)?
        .map(|lease| json!({ "epoch": lease.fence.epoch, "expires_at_ms": lease.expires_at_ms }));
    let stale = rig_durable::Fence {
        owner: "tab-a".into(),
        epoch: 1,
    };
    let last = log.last().map_or(Seq::ZERO, |e| e.seq);
    let stale = match storage
        .append(&run, &stale, last, &[event(kind::RUN_FINISHED, 99)])
        .await
    {
        Err(StorageError::Fenced) => "fenced".to_owned(),
        other => format!("{other:?}"),
    };
    let open_runs: Vec<_> = storage
        .open_runs()
        .await
        .map_err(err)?
        .iter()
        .map(|run| run.as_str().to_owned())
        .collect();
    Ok(json!({
        "log": stored(&log),
        "held": held,
        "renewed": renewed,
        "stale_fence": stale,
        "open_runs": open_runs,
    })
    .to_string())
}

/// Takes `survivor`'s lease after `tab-b`'s expired and returns the new epoch, which is
/// 3 when the epoch-2 row survived.
#[wasm_bindgen]
pub async fn take_over(name: String) -> Result<f64, JsValue> {
    let storage = OpfsStorage::open(&name).await.map_err(err)?;
    let lease = take(&storage, &run_id("survivor"), "tab-c", 1_000_000).await?;
    Ok(lease.fence.epoch as f64)
}

thread_local! {
    /// The crash loop's storage, lease and last seq.
    static CRASH: RefCell<Option<(OpfsStorage, Lease, Seq)>> = const { RefCell::new(None) };
}

/// Opens `name` for the crash loop and takes the lease of run `crash` at `now_ms`.
#[wasm_bindgen]
pub async fn crash_start(name: String, now_ms: f64) -> Result<f64, JsValue> {
    let storage = OpfsStorage::open(&name).await.map_err(err)?;
    let run = run_id("crash");
    let lease = match storage
        .acquire(&run, "crasher", TTL, now_ms as u64, true)
        .await
        .map_err(err)?
    {
        Acquired::Taken(lease) => lease,
        held => return Err(js(format!("crash lease: {held:?}"))),
    };
    let last = storage
        .load(&run, Seq::ZERO)
        .await
        .map_err(err)?
        .last()
        .map_or(Seq::ZERO, |e| e.seq);
    CRASH.with(|crash| *crash.borrow_mut() = Some((storage, lease, last)));
    Ok(last.get() as f64)
}

/// Appends the crash loop's next event, `{"n": seq}`, and returns its seq once the
/// append returned `Ok`.
#[wasm_bindgen]
pub async fn crash_append() -> Result<f64, JsValue> {
    let (storage, lease, last) = CRASH
        .with(|crash| crash.borrow().clone())
        .ok_or_else(|| js("crash_start was not called"))?;
    let n = last.get() + 1;
    let event = NewEvent {
        format: LOG_FORMAT,
        kind: kind::MODEL_CALL_STARTED,
        at_ms: n,
        body: format!("{{\"n\":{n}}}"),
    };
    let seq = storage
        .append(&lease.run, &lease.fence, last, &[event])
        .await
        .map_err(err)?;
    CRASH.with(|crash| {
        if let Some((_, _, last)) = crash.borrow_mut().as_mut() {
            *last = seq;
        }
    });
    Ok(seq.get() as f64)
}

/// Reads run `crash` after the browser was killed: checks that its seqs are `1..=n` and
/// each body is `{"n": seq}`, then appends one more event to show the database still
/// takes writes. Returns `n`, the last seq before that append.
#[wasm_bindgen]
pub async fn crash_check(name: String, now_ms: f64) -> Result<f64, JsValue> {
    let last = crash_start(name, now_ms).await?;
    let (storage, lease, _) = CRASH
        .with(|crash| crash.borrow().clone())
        .ok_or_else(|| js("no crash storage"))?;
    let log = storage.load(&lease.run, Seq::ZERO).await.map_err(err)?;
    for (i, e) in log.iter().enumerate() {
        let n = i as u64 + 1;
        if e.seq.get() != n || e.body != format!("{{\"n\":{n}}}") {
            return Err(js(format!("event {n} of the crash log is {e:?}")));
        }
    }
    crash_append().await?;
    Ok(last)
}

/// The log's file name in each directory of the two-tab test.
const AGENT_LOG: &str = "agent.sqlite3";

/// A stable owner id per directory, so that the worker that opens the directory after a
/// kill takes its own leases back at once. Only one worker of the origin can hold a
/// directory, so no other worker uses the id.
fn agent_options(directory: &str) -> DurableOptions {
    DurableOptions::default()
        .with_owner(format!("worker-{directory}"))
        .with_reclaim_own_leases(true)
}

/// Starts run `run` of the scripted agent on the log `agent.sqlite3` in `directory`, and
/// returns once its `append_to_note` call has done its work: the number of times that
/// tool has run in this worker, 1. The run stays inside the tool, which never returns,
/// until the worker dies, so the call's result is never logged.
#[wasm_bindgen]
pub async fn agent_start(directory: String, run: String) -> Result<f64, JsValue> {
    let storage = OpfsStorage::open_in(&directory, AGENT_LOG)
        .await
        .map_err(err)?;
    let run = run_id(&run);
    let appended = Arc::new(AtomicUsize::new(0));
    let (crash, crashed) = Crash::new();
    let durable = DurableAgent::new(
        agent(
            first_model(),
            &appended,
            Some(crash),
            &Transcript::default(),
        ),
        storage,
        agent_options(&directory),
    )
    .map_err(err)?;
    let ended = Rc::new(RefCell::new(None));
    let report = ended.clone();
    wasm_bindgen_futures::spawn_local(async move {
        let result = durable
            .start(run, RunInput::new(PROMPT), ToolContext::new())
            .await;
        *report.borrow_mut() = Some(match result {
            Ok(response) => format!("the run ended: {}", response.output()),
            Err(error) => format!("the run failed: {}", chain(&error)),
        });
    });
    // The sender is dropped when the run ends without reaching the tool.
    if crashed.await.is_err() {
        return Err(js(ended
            .borrow_mut()
            .take()
            .unwrap_or_else(|| "the run ended before its tool ran".into())));
    }
    Ok(appended.load(Ordering::SeqCst) as f64)
}

/// Resumes run `run` on the log in `directory`, after [`agent_start`]'s worker was
/// killed. Returns the open runs before the resume, the answer, whether it is the
/// expected one, and how many times `append_to_note` ran in this worker.
#[wasm_bindgen]
pub async fn agent_resume(directory: String, run: String) -> Result<String, JsValue> {
    let storage = OpfsStorage::open_in(&directory, AGENT_LOG)
        .await
        .map_err(err)?;
    let appended = Arc::new(AtomicUsize::new(0));
    let durable = DurableAgent::new(
        agent(second_model(), &appended, None, &Transcript::default()),
        storage,
        agent_options(&directory),
    )
    .map_err(err)?;
    let open_runs: Vec<_> = durable
        .open_runs()
        .await
        .map_err(err)?
        .iter()
        .map(|run| run.as_str().to_owned())
        .collect();
    let response = durable
        .resume(run_id(&run), ToolContext::new())
        .await
        .map_err(err)?;
    let answer = response.output().to_string();
    Ok(json!({
        "open_runs": open_runs,
        "answered": answer == ANSWER,
        "answer": answer,
        "appended": appended.load(Ordering::SeqCst),
        "open_after": durable.open_runs().await.map_err(err)?.len(),
    })
    .to_string())
}
