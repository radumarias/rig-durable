//! The browser tests of `rig_durable::OpfsStorage`. Each export runs inside the dedicated
//! worker of `web/worker.js` and answers JSON for `run.mjs` to check. Numbers are
//! returned as `f64`, which JavaScript reads without `BigInt`.

use std::cell::RefCell;
use std::fmt::Display;

use rig_durable::{
    Acquired, LOG_FORMAT, Lease, NewEvent, OpfsStorage, RunId, Seq, Storage, StorageError,
    StoredEvent, conformance, kind,
};
use serde_json::{Value, json};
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

/// Runs the conformance suite with faults, on a new database `{prefix}-{n}.db` per case.
#[wasm_bindgen]
pub async fn conformance(prefix: String) -> Result<String, JsValue> {
    // An open that fails is reported here; inside the suite it could only panic.
    drop(
        OpfsStorage::open(&format!("{prefix}-0.db"))
            .await
            .map_err(err)?,
    );
    let mut n = 0;
    let report = conformance::run_with_faults(|| {
        n += 1;
        let name = format!("{prefix}-{n}.db");
        async move {
            OpfsStorage::open(&name)
                .await
                .unwrap_or_else(|error| panic!("open {name}: {error}"))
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
