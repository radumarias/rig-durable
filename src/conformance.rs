//! The conformance suite that every [`Storage`] backend must pass (design note, sections
//! 11, 12 and 21). Enabled by the `conformance` feature.
//!
//! [`run`] checks a backend against [`Case::ALL`]: append is atomic and fenced, load is
//! ordered, a lease excludes a second owner and expires by the clock it is given, the
//! epoch never decreases, and `delete` and `open_runs` follow their rules.
//! [`run_with_faults`] adds [`Case::FAULTS`] for a backend that can make an append fail
//! on purpose ([`AppendFaults`]).
//!
//! Both take a factory that returns a new, empty storage, and call it once per case. The
//! suite needs no executor, no threads and no timer: it runs under any executor,
//! natively and on `wasm32-unknown-unknown`, and never requires `Send`. Time is passed
//! in, as [`Storage`] asks; the one real-time fact it relies on is that the Unix epoch
//! is past. A case never panics; a backend that panics fails the test that runs it.
//!
//! The suite is a promise to backend authors: a case is added to [`Case::ALL`], or
//! tightened, only in a minor release (in 0.x, `0.1` to `0.2`), and the changelog names
//! it.
//!
//! ```
//! use rig_durable::{MemoryStorage, conformance};
//!
//! futures::executor::block_on(async {
//!     let report = conformance::run_with_faults(|| async { MemoryStorage::new() }).await;
//!     report.assert_ok();
//! });
//! ```

use std::fmt;
use std::future::Future;
use std::task::{Context, Poll, Waker};

use crate::event::{LOG_FORMAT, kind};
use crate::id::{RunId, Seq};
use crate::memory::{AppendFault, MemoryStorage};
use crate::storage::{Acquired, Fence, Lease, NewEvent, Storage, StorageError, StoredEvent};

#[cfg(test)]
mod tests;

/// One check of the suite. Each runs on a storage of its own.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Case {
    /// A run never written loads empty, and nothing is open.
    UnknownRun,
    /// Appends number a run's events from 1 with no gaps, return the last seq, and
    /// store every field as given.
    AppendNumbersFromOne,
    /// A load returns the events in seq order, also past seq 9.
    LoadIsOrdered,
    /// `load(after)` returns exactly the events after `after`, for every `after`.
    LoadAfter,
    /// Runs have their own seqs, logs and lease rows.
    RunsAreSeparate,
    /// An append with no events writes nothing and still checks the fence and the seq.
    EmptyAppendOnlyChecks,
    /// An `after` other than the last seq is refused with `Conflict { last }`.
    ConflictOnWrongAfter,
    /// A wrong owner, a wrong epoch or a missing lease row is refused with `Fenced`,
    /// also when `after` is wrong.
    FenceBeforeSeq,
    /// A refused append of several events writes none of them.
    RefusedAppendWritesNothing,
    /// An append future dropped after any number of polls has written all its events
    /// or none.
    DroppedAppendIsAllOrNothing,
    /// An append is not refused because the lease has expired.
    AppendIgnoresExpiry,
    /// The first take of a run's lease is epoch 1 and expires at `now + ttl`.
    AcquireFresh,
    /// A live lease is not taken by another owner, with or without `reclaim`, and the
    /// answer names the holder and its expiry.
    LeaseExcludesOtherOwner,
    /// A lease can be taken by another owner from `now >= expires_at_ms`; the old
    /// holder is then fenced and cannot renew.
    LeaseExpires,
    /// The holder takes its own live lease again only with `reclaim`, at a new epoch
    /// that fences the old one.
    ReclaimOwn,
    /// `renew` sets the expiry to `now + ttl`, also after expiry while nobody took the
    /// lease.
    Renew,
    /// A released lease can be taken at once; a release by a non-holder does nothing.
    Release,
    /// The epoch only grows, across release, a new take and `delete`, so no old fence
    /// is accepted again.
    EpochNeverDecreases,
    /// `delete` removes a finished run, refuses one whose last event is not
    /// `run_finished`, accepts an unknown run, and keeps the lease row.
    DeleteRules,
    /// `open_runs` lists the runs whose last event is not `run_finished`, in `RunId`
    /// order.
    OpenRuns,
    /// An append failing with [`AppendFault::BeforeCommit`] writes nothing.
    FaultBeforeCommit,
    /// An append failing with [`AppendFault::AfterCommit`] writes all its events.
    FaultAfterCommit,
}

impl Case {
    /// The cases every backend must pass.
    pub const ALL: &'static [Case] = &[
        Case::UnknownRun,
        Case::AppendNumbersFromOne,
        Case::LoadIsOrdered,
        Case::LoadAfter,
        Case::RunsAreSeparate,
        Case::EmptyAppendOnlyChecks,
        Case::ConflictOnWrongAfter,
        Case::FenceBeforeSeq,
        Case::RefusedAppendWritesNothing,
        Case::DroppedAppendIsAllOrNothing,
        Case::AppendIgnoresExpiry,
        Case::AcquireFresh,
        Case::LeaseExcludesOtherOwner,
        Case::LeaseExpires,
        Case::ReclaimOwn,
        Case::Renew,
        Case::Release,
        Case::EpochNeverDecreases,
        Case::DeleteRules,
        Case::OpenRuns,
    ];

    /// The cases added by [`run_with_faults`].
    pub const FAULTS: &'static [Case] = &[Case::FaultBeforeCommit, Case::FaultAfterCommit];

    /// The case's name in `snake_case`.
    pub const fn name(self) -> &'static str {
        match self {
            Case::UnknownRun => "unknown_run",
            Case::AppendNumbersFromOne => "append_numbers_from_one",
            Case::LoadIsOrdered => "load_is_ordered",
            Case::LoadAfter => "load_after",
            Case::RunsAreSeparate => "runs_are_separate",
            Case::EmptyAppendOnlyChecks => "empty_append_only_checks",
            Case::ConflictOnWrongAfter => "conflict_on_wrong_after",
            Case::FenceBeforeSeq => "fence_before_seq",
            Case::RefusedAppendWritesNothing => "refused_append_writes_nothing",
            Case::DroppedAppendIsAllOrNothing => "dropped_append_is_all_or_nothing",
            Case::AppendIgnoresExpiry => "append_ignores_expiry",
            Case::AcquireFresh => "acquire_fresh",
            Case::LeaseExcludesOtherOwner => "lease_excludes_other_owner",
            Case::LeaseExpires => "lease_expires",
            Case::ReclaimOwn => "reclaim_own",
            Case::Renew => "renew",
            Case::Release => "release",
            Case::EpochNeverDecreases => "epoch_never_decreases",
            Case::DeleteRules => "delete_rules",
            Case::OpenRuns => "open_runs",
            Case::FaultBeforeCommit => "fault_before_commit",
            Case::FaultAfterCommit => "fault_after_commit",
        }
    }
}

impl fmt::Display for Case {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

/// A case the backend failed, and what was wrong.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Failure {
    /// The failed case.
    pub case: Case,
    /// What was expected and what the backend did.
    pub message: String,
}

/// The result of [`run`] or [`run_with_faults`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[must_use]
#[non_exhaustive]
pub struct Report {
    /// The cases passed, in the order they ran.
    pub passed: Vec<Case>,
    /// The cases failed, in the order they ran.
    pub failed: Vec<Failure>,
}

impl Report {
    /// True when no case failed.
    pub fn is_ok(&self) -> bool {
        self.failed.is_empty()
    }

    /// The failed cases.
    pub fn failed_cases(&self) -> Vec<Case> {
        self.failed.iter().map(|failure| failure.case).collect()
    }

    /// Panics with every failure when a case failed.
    #[track_caller]
    pub fn assert_ok(&self) {
        assert!(self.is_ok(), "{self}");
    }

    fn record(&mut self, case: Case, outcome: Outcome) {
        match outcome {
            Ok(()) => self.passed.push(case),
            Err(message) => self.failed.push(Failure { case, message }),
        }
    }
}

impl fmt::Display for Report {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let total = self.passed.len() + self.failed.len();
        write!(
            f,
            "storage conformance: {} of {total} cases passed",
            self.passed.len()
        )?;
        for failure in &self.failed {
            write!(f, "\n- {}: {}", failure.case, failure.message)?;
        }
        Ok(())
    }
}

/// A backend that can make an append fail on purpose, for [`run_with_faults`].
pub trait AppendFaults {
    /// Makes the next append call on this storage fail with `fault`.
    ///
    /// With [`AppendFault::BeforeCommit`] the append fails without committing; a backend
    /// with transactions should fail after writing the events into the transaction, so
    /// that the rollback is what is tested. With [`AppendFault::AfterCommit`] it commits
    /// and then returns an error. Either error is a [`StorageError::Backend`].
    fn fail_next_append(&self, fault: AppendFault);
}

impl AppendFaults for MemoryStorage {
    fn fail_next_append(&self, fault: AppendFault) {
        self.fail_append(self.appends() + 1, fault);
    }
}

/// Runs [`Case::ALL`], each on a new storage from `new_storage`, which must return an
/// empty one every time.
pub async fn run<S, F, Fut>(mut new_storage: F) -> Report
where
    S: Storage,
    F: FnMut() -> Fut,
    Fut: Future<Output = S>,
{
    let mut report = Report::default();
    for &case in Case::ALL {
        let storage = new_storage().await;
        report.record(case, check(case, &storage).await);
    }
    report
}

/// Runs [`Case::ALL`] and [`Case::FAULTS`], each on a new storage from `new_storage`,
/// which must return an empty one every time.
pub async fn run_with_faults<S, F, Fut>(mut new_storage: F) -> Report
where
    S: Storage + AppendFaults,
    F: FnMut() -> Fut,
    Fut: Future<Output = S>,
{
    let mut report = run(&mut new_storage).await;
    for &case in Case::FAULTS {
        let storage = new_storage().await;
        let outcome = match case {
            Case::FaultBeforeCommit => fault_before_commit(&storage).await,
            _ => fault_after_commit(&storage).await,
        };
        report.record(case, outcome);
    }
    report
}

async fn check<S: Storage>(case: Case, s: &S) -> Outcome {
    match case {
        Case::UnknownRun => unknown_run(s).await,
        Case::AppendNumbersFromOne => append_numbers_from_one(s).await,
        Case::LoadIsOrdered => load_is_ordered(s).await,
        Case::LoadAfter => load_after(s).await,
        Case::RunsAreSeparate => runs_are_separate(s).await,
        Case::EmptyAppendOnlyChecks => empty_append_only_checks(s).await,
        Case::ConflictOnWrongAfter => conflict_on_wrong_after(s).await,
        Case::FenceBeforeSeq => fence_before_seq(s).await,
        Case::RefusedAppendWritesNothing => refused_append_writes_nothing(s).await,
        Case::DroppedAppendIsAllOrNothing => dropped_append_is_all_or_nothing(s).await,
        Case::AppendIgnoresExpiry => append_ignores_expiry(s).await,
        Case::AcquireFresh => acquire_fresh(s).await,
        Case::LeaseExcludesOtherOwner => lease_excludes_other_owner(s).await,
        Case::LeaseExpires => lease_expires(s).await,
        Case::ReclaimOwn => reclaim_own(s).await,
        Case::Renew => renew(s).await,
        Case::Release => release(s).await,
        Case::EpochNeverDecreases => epoch_never_decreases(s).await,
        Case::DeleteRules => delete_rules(s).await,
        Case::OpenRuns => open_runs(s).await,
        Case::FaultBeforeCommit | Case::FaultAfterCommit => {
            Err(format!("{case} needs a backend with AppendFaults"))
        }
    }
}

type Outcome = Result<(), String>;

macro_rules! ensure {
    ($cond:expr, $($msg:tt)+) => {
        if !$cond {
            return Err(format!($($msg)+));
        }
    };
}

macro_rules! ensure_eq {
    ($got:expr, $want:expr, $($msg:tt)+) => {{
        let (got, want) = (&$got, &$want);
        if got != want {
            return Err(format!(
                "{}: expected {want:?}, got {got:?}",
                format_args!($($msg)+)
            ));
        }
    }};
}

/// The default ttl of the cases, in milliseconds.
const TTL: u64 = 1_000;
/// The clock's time at the start of a case, in milliseconds.
const T0: u64 = 1_000_000;

fn run_id(id: &str) -> RunId {
    RunId::new(id).expect("the suite's run ids are valid")
}

fn fence(owner: &str, epoch: u64) -> Fence {
    Fence {
        owner: owner.to_owned(),
        epoch,
    }
}

/// Event number `n`, with a body that only it has. Never `run_finished`.
fn event(n: u64) -> NewEvent {
    const KINDS: [&str; 4] = [
        kind::MODEL_CALL_STARTED,
        kind::MODEL_CALL_FINISHED,
        kind::TOOL_CALL_STARTED,
        kind::TOOL_CALL_FINISHED,
    ];
    of_kind(KINDS[(n % 4) as usize], n)
}

/// Event number `n`, of kind `kind`.
fn of_kind(kind: &'static str, n: u64) -> NewEvent {
    NewEvent {
        format: LOG_FORMAT,
        kind,
        at_ms: 1_700_000_000_000 + n,
        body: format!(r#"{{"type":"{kind}","n":{n}}}"#),
    }
}

/// Events `first ..= first + len - 1`.
fn events(first: u64, len: u64) -> Vec<NewEvent> {
    (first..first + len).map(event).collect()
}

/// The stored form of `events`, the first at seq `first`.
fn stored(first: u64, events: &[NewEvent]) -> Vec<StoredEvent> {
    (first..)
        .zip(events)
        .map(|(seq, event)| StoredEvent::from_new(Seq::new(seq), event))
        .collect()
}

fn seqs(events: &[StoredEvent]) -> Vec<u64> {
    events.iter().map(|event| event.seq.get()).collect()
}

async fn append<S: Storage>(
    s: &S,
    run: &RunId,
    fence: &Fence,
    after: Seq,
    events: &[NewEvent],
) -> Result<Seq, String> {
    s.append(run, fence, after, events).await.map_err(|error| {
        format!(
            "append of {} events to {run:?} after {after} with {fence:?} failed: {error:?}",
            events.len()
        )
    })
}

async fn load<S: Storage>(s: &S, run: &RunId, after: Seq) -> Result<Vec<StoredEvent>, String> {
    s.load(run, after)
        .await
        .map_err(|error| format!("load of {run:?} after {after} failed: {error:?}"))
}

async fn acquire<S: Storage>(
    s: &S,
    run: &RunId,
    owner: &str,
    ttl_ms: u64,
    now_ms: u64,
    reclaim: bool,
) -> Result<Acquired, String> {
    s.acquire(run, owner, ttl_ms, now_ms, reclaim)
        .await
        .map_err(|error| {
            format!(
                "acquire of {run:?} by {owner:?} at {now_ms} (reclaim {reclaim}) failed: {error:?}"
            )
        })
}

/// Acquires with [`TTL`] and expects the lease to be taken, by `owner` at `epoch`.
async fn take<S: Storage>(
    s: &S,
    run: &RunId,
    owner: &str,
    now_ms: u64,
    reclaim: bool,
    epoch: u64,
) -> Result<Lease, String> {
    let want = Lease {
        run: run.clone(),
        fence: fence(owner, epoch),
        expires_at_ms: now_ms + TTL,
    };
    let got = acquire(s, run, owner, TTL, now_ms, reclaim).await?;
    ensure_eq!(
        got,
        Acquired::Taken(want.clone()),
        "acquire of {run:?} by {owner:?} at {now_ms} (reclaim {reclaim})"
    );
    Ok(want)
}

/// Acquires with [`TTL`] and expects the lease to be held by `holder` until `expires_at_ms`.
async fn held<S: Storage>(
    s: &S,
    run: &RunId,
    owner: &str,
    now_ms: u64,
    reclaim: bool,
    holder: &str,
    expires_at_ms: u64,
) -> Outcome {
    let got = acquire(s, run, owner, TTL, now_ms, reclaim).await?;
    ensure_eq!(
        got,
        Acquired::Held {
            owner: holder.to_owned(),
            expires_at_ms
        },
        "acquire of {run:?} by {owner:?} at {now_ms} (reclaim {reclaim}) while {holder:?} holds it"
    );
    Ok(())
}

async fn renewed<S: Storage>(
    s: &S,
    lease: &Lease,
    ttl_ms: u64,
    now_ms: u64,
) -> Result<Option<Lease>, String> {
    s.renew(lease, ttl_ms, now_ms)
        .await
        .map_err(|error| format!("renew of {lease:?} at {now_ms} failed: {error:?}"))
}

async fn released<S: Storage>(s: &S, lease: &Lease) -> Outcome {
    s.release(lease)
        .await
        .map_err(|error| format!("release of {lease:?} failed: {error:?}"))
}

async fn open<S: Storage>(s: &S) -> Result<Vec<RunId>, String> {
    s.open_runs()
        .await
        .map_err(|error| format!("open_runs failed: {error:?}"))
}

/// Expects an append to be refused with `Fenced`, then the log to be `log`.
async fn fenced<S: Storage>(
    s: &S,
    run: &RunId,
    fence: &Fence,
    after: Seq,
    log: &[StoredEvent],
) -> Outcome {
    let result = s.append(run, fence, after, &events(100, 2)).await;
    ensure!(
        matches!(result, Err(StorageError::Fenced)),
        "append to {run:?} after {after} with {fence:?}: expected Err(Fenced), got {result:?}"
    );
    unchanged(s, run, log, "after an append refused as Fenced").await
}

/// Expects an append after `after` to be refused with `Conflict { last }`, then the log
/// to be `log`.
async fn conflict<S: Storage>(
    s: &S,
    run: &RunId,
    fence: &Fence,
    after: Seq,
    log: &[StoredEvent],
) -> Outcome {
    let last = log.last().map_or(Seq::ZERO, |event| event.seq);
    let result = s.append(run, fence, after, &events(100, 2)).await;
    ensure!(
        matches!(result, Err(StorageError::Conflict { last: got }) if got == last),
        "append to {run:?} after {after}: expected Err(Conflict {{ last: {last} }}), got {result:?}"
    );
    unchanged(s, run, log, "after an append refused as Conflict").await
}

async fn unchanged<S: Storage>(s: &S, run: &RunId, log: &[StoredEvent], when: &str) -> Outcome {
    let got = load(s, run, Seq::ZERO).await?;
    ensure_eq!(got, log, "the log of {run:?} {when}");
    Ok(())
}

async fn unknown_run<S: Storage>(s: &S) -> Outcome {
    let run = run_id("never-written");
    for after in [Seq::ZERO, Seq::new(3)] {
        let got = load(s, &run, after).await?;
        ensure!(
            got.is_empty(),
            "load of a run never written after {after}: expected no events, got {got:?}"
        );
    }
    let got = open(s).await?;
    ensure!(
        got.is_empty(),
        "open_runs of an empty storage: expected none, got {got:?}"
    );
    Ok(())
}

async fn append_numbers_from_one<S: Storage>(s: &S) -> Outcome {
    let run = run_id("r1");
    let lease = take(s, &run, "w", T0, false, 1).await?;
    let first = [NewEvent {
        format: LOG_FORMAT,
        kind: kind::RUN_STARTED,
        at_ms: 1_700_000_000_000,
        body: "{\"type\":\"run_started\",\"text\":\"caf\u{e9} \\\"q\\\" \u{1f980}\\n\"}".to_owned(),
    }];
    let got = append(s, &run, &lease.fence, Seq::ZERO, &first).await?;
    ensure_eq!(got, Seq::new(1), "the last seq of the first append");
    // The storage keeps the format, the kind and the time as given, without reading them.
    let rest = [
        NewEvent {
            format: 0,
            ..of_kind(kind::RUN_RESUMED, 2)
        },
        NewEvent {
            format: u16::MAX,
            at_ms: 0,
            ..event(3)
        },
        NewEvent {
            at_ms: i64::MAX as u64,
            ..event(4)
        },
    ];
    let got = append(s, &run, &lease.fence, Seq::new(1), &rest).await?;
    ensure_eq!(
        got,
        Seq::new(4),
        "the last seq of an append of 3 events after 1"
    );
    let all: Vec<NewEvent> = first.into_iter().chain(rest).collect();
    unchanged(s, &run, &stored(1, &all), "after two appends").await
}

async fn load_is_ordered<S: Storage>(s: &S) -> Outcome {
    let run = run_id("r1");
    let lease = take(s, &run, "w", T0, false, 1).await?;
    let mut last = Seq::ZERO;
    let mut all = Vec::new();
    for len in [1, 4, 2, 5] {
        let batch = events(last.get() + 1, len);
        let got = append(s, &run, &lease.fence, last, &batch).await?;
        let want = Seq::new(last.get() + len);
        ensure_eq!(
            got,
            want,
            "the last seq of an append of {len} events after {last}"
        );
        last = got;
        all.extend(batch);
    }
    let got = load(s, &run, Seq::ZERO).await?;
    ensure_eq!(seqs(&got), seqs(&stored(1, &all)), "the seqs of a load");
    unchanged(s, &run, &stored(1, &all), "after 4 appends").await
}

async fn load_after<S: Storage>(s: &S) -> Outcome {
    let run = run_id("r1");
    let lease = take(s, &run, "w", T0, false, 1).await?;
    let all = events(1, 12);
    append(s, &run, &lease.fence, Seq::ZERO, &all[..5]).await?;
    append(s, &run, &lease.fence, Seq::new(5), &all[5..]).await?;
    let log = stored(1, &all);
    for after in 0..=14 {
        let got = load(s, &run, Seq::new(after)).await?;
        let want = &log[(after as usize).min(log.len())..];
        ensure_eq!(got, want, "load after {after} of 12 events");
    }
    Ok(())
}

async fn runs_are_separate<S: Storage>(s: &S) -> Outcome {
    let (a, b) = (run_id("run-a"), run_id("run-b"));
    let la = take(s, &a, "wa", T0, false, 1).await?;
    let lb = take(s, &b, "wb", T0, false, 1).await?;
    let (ea, eb) = (events(1, 3), events(11, 4));
    ensure_eq!(
        append(s, &a, &la.fence, Seq::ZERO, &ea[..2]).await?,
        Seq::new(2),
        "the last seq of run-a"
    );
    ensure_eq!(
        append(s, &b, &lb.fence, Seq::ZERO, &eb[..1]).await?,
        Seq::new(1),
        "the last seq of run-b, numbered on its own"
    );
    ensure_eq!(
        append(s, &a, &la.fence, Seq::new(2), &ea[2..]).await?,
        Seq::new(3),
        "the last seq of run-a"
    );
    ensure_eq!(
        append(s, &b, &lb.fence, Seq::new(1), &eb[1..]).await?,
        Seq::new(4),
        "the last seq of run-b"
    );
    unchanged(s, &a, &stored(1, &ea), "after appends to two runs").await?;
    unchanged(s, &b, &stored(1, &eb), "after appends to two runs").await?;
    // One run's lease does not admit appends to another.
    fenced(s, &b, &la.fence, Seq::new(4), &stored(1, &eb)).await?;
    ensure_eq!(open(s).await?, [a, b], "open_runs");
    Ok(())
}

async fn empty_append_only_checks<S: Storage>(s: &S) -> Outcome {
    let run = run_id("r1");
    let lease = take(s, &run, "w", T0, false, 1).await?;
    ensure_eq!(
        append(s, &run, &lease.fence, Seq::ZERO, &[]).await?,
        Seq::ZERO,
        "an empty append to an empty run"
    );
    unchanged(s, &run, &[], "after an empty append").await?;
    let got = open(s).await?;
    ensure!(
        got.is_empty(),
        "open_runs after only an empty append: expected none, got {got:?}"
    );
    let log = stored(1, &events(1, 2));
    append(s, &run, &lease.fence, Seq::ZERO, &events(1, 2)).await?;
    ensure_eq!(
        append(s, &run, &lease.fence, Seq::new(2), &[]).await?,
        Seq::new(2),
        "an empty append after the last seq"
    );
    unchanged(s, &run, &log, "after an empty append").await?;
    let result = s.append(&run, &lease.fence, Seq::new(1), &[]).await;
    ensure!(
        matches!(result, Err(StorageError::Conflict { last }) if last == Seq::new(2)),
        "an empty append after seq 1 of 2: expected Err(Conflict {{ last: 2 }}), got {result:?}"
    );
    let result = s.append(&run, &fence("x", 1), Seq::new(2), &[]).await;
    ensure!(
        matches!(result, Err(StorageError::Fenced)),
        "an empty append with another owner's fence: expected Err(Fenced), got {result:?}"
    );
    Ok(())
}

async fn conflict_on_wrong_after<S: Storage>(s: &S) -> Outcome {
    let run = run_id("r1");
    let lease = take(s, &run, "w", T0, false, 1).await?;
    append(s, &run, &lease.fence, Seq::ZERO, &events(1, 3)).await?;
    let log = stored(1, &events(1, 3));
    for after in [0, 1, 2, 4, 10] {
        conflict(s, &run, &lease.fence, Seq::new(after), &log).await?;
    }
    ensure_eq!(
        append(s, &run, &lease.fence, Seq::new(3), &events(4, 1)).await?,
        Seq::new(4),
        "an append after the last seq, following conflicts"
    );
    Ok(())
}

async fn fence_before_seq<S: Storage>(s: &S) -> Outcome {
    let run = run_id("r1");
    // No lease row at all.
    fenced(s, &run, &fence("w", 1), Seq::ZERO, &[]).await?;
    fenced(s, &run, &fence("w", 0), Seq::new(3), &[]).await?;
    let lease = take(s, &run, "w", T0, false, 1).await?;
    append(s, &run, &lease.fence, Seq::ZERO, &events(1, 1)).await?;
    let log = stored(1, &events(1, 1));
    for wrong in [fence("x", 1), fence("w", 2), fence("w", 0), fence("", 1)] {
        for after in [0, 1, 5] {
            fenced(s, &run, &wrong, Seq::new(after), &log).await?;
        }
    }
    Ok(())
}

async fn refused_append_writes_nothing<S: Storage>(s: &S) -> Outcome {
    let run = run_id("r1");
    let a = take(s, &run, "a", T0, false, 1).await?;
    append(s, &run, &a.fence, Seq::ZERO, &events(1, 2)).await?;
    let log = stored(1, &events(1, 2));
    // `fenced` and `conflict` append two events and check that the log is unchanged.
    fenced(s, &run, &fence("b", 1), Seq::new(2), &log).await?;
    conflict(s, &run, &a.fence, Seq::new(1), &log).await?;
    conflict(s, &run, &a.fence, Seq::new(3), &log).await?;
    // After a takeover the old holder writes nothing.
    let b = take(s, &run, "b", T0 + TTL, false, 2).await?;
    fenced(s, &run, &a.fence, Seq::new(2), &log).await?;
    ensure_eq!(
        append(s, &run, &b.fence, Seq::new(2), &events(3, 3)).await?,
        Seq::new(5),
        "the new holder's append"
    );
    Ok(())
}

async fn dropped_append_is_all_or_nothing<S: Storage>(s: &S) -> Outcome {
    const MAX_POLLS: usize = 64;
    let run = run_id("r1");
    let lease = take(s, &run, "w", T0, false, 1).await?;
    append(s, &run, &lease.fence, Seq::ZERO, &events(1, 1)).await?;
    let batch = events(2, 3);
    let none = stored(1, &events(1, 1));
    let all = stored(1, &events(1, 4));
    let mut cx = Context::from_waker(Waker::noop());
    for polls in 1..=MAX_POLLS {
        let mut pending = s.append(&run, &lease.fence, Seq::new(1), &batch);
        let mut result = None;
        for _ in 0..polls {
            if let Poll::Ready(ready) = pending.as_mut().poll(&mut cx) {
                result = Some(ready);
                break;
            }
        }
        drop(pending);
        let got = load(s, &run, Seq::ZERO).await?;
        if got == all {
            return match result {
                None | Some(Ok(_)) => Ok(()),
                Some(Err(error)) => Err(format!(
                    "an append of 3 events wrote them all and returned {error:?}"
                )),
            };
        }
        ensure!(
            got == none,
            "an append of 3 events after seq 1, dropped after {polls} polls, left seqs {:?}: \
             expected [1] (none written) or [1, 2, 3, 4] (all written)",
            seqs(&got)
        );
        if let Some(result) = result {
            return Err(format!(
                "an append of 3 events returned {result:?} and wrote none of them"
            ));
        }
    }
    // The backend waits for something a no-op waker does not bring: finish it normally.
    append(s, &run, &lease.fence, Seq::new(1), &batch).await?;
    unchanged(s, &run, &all, "after an append of 3 events").await
}

async fn append_ignores_expiry<S: Storage>(s: &S) -> Outcome {
    let run = run_id("r1");
    // Expires 1 ms after the Unix epoch, long past by any clock; nobody takes it over.
    let lease = match acquire(s, &run, "w", 1, 0, false).await? {
        Acquired::Taken(lease) => lease,
        held => return Err(format!("acquire of a free lease at 0: got {held:?}")),
    };
    ensure_eq!(
        append(s, &run, &lease.fence, Seq::ZERO, &events(1, 2)).await?,
        Seq::new(2),
        "an append under an expired lease nobody took"
    );
    Ok(())
}

async fn acquire_fresh<S: Storage>(s: &S) -> Outcome {
    let (r1, r2) = (run_id("r1"), run_id("r2"));
    take(s, &r1, "w", T0, false, 1).await?;
    // `reclaim` on a free lease takes it the same way, and leases are per run.
    take(s, &r2, "w", T0 + 7, true, 1).await?;
    take(s, &run_id("r3"), "v", T0 + 8, false, 1).await?;
    held(s, &r1, "v", T0 + 9, false, "w", T0 + TTL).await
}

async fn lease_excludes_other_owner<S: Storage>(s: &S) -> Outcome {
    let run = run_id("r1");
    let a = take(s, &run, "a", T0, false, 1).await?;
    for now in [T0, T0 + 1, T0 + TTL - 1] {
        for reclaim in [false, true] {
            held(s, &run, "b", now, reclaim, "a", T0 + TTL).await?;
        }
    }
    fenced(s, &run, &fence("b", 1), Seq::ZERO, &[]).await?;
    fenced(s, &run, &fence("b", 2), Seq::ZERO, &[]).await?;
    ensure_eq!(
        append(s, &run, &a.fence, Seq::ZERO, &events(1, 1)).await?,
        Seq::new(1),
        "the holder's append after refused takes"
    );
    Ok(())
}

async fn lease_expires<S: Storage>(s: &S) -> Outcome {
    let run = run_id("r1");
    let a = take(s, &run, "a", T0, false, 1).await?;
    append(s, &run, &a.fence, Seq::ZERO, &events(1, 1)).await?;
    let log = stored(1, &events(1, 1));
    held(s, &run, "b", T0 + TTL - 1, false, "a", T0 + TTL).await?;
    // Expired at exactly `expires_at_ms`.
    let b = take(s, &run, "b", T0 + TTL, false, 2).await?;
    fenced(s, &run, &a.fence, Seq::new(1), &log).await?;
    let got = renewed(s, &a, TTL, T0 + TTL + 1).await?;
    ensure!(
        got.is_none(),
        "renew by the holder of a lease taken over: expected None, got {got:?}"
    );
    held(s, &run, "a", T0 + TTL + 2, false, "b", T0 + 2 * TTL).await?;
    ensure_eq!(
        append(s, &run, &b.fence, Seq::new(1), &events(2, 1)).await?,
        Seq::new(2),
        "the new holder's append"
    );
    Ok(())
}

async fn reclaim_own<S: Storage>(s: &S) -> Outcome {
    let run = run_id("r1");
    let a1 = take(s, &run, "a", T0, false, 1).await?;
    held(s, &run, "a", T0 + 1, false, "a", T0 + TTL).await?;
    let a2 = take(s, &run, "a", T0 + 2, true, 2).await?;
    fenced(s, &run, &a1.fence, Seq::ZERO, &[]).await?;
    let got = renewed(s, &a1, TTL, T0 + 3).await?;
    ensure!(
        got.is_none(),
        "renew of a lease its owner reclaimed: expected None, got {got:?}"
    );
    ensure_eq!(
        append(s, &run, &a2.fence, Seq::ZERO, &events(1, 1)).await?,
        Seq::new(1),
        "an append under the reclaimed lease"
    );
    // Another owner cannot reclaim, and the reclaimed lease runs from its new take.
    held(s, &run, "b", T0 + TTL, true, "a", T0 + 2 + TTL).await?;
    take(s, &run, "a", T0 + 4, true, 3).await?;
    Ok(())
}

async fn renew<S: Storage>(s: &S) -> Outcome {
    let run = run_id("r1");
    let a = take(s, &run, "a", T0, false, 1).await?;
    let mut want = Lease {
        expires_at_ms: T0 + 500 + TTL,
        ..a.clone()
    };
    ensure_eq!(
        renewed(s, &a, TTL, T0 + 500).await?,
        Some(want.clone()),
        "renew of a live lease"
    );
    held(s, &run, "b", T0 + TTL, false, "a", T0 + 500 + TTL).await?;
    // After expiry, while nobody took it.
    let late = T0 + 5 * TTL;
    want.expires_at_ms = late + TTL;
    ensure_eq!(
        renewed(s, &a, TTL, late).await?,
        Some(want.clone()),
        "renew of an expired lease nobody took"
    );
    held(s, &run, "b", late + 1, false, "a", late + TTL).await?;
    // The expiry is set to `now + ttl`, also when that is sooner.
    want.expires_at_ms = late + 2 + 10;
    ensure_eq!(
        renewed(s, &a, 10, late + 2).await?,
        Some(want),
        "renew with a shorter ttl"
    );
    held(s, &run, "b", late + 11, false, "a", late + 12).await?;
    ensure_eq!(
        append(s, &run, &a.fence, Seq::ZERO, &events(1, 1)).await?,
        Seq::new(1),
        "an append under a renewed lease"
    );
    take(s, &run, "b", late + 12, false, 2).await?;
    let got = renewed(s, &a, TTL, late + 13).await?;
    ensure!(
        got.is_none(),
        "renew of a lease taken over: expected None, got {got:?}"
    );
    Ok(())
}

async fn release<S: Storage>(s: &S) -> Outcome {
    let run = run_id("r1");
    let a = take(s, &run, "a", T0, false, 1).await?;
    released(s, &a).await?;
    // Free at once, long before the released lease's expiry.
    let b = take(s, &run, "b", T0 + 1, false, 2).await?;
    // Releases by anyone but the holder do nothing.
    let forged = [
        a.clone(),
        Lease {
            fence: fence("b", 1),
            ..b.clone()
        },
        Lease {
            fence: fence("b", 3),
            ..b.clone()
        },
        Lease {
            fence: fence("c", 2),
            ..b.clone()
        },
    ];
    for lease in &forged {
        released(s, lease).await?;
        held(s, &run, "c", T0 + 2, false, "b", T0 + 1 + TTL).await?;
    }
    ensure_eq!(
        append(s, &run, &b.fence, Seq::ZERO, &events(1, 1)).await?,
        Seq::new(1),
        "the holder's append after releases by others"
    );
    // A released lease is free for its last owner too, without `reclaim`.
    released(s, &b).await?;
    take(s, &run, "b", T0 + 3, false, 3).await?;
    // Releasing a lease of a run that has none creates nothing.
    let r2 = run_id("r2");
    released(
        s,
        &Lease {
            run: r2.clone(),
            fence: fence("a", 1),
            expires_at_ms: T0 + TTL,
        },
    )
    .await?;
    take(s, &r2, "x", T0 + 4, false, 1).await?;
    Ok(())
}

async fn epoch_never_decreases<S: Storage>(s: &S) -> Outcome {
    let run = run_id("r1");
    let a1 = take(s, &run, "a", T0, false, 1).await?;
    append(
        s,
        &run,
        &a1.fence,
        Seq::ZERO,
        &[of_kind(kind::RUN_STARTED, 1)],
    )
    .await?;
    released(s, &a1).await?;
    let b2 = take(s, &run, "b", T0 + 1, false, 2).await?;
    released(s, &b2).await?;
    let a3 = take(s, &run, "a", T0 + 2, false, 3).await?;
    let log = stored(1, &[of_kind(kind::RUN_STARTED, 1)]);
    fenced(s, &run, &a1.fence, Seq::new(1), &log).await?;
    fenced(s, &run, &b2.fence, Seq::new(1), &log).await?;
    append(
        s,
        &run,
        &a3.fence,
        Seq::new(1),
        &[of_kind(kind::RUN_FINISHED, 2)],
    )
    .await?;
    released(s, &a3).await?;
    s.delete(&run)
        .await
        .map_err(|error| format!("delete of a finished run failed: {error:?}"))?;
    // The run is gone and its lease row stays: the next take is epoch 4, not 1.
    let a4 = take(s, &run, "a", T0 + 3, false, 4).await?;
    for old in [&a1, &b2, &a3] {
        fenced(s, &run, &old.fence, Seq::ZERO, &[]).await?;
    }
    ensure_eq!(
        append(s, &run, &a4.fence, Seq::ZERO, &events(1, 1)).await?,
        Seq::new(1),
        "the first append to a deleted run's id"
    );
    Ok(())
}

async fn delete_rules<S: Storage>(s: &S) -> Outcome {
    let delete = move |run: RunId| async move { s.delete(&run).await };
    let result = delete(run_id("unknown")).await;
    ensure!(
        result.is_ok(),
        "delete of an unknown run: expected Ok, got {result:?}"
    );

    let (running, reopened, done) = (run_id("r-open"), run_id("r-reopened"), run_id("r-done"));
    let started = of_kind(kind::RUN_STARTED, 1);
    let finished = of_kind(kind::RUN_FINISHED, 3);
    let logs = [
        (&running, vec![started.clone(), event(2)]),
        (
            &reopened,
            vec![
                started.clone(),
                finished.clone(),
                of_kind(kind::RUN_RESUMED, 4),
            ],
        ),
        (&done, vec![started.clone(), event(2), finished.clone()]),
    ];
    let mut leases = Vec::new();
    for (run, log) in &logs {
        let lease = take(s, run, "w", T0, false, 1).await?;
        append(s, run, &lease.fence, Seq::ZERO, log).await?;
        leases.push(lease);
    }
    for (run, log) in &logs[..2] {
        let result = delete((*run).clone()).await;
        ensure!(
            matches!(result, Err(StorageError::NotFinished)),
            "delete of {run:?}, whose last event is {}: expected Err(NotFinished), got {result:?}",
            log.last().map_or("none", |event| event.kind)
        );
        unchanged(s, run, &stored(1, log), "after a refused delete").await?;
    }
    let result = delete(done.clone()).await;
    ensure!(
        result.is_ok(),
        "delete of a finished run: expected Ok, got {result:?}"
    );
    unchanged(s, &done, &[], "after delete").await?;
    let result = delete(done.clone()).await;
    ensure!(
        result.is_ok(),
        "a second delete of a run: expected Ok, got {result:?}"
    );
    for (run, log) in &logs[..2] {
        unchanged(s, run, &stored(1, log), "after another run was deleted").await?;
    }
    ensure_eq!(
        open(s).await?,
        [running.clone(), reopened.clone()],
        "open_runs after delete"
    );
    // The lease row outlives delete, and the run starts anew under it.
    held(s, &done, "v", T0 + 1, false, "w", T0 + TTL).await?;
    ensure_eq!(
        append(s, &done, &leases[2].fence, Seq::ZERO, &[started]).await?,
        Seq::new(1),
        "the first append to a deleted run's id, under the lease held before"
    );
    ensure_eq!(
        open(s).await?,
        [done, running, reopened],
        "open_runs after a deleted run's id was used again"
    );
    Ok(())
}

async fn open_runs<S: Storage>(s: &S) -> Outcome {
    // Appended in this order; listed in `RunId` order, which is the byte order.
    let ids = [
        "run-c",
        "run-a",
        "done",
        "run-b10",
        "\u{e9}t\u{e9}",
        "run-b2",
        "Z",
        "leased-only",
        "finished-later",
    ];
    for (i, id) in ids.iter().enumerate() {
        let run = run_id(id);
        let lease = take(s, &run, "w", T0 + i as u64, false, 1).await?;
        let log = match *id {
            "leased-only" => continue,
            "done" => vec![
                of_kind(kind::RUN_STARTED, 1),
                of_kind(kind::RUN_FINISHED, 2),
            ],
            "run-b2" => vec![
                of_kind(kind::RUN_STARTED, 1),
                of_kind(kind::RUN_SUSPENDED, 2),
            ],
            _ => vec![of_kind(kind::RUN_STARTED, 1)],
        };
        append(s, &run, &lease.fence, Seq::ZERO, &log).await?;
        if *id == "finished-later" {
            append(
                s,
                &run,
                &lease.fence,
                Seq::new(1),
                &[of_kind(kind::RUN_FINISHED, 2)],
            )
            .await?;
        }
    }
    let want: Vec<RunId> = ["Z", "run-a", "run-b10", "run-b2", "run-c", "\u{e9}t\u{e9}"]
        .into_iter()
        .map(run_id)
        .collect();
    ensure_eq!(open(s).await?, want, "open_runs");
    Ok(())
}

async fn fault_before_commit<S: Storage + AppendFaults>(s: &S) -> Outcome {
    let run = run_id("r1");
    let lease = take(s, &run, "w", T0, false, 1).await?;
    append(s, &run, &lease.fence, Seq::ZERO, &events(1, 1)).await?;
    s.fail_next_append(AppendFault::BeforeCommit);
    let result = s
        .append(&run, &lease.fence, Seq::new(1), &events(2, 3))
        .await;
    ensure!(
        matches!(result, Err(StorageError::Backend(_))),
        "an append of 3 events with a fault before commit: expected Err(Backend), got {result:?}"
    );
    unchanged(
        s,
        &run,
        &stored(1, &events(1, 1)),
        "after an append with a fault before commit",
    )
    .await?;
    ensure_eq!(
        append(s, &run, &lease.fence, Seq::new(1), &events(2, 3)).await?,
        Seq::new(4),
        "the same append again"
    );
    unchanged(s, &run, &stored(1, &events(1, 4)), "after the append").await
}

async fn fault_after_commit<S: Storage + AppendFaults>(s: &S) -> Outcome {
    let run = run_id("r1");
    let lease = take(s, &run, "w", T0, false, 1).await?;
    append(s, &run, &lease.fence, Seq::ZERO, &events(1, 1)).await?;
    s.fail_next_append(AppendFault::AfterCommit);
    let result = s
        .append(&run, &lease.fence, Seq::new(1), &events(2, 3))
        .await;
    ensure!(
        matches!(result, Err(StorageError::Backend(_))),
        "an append of 3 events with a fault after commit: expected Err(Backend), got {result:?}"
    );
    let log = stored(1, &events(1, 4));
    unchanged(s, &run, &log, "after an append with a fault after commit").await?;
    conflict(s, &run, &lease.fence, Seq::new(1), &log).await?;
    ensure_eq!(
        append(s, &run, &lease.fence, Seq::new(4), &events(5, 1)).await?,
        Seq::new(5),
        "an append after the committed events"
    );
    Ok(())
}
