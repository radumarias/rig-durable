//! The suite passes on the in-memory backend and on a reference backend, and catches
//! every bug seeded into that reference backend.

use std::collections::{BTreeMap, BTreeSet};
use std::pin::Pin;
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll};
use std::time::{SystemTime, UNIX_EPOCH};

use futures::executor::block_on;
use rig_core::wasm_compat::WasmBoxedFuture as BoxFuture;

use super::*;
use crate::memory::InjectedFault;

/// A bug seeded into [`Buggy`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Bug {
    /// Appends one event at a time, yielding between them; a fault before commit hits
    /// after the first event.
    PiecewiseAppend,
    /// Writes the events, then checks the fence and the seq, and keeps them on refusal.
    ChecksAfterWrite,
    /// Checks the seq before the fence.
    SeqBeforeFence,
    /// Never checks the seq: appends at the end of the log.
    NoSeqCheck,
    /// An empty append returns `after` without checking anything.
    EmptyAppendSkipsChecks,
    /// Numbers events with one counter for all runs.
    SharedSeq,
    /// Checks only the owner of the fence, not its epoch.
    FenceIgnoresEpoch,
    /// Refuses an append under a lease expired by the wall clock.
    AppendChecksExpiry,
    /// Stores `at_ms` as 0.
    DropsAtMs,
    /// Loads newest first.
    ReversedLoad,
    /// Orders a load by the seq as text, as a `TEXT` column would.
    SeqSortedAsText,
    /// Loads the event at `after` too.
    LoadAfterInclusive,
    /// Fails to load a run it does not know.
    UnknownRunErrors,
    /// The first take is epoch 0.
    FirstEpochZero,
    /// Sets the expiry to `ttl`, not `now + ttl`.
    ExpiryIsTtl,
    /// Takes the lease from any owner.
    LeaseIgnoresOwner,
    /// Answers `Held` with the asking owner.
    HeldNamesAsker,
    /// A lease never expires; only a release frees it.
    NeverExpires,
    /// Expired only when `now > expires_at_ms`.
    ExpiryOffByOne,
    /// The holder takes its live lease again without `reclaim`.
    ReclaimWithoutFlag,
    /// Any owner takes a live lease with `reclaim`.
    ReclaimAnyOwner,
    /// A reclaim keeps the epoch.
    ReclaimKeepsEpoch,
    /// `renew` does not check the fence.
    RenewAfterTakeover,
    /// `renew` never shortens the expiry.
    RenewKeepsLonger,
    /// `release` ends the lease whoever asks.
    ReleaseByAnyone,
    /// `release` does nothing.
    ReleaseDoesNothing,
    /// `release` deletes the lease row, so the epoch starts again.
    EpochResetOnRelease,
    /// `delete` deletes the lease row too.
    DeleteDropsLease,
    /// `delete` removes any run.
    DeleteUnfinished,
    /// `delete` refuses a run it does not know.
    DeleteUnknownErrors,
    /// `delete` accepts a run with `run_finished` anywhere in its log.
    DeleteChecksAnyEvent,
    /// `open_runs` lists finished runs too.
    OpenRunsIncludesFinished,
    /// `open_runs` lists runs in the order they were first written.
    OpenRunsInWriteOrder,
    /// `open_runs` lists runs that have a lease row and no events.
    OpenRunsListsLeased,
    /// A fault after commit rolls the append back.
    AfterCommitRollsBack,
}

impl Bug {
    /// Every bug, with the case that must catch it.
    const ALL: &'static [(Bug, Case)] = &[
        (Bug::PiecewiseAppend, Case::DroppedAppendIsAllOrNothing),
        (Bug::PiecewiseAppend, Case::FaultBeforeCommit),
        (Bug::ChecksAfterWrite, Case::RefusedAppendWritesNothing),
        (Bug::SeqBeforeFence, Case::FenceBeforeSeq),
        (Bug::NoSeqCheck, Case::ConflictOnWrongAfter),
        (Bug::EmptyAppendSkipsChecks, Case::EmptyAppendOnlyChecks),
        (Bug::SharedSeq, Case::RunsAreSeparate),
        (Bug::FenceIgnoresEpoch, Case::ReclaimOwn),
        (Bug::FenceIgnoresEpoch, Case::EpochNeverDecreases),
        (Bug::AppendChecksExpiry, Case::AppendIgnoresExpiry),
        (Bug::DropsAtMs, Case::AppendNumbersFromOne),
        (Bug::ReversedLoad, Case::LoadIsOrdered),
        (Bug::SeqSortedAsText, Case::LoadIsOrdered),
        (Bug::LoadAfterInclusive, Case::LoadAfter),
        (Bug::UnknownRunErrors, Case::UnknownRun),
        (Bug::FirstEpochZero, Case::AcquireFresh),
        (Bug::ExpiryIsTtl, Case::AcquireFresh),
        (Bug::LeaseIgnoresOwner, Case::LeaseExcludesOtherOwner),
        (Bug::HeldNamesAsker, Case::LeaseExcludesOtherOwner),
        (Bug::NeverExpires, Case::LeaseExpires),
        (Bug::ExpiryOffByOne, Case::LeaseExpires),
        (Bug::ReclaimWithoutFlag, Case::ReclaimOwn),
        (Bug::ReclaimAnyOwner, Case::LeaseExcludesOtherOwner),
        (Bug::ReclaimKeepsEpoch, Case::ReclaimOwn),
        (Bug::RenewAfterTakeover, Case::LeaseExpires),
        (Bug::RenewKeepsLonger, Case::Renew),
        (Bug::ReleaseByAnyone, Case::Release),
        (Bug::ReleaseDoesNothing, Case::Release),
        (Bug::EpochResetOnRelease, Case::EpochNeverDecreases),
        (Bug::DeleteDropsLease, Case::EpochNeverDecreases),
        (Bug::DeleteDropsLease, Case::DeleteRules),
        (Bug::DeleteUnfinished, Case::DeleteRules),
        (Bug::DeleteUnknownErrors, Case::DeleteRules),
        (Bug::DeleteChecksAnyEvent, Case::DeleteRules),
        (Bug::OpenRunsIncludesFinished, Case::OpenRuns),
        (Bug::OpenRunsInWriteOrder, Case::OpenRuns),
        (Bug::OpenRunsListsLeased, Case::OpenRuns),
        (Bug::AfterCommitRollsBack, Case::FaultAfterCommit),
    ];
}

/// A second, independent backend that follows the trait, except for one seeded bug.
#[derive(Debug, Default)]
struct Buggy {
    bug: Option<Bug>,
    state: Mutex<State>,
}

#[derive(Debug, Default)]
struct State {
    runs: BTreeMap<RunId, Vec<StoredEvent>>,
    /// Runs in the order they were first written.
    written: Vec<RunId>,
    leases: BTreeMap<RunId, Row>,
    /// The last seq given out, for [`Bug::SharedSeq`].
    shared: u64,
    fault: Option<AppendFault>,
}

#[derive(Debug)]
struct Row {
    owner: String,
    epoch: u64,
    /// 0 once released.
    expires_at_ms: u64,
}

impl Buggy {
    fn new(bug: Option<Bug>) -> Self {
        Self {
            bug,
            state: Mutex::default(),
        }
    }

    fn has(&self, bug: Bug) -> bool {
        self.bug == Some(bug)
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn holds(&self, row: &Row, fence: &Fence) -> bool {
        row.owner == fence.owner && (self.has(Bug::FenceIgnoresEpoch) || row.epoch == fence.epoch)
    }

    /// Checks an append after `after` to a run whose last seq is `last`.
    fn check(
        &self,
        state: &State,
        run: &RunId,
        fence: &Fence,
        after: Seq,
        last: Seq,
    ) -> Result<(), StorageError> {
        let fenced = !state.leases.get(run).is_some_and(|row| {
            self.holds(row, fence)
                && !(self.has(Bug::AppendChecksExpiry) && row.expires_at_ms < wall_clock_ms())
        });
        let conflict = !self.has(Bug::NoSeqCheck) && last != after;
        match (fenced, conflict) {
            (true, true) if self.has(Bug::SeqBeforeFence) => Err(StorageError::Conflict { last }),
            (true, _) => Err(StorageError::Fenced),
            (false, true) => Err(StorageError::Conflict { last }),
            (false, false) => Ok(()),
        }
    }

    /// One append in one lock: the whole append, or one piece of a piecewise one.
    fn append_now(
        &self,
        run: &RunId,
        fence: &Fence,
        after: Seq,
        events: &[NewEvent],
        fault: Option<AppendFault>,
    ) -> Result<Seq, StorageError> {
        let mut state = self.lock();
        if fault == Some(AppendFault::BeforeCommit) {
            return Err(injected(AppendFault::BeforeCommit));
        }
        if events.is_empty() && self.has(Bug::EmptyAppendSkipsChecks) {
            return Ok(after);
        }
        let before = state.last_seq(run);
        if !self.has(Bug::ChecksAfterWrite) {
            self.check(&state, run, fence, after, before)?;
        }
        let last = self.write(&mut state, run, events);
        if self.has(Bug::ChecksAfterWrite) {
            self.check(&state, run, fence, after, before)?;
        }
        match fault {
            Some(AppendFault::AfterCommit) => {
                if self.has(Bug::AfterCommitRollsBack) {
                    let log = state.runs.entry(run.clone()).or_default();
                    log.truncate(log.len() - events.len());
                }
                Err(injected(AppendFault::AfterCommit))
            }
            _ => Ok(last),
        }
    }

    fn write(&self, state: &mut State, run: &RunId, events: &[NewEvent]) -> Seq {
        let mut seq = state.last_seq(run);
        if events.is_empty() {
            return seq;
        }
        if !state.runs.contains_key(run) {
            state.written.push(run.clone());
        }
        for event in events {
            seq = if self.has(Bug::SharedSeq) {
                state.shared += 1;
                Seq::new(state.shared)
            } else {
                seq.next()
            };
            let mut stored = StoredEvent::from_new(seq, event);
            if self.has(Bug::DropsAtMs) {
                stored.at_ms = 0;
            }
            state.runs.entry(run.clone()).or_default().push(stored);
        }
        seq
    }

    fn expired(&self, row: &Row, now_ms: u64) -> bool {
        row.expires_at_ms == 0
            || match self.bug {
                Some(Bug::NeverExpires) => false,
                Some(Bug::ExpiryOffByOne) => now_ms > row.expires_at_ms,
                _ => now_ms >= row.expires_at_ms,
            }
    }

    fn acquire_now(
        &self,
        run: &RunId,
        owner: &str,
        ttl_ms: u64,
        now_ms: u64,
        reclaim: bool,
    ) -> Acquired {
        let mut state = self.lock();
        let epoch = match state.leases.get(run) {
            None if self.has(Bug::FirstEpochZero) => 0,
            None => 1,
            Some(row) => {
                let own = row.owner == owner;
                let reclaimed = (own && (reclaim || self.has(Bug::ReclaimWithoutFlag)))
                    || (reclaim && self.has(Bug::ReclaimAnyOwner));
                if !(self.expired(row, now_ms) || reclaimed || self.has(Bug::LeaseIgnoresOwner)) {
                    return Acquired::Held {
                        owner: if self.has(Bug::HeldNamesAsker) {
                            owner.to_owned()
                        } else {
                            row.owner.clone()
                        },
                        expires_at_ms: row.expires_at_ms,
                    };
                }
                if reclaimed && own && self.has(Bug::ReclaimKeepsEpoch) {
                    row.epoch
                } else {
                    row.epoch + 1
                }
            }
        };
        let expires_at_ms = if self.has(Bug::ExpiryIsTtl) {
            ttl_ms
        } else {
            now_ms + ttl_ms
        };
        state.leases.insert(
            run.clone(),
            Row {
                owner: owner.to_owned(),
                epoch,
                expires_at_ms,
            },
        );
        Acquired::Taken(Lease {
            run: run.clone(),
            fence: fence(owner, epoch),
            expires_at_ms,
        })
    }

    fn renew_now(&self, lease: &Lease, ttl_ms: u64, now_ms: u64) -> Option<Lease> {
        let mut state = self.lock();
        let row = state.leases.get_mut(&lease.run)?;
        if !self.holds(row, &lease.fence) && !self.has(Bug::RenewAfterTakeover) {
            return None;
        }
        row.expires_at_ms = if self.has(Bug::RenewKeepsLonger) {
            row.expires_at_ms.max(now_ms + ttl_ms)
        } else {
            now_ms + ttl_ms
        };
        Some(Lease {
            expires_at_ms: row.expires_at_ms,
            ..lease.clone()
        })
    }

    fn release_now(&self, lease: &Lease) {
        let mut state = self.lock();
        let Some(row) = state.leases.get_mut(&lease.run) else {
            return;
        };
        if !(self.holds(row, &lease.fence) || self.has(Bug::ReleaseByAnyone))
            || self.has(Bug::ReleaseDoesNothing)
        {
            return;
        }
        if self.has(Bug::EpochResetOnRelease) {
            state.leases.remove(&lease.run);
        } else {
            row.expires_at_ms = 0;
        }
    }

    fn delete_now(&self, run: &RunId) -> Result<(), StorageError> {
        let mut state = self.lock();
        let Some(log) = state.runs.get(run) else {
            return if self.has(Bug::DeleteUnknownErrors) {
                Err(StorageError::Backend("unknown run".into()))
            } else {
                Ok(())
            };
        };
        let finished = if self.has(Bug::DeleteChecksAnyEvent) {
            log.iter().any(|event| event.kind == kind::RUN_FINISHED)
        } else {
            log.last()
                .is_some_and(|event| event.kind == kind::RUN_FINISHED)
        };
        if !finished && !self.has(Bug::DeleteUnfinished) {
            return Err(StorageError::NotFinished);
        }
        state.runs.remove(run);
        state.written.retain(|id| id != run);
        if self.has(Bug::DeleteDropsLease) {
            state.leases.remove(run);
        }
        Ok(())
    }

    fn load_now(&self, run: &RunId, after: Seq) -> Result<Vec<StoredEvent>, StorageError> {
        let state = self.lock();
        let Some(log) = state.runs.get(run) else {
            return if self.has(Bug::UnknownRunErrors) {
                Err(StorageError::Backend("unknown run".into()))
            } else {
                Ok(Vec::new())
            };
        };
        let mut events: Vec<StoredEvent> = log
            .iter()
            .filter(|event| {
                event.seq > after || (self.has(Bug::LoadAfterInclusive) && event.seq == after)
            })
            .cloned()
            .collect();
        match self.bug {
            Some(Bug::ReversedLoad) => events.reverse(),
            Some(Bug::SeqSortedAsText) => events.sort_by_key(|event| event.seq.to_string()),
            _ => {}
        }
        Ok(events)
    }

    fn open_runs_now(&self) -> Vec<RunId> {
        let state = self.lock();
        let order: Vec<&RunId> = if self.has(Bug::OpenRunsInWriteOrder) {
            state.written.iter().collect()
        } else if self.has(Bug::OpenRunsListsLeased) {
            let all: BTreeSet<&RunId> = state.runs.keys().chain(state.leases.keys()).collect();
            all.into_iter().collect()
        } else {
            state.runs.keys().collect()
        };
        order
            .into_iter()
            .filter(|run| {
                let last = state.runs.get(*run).and_then(|log| log.last());
                self.has(Bug::OpenRunsIncludesFinished)
                    || last.is_none_or(|event| event.kind != kind::RUN_FINISHED)
            })
            .cloned()
            .collect()
    }
}

impl State {
    fn last_seq(&self, run: &RunId) -> Seq {
        self.runs
            .get(run)
            .and_then(|log| log.last())
            .map_or(Seq::ZERO, |event| event.seq)
    }
}

fn injected(fault: AppendFault) -> StorageError {
    StorageError::Backend(Box::new(InjectedFault(fault)))
}

fn wall_clock_ms() -> u64 {
    let since = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    u64::try_from(since.as_millis()).unwrap_or(u64::MAX)
}

/// Returns `Pending` once, then `Ready`.
#[derive(Default)]
struct YieldOnce(bool);

impl Future for YieldOnce {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        if self.0 {
            Poll::Ready(())
        } else {
            self.0 = true;
            cx.waker().wake_by_ref();
            Poll::Pending
        }
    }
}

impl AppendFaults for Buggy {
    fn fail_next_append(&self, fault: AppendFault) {
        self.lock().fault = Some(fault);
    }
}

impl Storage for Buggy {
    fn append<'a>(
        &'a self,
        run: &'a RunId,
        fence: &'a Fence,
        after: Seq,
        events: &'a [NewEvent],
    ) -> BoxFuture<'a, Result<Seq, StorageError>> {
        Box::pin(async move {
            let fault = self.lock().fault.take();
            if !self.has(Bug::PiecewiseAppend) || events.len() < 2 {
                return self.append_now(run, fence, after, events, fault);
            }
            let mut last = after;
            for (i, event) in events.iter().enumerate() {
                if i > 0 {
                    if fault == Some(AppendFault::BeforeCommit) {
                        return Err(injected(AppendFault::BeforeCommit));
                    }
                    YieldOnce::default().await;
                }
                last = self.append_now(run, fence, last, std::slice::from_ref(event), None)?;
            }
            match fault {
                Some(fault) => Err(injected(fault)),
                None => Ok(last),
            }
        })
    }

    fn load<'a>(
        &'a self,
        run: &'a RunId,
        after: Seq,
    ) -> BoxFuture<'a, Result<Vec<StoredEvent>, StorageError>> {
        Box::pin(async move { self.load_now(run, after) })
    }

    fn acquire<'a>(
        &'a self,
        run: &'a RunId,
        owner: &'a str,
        ttl_ms: u64,
        now_ms: u64,
        reclaim: bool,
    ) -> BoxFuture<'a, Result<Acquired, StorageError>> {
        Box::pin(async move { Ok(self.acquire_now(run, owner, ttl_ms, now_ms, reclaim)) })
    }

    fn renew<'a>(
        &'a self,
        lease: &'a Lease,
        ttl_ms: u64,
        now_ms: u64,
    ) -> BoxFuture<'a, Result<Option<Lease>, StorageError>> {
        Box::pin(async move { Ok(self.renew_now(lease, ttl_ms, now_ms)) })
    }

    fn release<'a>(&'a self, lease: &'a Lease) -> BoxFuture<'a, Result<(), StorageError>> {
        Box::pin(async move {
            self.release_now(lease);
            Ok(())
        })
    }

    fn delete<'a>(&'a self, run: &'a RunId) -> BoxFuture<'a, Result<(), StorageError>> {
        Box::pin(async move { self.delete_now(run) })
    }

    fn open_runs(&self) -> BoxFuture<'_, Result<Vec<RunId>, StorageError>> {
        Box::pin(async move { Ok(self.open_runs_now()) })
    }
}

fn run_buggy(bug: Option<Bug>) -> Report {
    block_on(run_with_faults(|| async move { Buggy::new(bug) }))
}

#[test]
fn memory_storage_passes() {
    let report = block_on(run_with_faults(|| async { MemoryStorage::new() }));
    report.assert_ok();
    assert_eq!(report.passed.len(), Case::ALL.len() + Case::FAULTS.len());
}

#[test]
fn the_reference_backend_passes() {
    run_buggy(None).assert_ok();
}

#[test]
fn every_seeded_bug_is_caught_by_its_case() {
    let mut missed = Vec::new();
    for &(bug, case) in Bug::ALL {
        let report = run_buggy(Some(bug));
        if !report.failed_cases().contains(&case) {
            missed.push(format!("{bug:?} not caught by {case}: {report}"));
        }
    }
    assert!(missed.is_empty(), "{}", missed.join("\n"));
}

#[test]
fn every_case_catches_a_seeded_bug() {
    let caught: BTreeSet<&str> = Bug::ALL.iter().map(|(_, case)| case.name()).collect();
    for case in Case::ALL.iter().chain(Case::FAULTS) {
        assert!(caught.contains(case.name()), "no seeded bug for {case}");
    }
}

#[test]
fn a_report_names_its_failures() {
    let report = run_buggy(Some(Bug::ReversedLoad));
    assert!(!report.is_ok());
    let text = report.to_string();
    assert!(
        text.contains("load_is_ordered: the seqs of a load"),
        "{text}"
    );
    let panic = std::panic::catch_unwind(|| report.assert_ok()).unwrap_err();
    let message = panic.downcast_ref::<String>().unwrap();
    assert!(message.starts_with("storage conformance: "), "{message}");
}

#[test]
fn case_lists_are_complete_and_names_unique() {
    let names: BTreeSet<&str> = Case::ALL
        .iter()
        .chain(Case::FAULTS)
        .map(|c| c.name())
        .collect();
    assert_eq!(names.len(), Case::ALL.len() + Case::FAULTS.len());
    assert_eq!(names.len(), 22);
}

#[test]
fn a_dyn_storage_passes() {
    use std::sync::Arc;

    let report = block_on(run(|| async {
        Arc::new(MemoryStorage::new()) as Arc<dyn Storage>
    }));
    report.assert_ok();
    assert_eq!(report.passed, Case::ALL);
}
