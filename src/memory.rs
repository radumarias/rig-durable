//! An in-memory [`Storage`], for tests and for runs that need not survive the process.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use rig_core::wasm_compat::WasmBoxedFuture as BoxFuture;

use crate::event::kind;
use crate::id::{RunId, Seq};
use crate::storage::{Acquired, Fence, Lease, NewEvent, Storage, StorageError, StoredEvent};

/// A fault [`MemoryStorage`] injects into one append, for kill tests (design note,
/// section 15).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum AppendFault {
    /// The append fails and nothing is committed.
    BeforeCommit,
    /// The append commits and then reports an error. A fenced or conflicting append
    /// reports that error instead, and commits nothing.
    AfterCommit,
}

/// The error an injected fault reports, inside [`StorageError::Backend`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("injected append fault: {0:?}")]
pub struct InjectedFault(pub AppendFault);

/// Keeps events and lease rows in memory. Clones share the same data, so a test can
/// keep one handle while a run that uses another is dropped.
///
/// No lock is held across an `.await`: every call does its work in one poll.
#[derive(Clone, Debug, Default)]
pub struct MemoryStorage {
    state: Arc<Mutex<State>>,
}

#[derive(Debug, Default)]
struct State {
    runs: BTreeMap<RunId, Vec<StoredEvent>>,
    /// Never deleted, so that the epoch of a run never decreases.
    leases: BTreeMap<RunId, LeaseRow>,
    /// Append calls received so far.
    appends: u64,
    /// Faults by the number of the append call they hit.
    faults: BTreeMap<u64, AppendFault>,
}

#[derive(Debug)]
struct LeaseRow {
    owner: String,
    epoch: u64,
    /// 0 once released.
    expires_at_ms: u64,
}

impl LeaseRow {
    fn holds(&self, fence: &Fence) -> bool {
        self.owner == fence.owner && self.epoch == fence.epoch
    }
}

impl MemoryStorage {
    /// An empty storage.
    pub fn new() -> Self {
        Self::default()
    }

    /// Makes append call number `n` fail with `fault`. Calls are numbered from 1 and
    /// counted over the life of the storage and all its clones, failed calls included;
    /// [`appends`](Self::appends) gives the count so far. One fault per call number; a
    /// later one for the same number replaces it.
    pub fn fail_append(&self, n: u64, fault: AppendFault) {
        self.lock().faults.insert(n, fault);
    }

    /// The number of append calls received so far.
    pub fn appends(&self) -> u64 {
        self.lock().appends
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl State {
    fn last_seq(&self, run: &RunId) -> Seq {
        self.runs
            .get(run)
            .and_then(|events| events.last())
            .map_or(Seq::ZERO, |event| event.seq)
    }

    fn append(
        &mut self,
        run: &RunId,
        fence: &Fence,
        after: Seq,
        events: &[NewEvent],
    ) -> Result<Seq, StorageError> {
        self.appends += 1;
        let fault = self.faults.remove(&self.appends);
        if fault == Some(AppendFault::BeforeCommit) {
            return Err(injected(AppendFault::BeforeCommit));
        }
        if !self.leases.get(run).is_some_and(|row| row.holds(fence)) {
            return Err(StorageError::Fenced);
        }
        let last = self.last_seq(run);
        if last != after {
            return Err(StorageError::Conflict { last });
        }
        let mut seq = last;
        if !events.is_empty() {
            let log = self.runs.entry(run.clone()).or_default();
            for event in events {
                seq = seq.next();
                log.push(StoredEvent::from_new(seq, event));
            }
        }
        match fault {
            Some(fault) => Err(injected(fault)),
            None => Ok(seq),
        }
    }

    fn acquire(
        &mut self,
        run: &RunId,
        owner: &str,
        ttl_ms: u64,
        now_ms: u64,
        reclaim: bool,
    ) -> Acquired {
        let epoch = match self.leases.get(run) {
            None => 0,
            Some(row) if now_ms >= row.expires_at_ms || (reclaim && row.owner == owner) => {
                row.epoch
            }
            Some(row) => {
                return Acquired::Held {
                    owner: row.owner.clone(),
                    expires_at_ms: row.expires_at_ms,
                };
            }
        } + 1;
        let expires_at_ms = now_ms.saturating_add(ttl_ms);
        self.leases.insert(
            run.clone(),
            LeaseRow {
                owner: owner.to_owned(),
                epoch,
                expires_at_ms,
            },
        );
        Acquired::Taken(Lease {
            run: run.clone(),
            fence: Fence {
                owner: owner.to_owned(),
                epoch,
            },
            expires_at_ms,
        })
    }

    fn renew(&mut self, lease: &Lease, ttl_ms: u64, now_ms: u64) -> Option<Lease> {
        let row = self.leases.get_mut(&lease.run)?;
        if !row.holds(&lease.fence) {
            return None;
        }
        row.expires_at_ms = now_ms.saturating_add(ttl_ms);
        Some(Lease {
            expires_at_ms: row.expires_at_ms,
            ..lease.clone()
        })
    }

    fn release(&mut self, lease: &Lease) {
        if let Some(row) = self.leases.get_mut(&lease.run)
            && row.holds(&lease.fence)
        {
            row.expires_at_ms = 0;
        }
    }

    fn delete(&mut self, run: &RunId) -> Result<(), StorageError> {
        match self.runs.get(run).and_then(|events| events.last()) {
            None => Ok(()),
            Some(last) if last.kind == kind::RUN_FINISHED => {
                self.runs.remove(run);
                Ok(())
            }
            Some(_) => Err(StorageError::NotFinished),
        }
    }

    fn open_runs(&self) -> Vec<RunId> {
        self.runs
            .iter()
            .filter(|(_, events)| events.last().is_some_and(|e| e.kind != kind::RUN_FINISHED))
            .map(|(run, _)| run.clone())
            .collect()
    }
}

fn injected(fault: AppendFault) -> StorageError {
    StorageError::Backend(Box::new(InjectedFault(fault)))
}

impl Storage for MemoryStorage {
    fn append<'a>(
        &'a self,
        run: &'a RunId,
        fence: &'a Fence,
        after: Seq,
        events: &'a [NewEvent],
    ) -> BoxFuture<'a, Result<Seq, StorageError>> {
        Box::pin(async move { self.lock().append(run, fence, after, events) })
    }

    fn load<'a>(
        &'a self,
        run: &'a RunId,
        after: Seq,
    ) -> BoxFuture<'a, Result<Vec<StoredEvent>, StorageError>> {
        Box::pin(async move {
            Ok(self.lock().runs.get(run).map_or_else(Vec::new, |events| {
                events.iter().filter(|e| e.seq > after).cloned().collect()
            }))
        })
    }

    fn acquire<'a>(
        &'a self,
        run: &'a RunId,
        owner: &'a str,
        ttl_ms: u64,
        now_ms: u64,
        reclaim: bool,
    ) -> BoxFuture<'a, Result<Acquired, StorageError>> {
        Box::pin(async move { Ok(self.lock().acquire(run, owner, ttl_ms, now_ms, reclaim)) })
    }

    fn renew<'a>(
        &'a self,
        lease: &'a Lease,
        ttl_ms: u64,
        now_ms: u64,
    ) -> BoxFuture<'a, Result<Option<Lease>, StorageError>> {
        Box::pin(async move { Ok(self.lock().renew(lease, ttl_ms, now_ms)) })
    }

    fn release<'a>(&'a self, lease: &'a Lease) -> BoxFuture<'a, Result<(), StorageError>> {
        Box::pin(async move {
            self.lock().release(lease);
            Ok(())
        })
    }

    fn delete<'a>(&'a self, run: &'a RunId) -> BoxFuture<'a, Result<(), StorageError>> {
        Box::pin(async move { self.lock().delete(run) })
    }

    fn open_runs(&self) -> BoxFuture<'_, Result<Vec<RunId>, StorageError>> {
        Box::pin(async move { Ok(self.lock().open_runs()) })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::executor::block_on;

    fn run(id: &str) -> RunId {
        RunId::new(id).unwrap()
    }

    fn event(kind: &'static str) -> NewEvent {
        NewEvent {
            format: 1,
            kind,
            at_ms: 0,
            body: "{}".to_owned(),
        }
    }

    fn take(storage: &MemoryStorage, run: &RunId, owner: &str, now_ms: u64) -> Lease {
        match block_on(storage.acquire(run, owner, 100, now_ms, false)).unwrap() {
            Acquired::Taken(lease) => lease,
            held => panic!("not taken: {held:?}"),
        }
    }

    #[test]
    fn append_checks_fence_then_seq() {
        let storage = MemoryStorage::new();
        let r1 = run("r1");
        let stranger = Fence {
            owner: "w".into(),
            epoch: 1,
        };
        let e = [event(kind::RUN_STARTED)];
        assert!(matches!(
            block_on(storage.append(&r1, &stranger, Seq::ZERO, &e)),
            Err(StorageError::Fenced)
        ));
        let lease = take(&storage, &r1, "w", 0);
        assert_eq!(
            block_on(storage.append(&r1, &lease.fence, Seq::ZERO, &e)).unwrap(),
            Seq::new(1)
        );
        assert!(matches!(
            block_on(storage.append(&r1, &lease.fence, Seq::ZERO, &e)),
            Err(StorageError::Conflict { last }) if last == Seq::new(1)
        ));
        let two = [event(kind::RUN_RESUMED), event(kind::RUN_SUSPENDED)];
        assert_eq!(
            block_on(storage.append(&r1, &lease.fence, Seq::new(1), &two)).unwrap(),
            Seq::new(3)
        );
        let loaded = block_on(storage.load(&r1, Seq::new(1))).unwrap();
        assert_eq!(
            loaded.iter().map(|e| e.seq.get()).collect::<Vec<_>>(),
            [2, 3]
        );
        assert_eq!(loaded[0].kind, kind::RUN_RESUMED);
    }

    #[test]
    fn a_takeover_fences_the_old_holder_and_epochs_only_grow() {
        let storage = MemoryStorage::new();
        let r1 = run("r1");
        let a = take(&storage, &r1, "a", 0);
        assert_eq!(a.fence.epoch, 1);
        // Held until it expires; reclaim only by the same owner.
        assert!(matches!(
            block_on(storage.acquire(&r1, "b", 100, 99, true)).unwrap(),
            Acquired::Held { ref owner, expires_at_ms: 100 } if owner == "a"
        ));
        let b = take(&storage, &r1, "b", 100);
        assert_eq!(b.fence.epoch, 2);
        assert!(block_on(storage.renew(&a, 100, 100)).unwrap().is_none());
        assert!(matches!(
            block_on(storage.append(&r1, &a.fence, Seq::ZERO, &[event(kind::RUN_STARTED)])),
            Err(StorageError::Fenced)
        ));
        // A stale release does nothing; the holder's release keeps the epoch.
        block_on(storage.release(&a)).unwrap();
        assert!(matches!(
            block_on(storage.acquire(&r1, "c", 100, 150, false)).unwrap(),
            Acquired::Held { .. }
        ));
        block_on(storage.release(&b)).unwrap();
        let c = take(&storage, &r1, "c", 150);
        assert_eq!(c.fence.epoch, 3);
        // Reclaim by the holder raises the epoch too.
        let Acquired::Taken(c2) = block_on(storage.acquire(&r1, "c", 100, 151, true)).unwrap()
        else {
            panic!("reclaim refused")
        };
        assert_eq!(c2.fence.epoch, 4);
        // Renew works after expiry while nobody took the lease.
        let renewed = block_on(storage.renew(&c2, 100, 1_000)).unwrap().unwrap();
        assert_eq!(renewed.expires_at_ms, 1_100);
    }

    #[test]
    fn delete_and_open_runs() {
        let storage = MemoryStorage::new();
        let (r1, r2) = (run("r1"), run("r2"));
        let l1 = take(&storage, &r1, "w", 0);
        let l2 = take(&storage, &r2, "w", 0);
        block_on(storage.append(&r1, &l1.fence, Seq::ZERO, &[event(kind::RUN_STARTED)])).unwrap();
        block_on(storage.append(&r2, &l2.fence, Seq::ZERO, &[event(kind::RUN_STARTED)])).unwrap();
        block_on(storage.append(&r2, &l2.fence, Seq::new(1), &[event(kind::RUN_FINISHED)]))
            .unwrap();
        assert_eq!(
            block_on(storage.open_runs()).unwrap(),
            std::slice::from_ref(&r1)
        );
        assert!(matches!(
            block_on(storage.delete(&r1)),
            Err(StorageError::NotFinished)
        ));
        block_on(storage.delete(&r2)).unwrap();
        block_on(storage.delete(&run("unknown"))).unwrap();
        assert!(block_on(storage.load(&r2, Seq::ZERO)).unwrap().is_empty());
        // The lease row outlives delete: the next take is epoch 2.
        block_on(storage.release(&l2)).unwrap();
        assert_eq!(take(&storage, &r2, "w2", 0).fence.epoch, 2);
    }

    #[test]
    fn injected_faults() {
        let storage = MemoryStorage::new();
        let r1 = run("r1");
        let lease = take(&storage, &r1, "w", 0);
        storage.fail_append(1, AppendFault::BeforeCommit);
        storage.fail_append(2, AppendFault::AfterCommit);
        let e = [event(kind::RUN_STARTED)];
        let err = block_on(storage.append(&r1, &lease.fence, Seq::ZERO, &e)).unwrap_err();
        let StorageError::Backend(source) = err else {
            panic!("{err:?}")
        };
        assert_eq!(
            source.downcast_ref::<InjectedFault>(),
            Some(&InjectedFault(AppendFault::BeforeCommit))
        );
        assert!(block_on(storage.load(&r1, Seq::ZERO)).unwrap().is_empty());

        let err = block_on(storage.append(&r1, &lease.fence, Seq::ZERO, &e)).unwrap_err();
        assert!(matches!(err, StorageError::Backend(_)));
        assert_eq!(block_on(storage.load(&r1, Seq::ZERO)).unwrap().len(), 1);

        assert_eq!(
            block_on(storage.append(&r1, &lease.fence, Seq::new(1), &e)).unwrap(),
            Seq::new(2)
        );
        assert_eq!(storage.appends(), 3);
    }

    #[test]
    fn an_unpolled_append_commits_nothing() {
        let storage = MemoryStorage::new();
        let r1 = run("r1");
        let lease = take(&storage, &r1, "w", 0);
        let e = [event(kind::RUN_STARTED)];
        drop(storage.append(&r1, &lease.fence, Seq::ZERO, &e));
        assert!(block_on(storage.load(&r1, Seq::ZERO)).unwrap().is_empty());
        assert_eq!(storage.appends(), 0);
    }

    #[test]
    fn arc_dyn_storage_is_a_storage() {
        fn assert_storage<S: Storage>(_: &S) {}
        let storage: Arc<dyn Storage> = Arc::new(MemoryStorage::new());
        assert_storage(&storage);
        assert!(block_on(storage.open_runs()).unwrap().is_empty());
    }
}
