//! The lease a take holds (design note, sections 11 and 26): renewed beside the whole
//! take, every third of its TTL, until the take ends.
//!
//! Renewal decides nothing about the log. It keeps other workers waiting while this one
//! drives the run, and it stops a take whose lease another worker took. Whether an
//! append is accepted is the fence's decision alone, in the append's own transaction.

use std::future::Future;
use std::pin::{Pin, pin};
use std::task::{Context, Poll};

use futures::future::{Either, select};

use crate::clock::Clock;
use crate::error::RunError;
use crate::storage::{Lease, Storage};

/// How often a lease of `ttl_ms` is renewed, and how long a worker waiting for a held
/// lease sleeps at most before it asks again.
pub(crate) fn renewal_interval(ttl_ms: u64) -> u64 {
    (ttl_ms / 3).max(1)
}

/// Runs `take` while `lease` is renewed beside it, and returns what the take returned.
///
/// The take is polled first, so a take that is ready ends before a renewal that is due.
/// A renewal that finds the lease taken ends the take with [`RunError::LeaseLost`],
/// dropping it where it is. A renewal that fails is tried again at the next interval,
/// since it writes nothing; when none has succeeded by the lease's expiry on `clock`,
/// the take ends with the last storage error.
pub(crate) async fn renewed<S, F, T>(
    storage: &S,
    clock: &dyn Clock,
    lease: &Lease,
    ttl_ms: u64,
    take: F,
) -> Result<T, RunError>
where
    S: Storage,
    F: Future<Output = Result<T, RunError>>,
{
    let take = pin!(take);
    let renewal = pin!(renew(storage, clock, lease.clone(), ttl_ms));
    match select(take, renewal).await {
        Either::Left((result, _)) => result,
        Either::Right((stop, _)) => Err(stop),
    }
}

/// Renews `lease` every third of `ttl_ms` until it cannot: returns why the take ends.
async fn renew<S: Storage>(
    storage: &S,
    clock: &dyn Clock,
    mut lease: Lease,
    ttl_ms: u64,
) -> RunError {
    let interval = renewal_interval(ttl_ms);
    loop {
        clock.sleep(interval).await;
        // `now` is read before the call: a renewal that reaches the storage late extends
        // the lease from that earlier time, which only shortens it.
        match storage.renew(&lease, ttl_ms, clock.now_ms()).await {
            Ok(Some(renewed)) => lease = renewed,
            Ok(None) => return RunError::LeaseLost,
            // Tried again at the next interval while the lease may still hold.
            Err(error) if clock.now_ms() >= lease.expires_at_ms => return error.into(),
            Err(_) => {}
        }
        // A clock whose sleeps are ready at once renews once per poll, not in a loop
        // that never returns.
        YieldOnce(false).await;
    }
}

/// Pending once, waking itself, then ready.
struct YieldOnce(bool);

impl Future for YieldOnce {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        if self.0 {
            return Poll::Ready(());
        }
        self.0 = true;
        cx.waker().wake_by_ref();
        Poll::Pending
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};

    use futures::FutureExt;
    use futures::future::{pending, poll_fn};
    use rig_core::wasm_compat::WasmBoxedFuture;

    use super::*;
    use crate::id::{RunId, Seq};
    use crate::memory::MemoryStorage;
    use crate::storage::{Acquired, Fence, NewEvent, StorageError, StoredEvent};

    /// A clock the test moves; a sleep ends once the time reached its end.
    #[derive(Clone, Default)]
    struct Manual(Arc<AtomicU64>);

    impl Manual {
        fn set(&self, now: u64) {
            self.0.store(now, Ordering::SeqCst);
        }
    }

    impl Clock for Manual {
        fn now_ms(&self) -> u64 {
            self.0.load(Ordering::SeqCst)
        }

        fn sleep(&self, ms: u64) -> WasmBoxedFuture<'static, ()> {
            let now = self.0.clone();
            let end = now.load(Ordering::SeqCst) + ms;
            Box::pin(poll_fn(move |_| {
                if now.load(Ordering::SeqCst) >= end {
                    Poll::Ready(())
                } else {
                    Poll::Pending
                }
            }))
        }
    }

    /// A clock whose sleeps are ready at once and move it on.
    #[derive(Clone, Default)]
    struct Instant(Arc<AtomicU64>);

    impl Clock for Instant {
        fn now_ms(&self) -> u64 {
            self.0.load(Ordering::SeqCst)
        }

        fn sleep(&self, ms: u64) -> WasmBoxedFuture<'static, ()> {
            self.0.fetch_add(ms, Ordering::SeqCst);
            Box::pin(async {})
        }
    }

    /// A storage whose next `failing` renewals fail; it counts the renewals asked.
    #[derive(Clone, Default)]
    struct Flaky {
        inner: MemoryStorage,
        failing: Arc<AtomicUsize>,
        asked: Arc<AtomicUsize>,
    }

    impl Storage for Flaky {
        fn append<'a>(
            &'a self,
            run: &'a RunId,
            fence: &'a Fence,
            after: Seq,
            events: &'a [NewEvent],
        ) -> WasmBoxedFuture<'a, Result<Seq, StorageError>> {
            self.inner.append(run, fence, after, events)
        }

        fn load<'a>(
            &'a self,
            run: &'a RunId,
            after: Seq,
        ) -> WasmBoxedFuture<'a, Result<Vec<StoredEvent>, StorageError>> {
            self.inner.load(run, after)
        }

        fn acquire<'a>(
            &'a self,
            run: &'a RunId,
            owner: &'a str,
            ttl_ms: u64,
            now_ms: u64,
            reclaim: bool,
        ) -> WasmBoxedFuture<'a, Result<Acquired, StorageError>> {
            self.inner.acquire(run, owner, ttl_ms, now_ms, reclaim)
        }

        fn renew<'a>(
            &'a self,
            lease: &'a Lease,
            ttl_ms: u64,
            now_ms: u64,
        ) -> WasmBoxedFuture<'a, Result<Option<Lease>, StorageError>> {
            self.asked.fetch_add(1, Ordering::SeqCst);
            let failing = self.failing.load(Ordering::SeqCst);
            if failing > 0 {
                self.failing.store(failing - 1, Ordering::SeqCst);
                return Box::pin(async { Err(StorageError::Backend("renew failed".into())) });
            }
            self.inner.renew(lease, ttl_ms, now_ms)
        }

        fn release<'a>(
            &'a self,
            lease: &'a Lease,
        ) -> WasmBoxedFuture<'a, Result<(), StorageError>> {
            self.inner.release(lease)
        }

        fn delete<'a>(&'a self, run: &'a RunId) -> WasmBoxedFuture<'a, Result<(), StorageError>> {
            self.inner.delete(run)
        }

        fn open_runs(&self) -> WasmBoxedFuture<'_, Result<Vec<RunId>, StorageError>> {
            self.inner.open_runs()
        }
    }

    fn run() -> RunId {
        RunId::new("r").unwrap()
    }

    /// The lease `owner` takes on the run at `now`, for 30 ms.
    fn take(storage: &Flaky, owner: &str, now: u64) -> Acquired {
        storage
            .inner
            .acquire(&run(), owner, 30, now, false)
            .now_or_never()
            .unwrap()
            .unwrap()
    }

    fn taken(acquired: Acquired) -> Lease {
        match acquired {
            Acquired::Taken(lease) => lease,
            Acquired::Held { .. } => panic!("held"),
        }
    }

    /// The expiry another worker is told while the lease is held.
    fn held_until(storage: &Flaky, now: u64) -> u64 {
        match take(storage, "other", now) {
            Acquired::Held { expires_at_ms, .. } => expires_at_ms,
            Acquired::Taken(_) => panic!("taken"),
        }
    }

    /// A take that never ends and sets `dropped` when dropped.
    fn endless(dropped: Arc<AtomicBool>) -> impl Future<Output = Result<(), RunError>> {
        struct Guard(Arc<AtomicBool>);
        impl Drop for Guard {
            fn drop(&mut self) {
                self.0.store(true, Ordering::SeqCst);
            }
        }
        let guard = Guard(dropped);
        async move {
            let _guard = guard;
            pending::<Result<(), RunError>>().await
        }
    }

    #[test]
    fn a_pending_take_is_renewed_every_third_of_the_ttl() {
        let (storage, clock) = (Flaky::default(), Manual::default());
        let lease = taken(take(&storage, "me", 0));
        let dropped = Arc::new(AtomicBool::new(false));
        let mut held = Box::pin(renewed(
            &storage,
            &clock,
            &lease,
            30,
            endless(dropped.clone()),
        ));
        assert!(held.as_mut().now_or_never().is_none());
        for now in [5, 10, 25, 30, 40, 100] {
            clock.set(now);
            assert!(held.as_mut().now_or_never().is_none());
            assert!(held.as_mut().now_or_never().is_none());
        }
        // Renewed when polled at 10, 25, 40 and 100: each sleep starts after a renewal.
        assert_eq!(storage.asked.load(Ordering::SeqCst), 4);
        assert_eq!(held_until(&storage, 100), 130);
        assert!(!dropped.load(Ordering::SeqCst));
    }

    #[test]
    fn a_lease_taken_over_ends_the_take_at_its_next_renewal() {
        let (storage, clock) = (Flaky::default(), Manual::default());
        let lease = taken(take(&storage, "me", 0));
        let dropped = Arc::new(AtomicBool::new(false));
        let mut held = Box::pin(renewed(
            &storage,
            &clock,
            &lease,
            30,
            endless(dropped.clone()),
        ));
        assert!(held.as_mut().now_or_never().is_none());
        // Frozen past the expiry: another worker takes the lease.
        clock.set(31);
        taken(take(&storage, "other", 31));
        let ended = held.as_mut().now_or_never();
        assert!(matches!(ended, Some(Err(RunError::LeaseLost))), "{ended:?}");
        drop(held);
        assert!(dropped.load(Ordering::SeqCst));
    }

    #[test]
    fn a_ready_take_ends_before_a_due_renewal() {
        let (storage, clock) = (Flaky::default(), Manual::default());
        let lease = taken(take(&storage, "me", 0));
        clock.set(31);
        taken(take(&storage, "other", 31));
        let ready = renewed(&storage, &clock, &lease, 30, async { Ok(7) });
        assert!(matches!(ready.now_or_never(), Some(Ok(7))));
        assert_eq!(storage.asked.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn a_failed_renewal_is_tried_again_until_the_lease_expires() {
        let (storage, clock) = (Flaky::default(), Manual::default());
        let lease = taken(take(&storage, "me", 0));
        let dropped = Arc::new(AtomicBool::new(false));
        let mut held = Box::pin(renewed(
            &storage,
            &clock,
            &lease,
            30,
            endless(dropped.clone()),
        ));
        assert!(held.as_mut().now_or_never().is_none());
        // One failure, then a renewal from 20.
        storage.failing.store(1, Ordering::SeqCst);
        for now in [10, 20] {
            clock.set(now);
            assert!(held.as_mut().now_or_never().is_none());
            assert!(held.as_mut().now_or_never().is_none());
        }
        assert_eq!(held_until(&storage, 20), 50);
        // Failures until the renewed lease expires at 50 end the take with the error.
        storage.failing.store(usize::MAX, Ordering::SeqCst);
        for now in [30, 40] {
            clock.set(now);
            assert!(held.as_mut().now_or_never().is_none());
            assert!(held.as_mut().now_or_never().is_none());
        }
        clock.set(50);
        let ended = held.as_mut().now_or_never();
        assert!(
            matches!(ended, Some(Err(RunError::Storage(_)))),
            "{ended:?}"
        );
        assert_eq!(storage.asked.load(Ordering::SeqCst), 5);
    }

    #[test]
    fn a_clock_whose_sleeps_are_ready_at_once_renews_once_per_poll() {
        let (storage, clock) = (Flaky::default(), Instant::default());
        let lease = taken(take(&storage, "me", 0));
        let dropped = Arc::new(AtomicBool::new(false));
        let mut held = Box::pin(renewed(
            &storage,
            &clock,
            &lease,
            30,
            endless(dropped.clone()),
        ));
        for polls in 1..=3 {
            assert!(held.as_mut().now_or_never().is_none());
            assert_eq!(storage.asked.load(Ordering::SeqCst), polls);
        }
    }

    #[test]
    fn the_interval_is_a_third_of_the_ttl_and_never_zero() {
        assert_eq!(renewal_interval(30_000), 10_000);
        assert_eq!(renewal_interval(2), 1);
        assert_eq!(renewal_interval(0), 1);
    }
}
