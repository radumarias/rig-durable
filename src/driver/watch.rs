//! Every wait of a take goes through [`Watch::run`], so that one place decides when a
//! [`DurableAgent::suspend`](crate::DurableAgent::suspend) of the run ends it. A lease
//! taken by another worker ends the whole take from outside, where the lease is renewed
//! beside it (design note, section 26).

use std::future::Future;
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::Poll;

use futures::future::{Either, poll_fn, select};
use futures::task::AtomicWaker;

use crate::clock::Clock;

/// Raised by `suspend`, seen by the take that drives the run. One waiter at a time: the
/// take's current wait.
#[derive(Debug, Default)]
pub(crate) struct Signal {
    raised: AtomicBool,
    waker: AtomicWaker,
}

impl Signal {
    /// Raises the signal and wakes the take's current wait.
    pub(crate) fn raise(&self) {
        self.raised.store(true, Ordering::SeqCst);
        self.waker.wake();
    }

    /// Whether the signal was raised.
    pub(crate) fn raised(&self) -> bool {
        self.raised.load(Ordering::SeqCst)
    }

    /// Completes once the signal is raised.
    async fn wait(&self) {
        poll_fn(|cx| {
            if self.raised() {
                return Poll::Ready(());
            }
            self.waker.register(cx.waker());
            if self.raised() {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        })
        .await;
    }
}

/// How a watched wait ended.
#[derive(Debug)]
pub(crate) enum Waited<T> {
    /// The future completed.
    Done(T),
    /// The run is being suspended, and the future was dropped.
    Suspended,
}

/// What a take's waits watch: the suspend signal, and the clock for the grace period.
#[derive(Clone)]
pub(crate) struct Watch {
    pub(crate) signal: Arc<Signal>,
    pub(crate) clock: Arc<dyn Clock>,
    /// How long a running tool may go on after `suspend` (design note, section 14).
    pub(crate) grace_ms: u64,
}

impl Watch {
    /// Whether `suspend` was called for the run.
    pub(crate) fn suspending(&self) -> bool {
        self.signal.raised()
    }

    /// Runs `future` until it completes or the run is suspended. With `grace`, a
    /// suspended future is given the grace period to complete first: a running tool
    /// call. Without it, the future is dropped at once: a model call or a wait.
    ///
    /// The future is polled before the signal each time, so a future that is ready
    /// completes even when the signal was raised meanwhile.
    pub(crate) async fn run<F: Future>(&self, future: F, grace: bool) -> Waited<F::Output> {
        let future = pin!(future);
        let signal = pin!(self.signal.wait());
        let future = match select(future, signal).await {
            Either::Left((output, _)) => return Waited::Done(output),
            Either::Right(((), future)) => future,
        };
        if !grace {
            return Waited::Suspended;
        }
        match select(future, self.clock.sleep(self.grace_ms)).await {
            Either::Left((output, _)) => Waited::Done(output),
            Either::Right(_) => Waited::Suspended,
        }
    }
}

#[cfg(test)]
mod tests {
    use futures::FutureExt;
    use futures::executor::block_on;
    use rig_core::wasm_compat::WasmBoxedFuture;

    use super::*;

    /// A clock whose sleeps never end.
    struct Never;

    impl Clock for Never {
        fn now_ms(&self) -> u64 {
            0
        }

        fn sleep(&self, _ms: u64) -> WasmBoxedFuture<'static, ()> {
            Box::pin(futures::future::pending())
        }
    }

    /// A clock whose sleeps end at once.
    struct Instant;

    impl Clock for Instant {
        fn now_ms(&self) -> u64 {
            0
        }

        fn sleep(&self, _ms: u64) -> WasmBoxedFuture<'static, ()> {
            Box::pin(async {})
        }
    }

    fn watch(clock: Arc<dyn Clock>) -> Watch {
        Watch {
            signal: Arc::default(),
            clock,
            grace_ms: 10,
        }
    }

    #[test]
    fn a_ready_future_wins_over_the_signal() {
        let watch = watch(Arc::new(Instant));
        watch.signal.raise();
        assert!(matches!(
            block_on(watch.run(async { 7 }, false)),
            Waited::Done(7)
        ));
    }

    #[test]
    fn a_pending_future_is_dropped_on_suspend_or_after_the_grace() {
        let watch = watch(Arc::new(Instant));
        let mut waiting = Box::pin(watch.run(futures::future::pending::<()>(), false));
        assert!(waiting.as_mut().now_or_never().is_none());
        watch.signal.raise();
        assert!(matches!(block_on(waiting), Waited::Suspended));
        assert!(matches!(
            block_on(watch.run(futures::future::pending::<()>(), true)),
            Waited::Suspended
        ));
    }

    #[test]
    fn a_tool_may_finish_within_the_grace() {
        let watch = watch(Arc::new(Never));
        let (send, receive) = futures::channel::oneshot::channel::<u8>();
        let mut waiting = Box::pin(watch.run(receive, true));
        assert!(waiting.as_mut().now_or_never().is_none());
        watch.signal.raise();
        assert!(waiting.as_mut().now_or_never().is_none());
        send.send(3).unwrap();
        assert!(matches!(block_on(waiting), Waited::Done(Ok(3))));
    }
}
