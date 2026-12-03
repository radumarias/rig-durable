//! The runs a [`DurableAgent`](crate::DurableAgent) drives, each with its suspend signal
//! and the `suspend` calls waiting for it to stop (design note, sections 11 and 14).

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use futures::channel::oneshot;

use crate::driver::Signal;
use crate::error::RunError;
use crate::id::RunId;

/// The runs being driven, by id.
#[derive(Debug, Default)]
pub(crate) struct Runs {
    entries: Mutex<BTreeMap<RunId, Entry>>,
}

#[derive(Debug)]
struct Entry {
    signal: Arc<Signal>,
    /// Dropped with the entry, which ends each waiting `suspend`.
    waiters: Vec<oneshot::Sender<()>>,
}

impl Runs {
    /// Marks `id` as driven here until the guard drops; `Busy` if it already is.
    pub(crate) fn enter(&self, id: &RunId) -> Result<Busy<'_>, RunError> {
        let mut entries = self.lock();
        if entries.contains_key(id) {
            return Err(RunError::Busy);
        }
        let signal = Arc::<Signal>::default();
        entries.insert(
            id.clone(),
            Entry {
                signal: signal.clone(),
                waiters: Vec::new(),
            },
        );
        Ok(Busy {
            runs: self,
            id: id.clone(),
            signal,
        })
    }

    /// Raises the signal of `id`, and returns a receiver that ends when its take has
    /// ended. `None` when the run is not driven here.
    pub(crate) fn suspend(&self, id: &RunId) -> Option<oneshot::Receiver<()>> {
        let mut entries = self.lock();
        let entry = entries.get_mut(id)?;
        entry.signal.raise();
        let (sender, receiver) = oneshot::channel();
        entry.waiters.push(sender);
        Some(receiver)
    }

    fn lock(&self) -> MutexGuard<'_, BTreeMap<RunId, Entry>> {
        self.entries.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// A run in the busy set, until dropped. A take holds it longer than anything else, so
/// a waiting `suspend` returns after the take released its lease.
pub(crate) struct Busy<'a> {
    runs: &'a Runs,
    id: RunId,
    pub(crate) signal: Arc<Signal>,
}

impl Drop for Busy<'_> {
    fn drop(&mut self) {
        self.runs.lock().remove(&self.id);
    }
}
