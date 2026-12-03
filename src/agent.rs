//! [`DurableAgent`]: a Rig agent whose runs are recorded in an event log before each step
//! takes effect (design note, sections 2.5, 6 and 11).

use std::collections::BTreeSet;
use std::fmt;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::Poll;

use futures::channel::mpsc::{self, UnboundedSender};
use futures::{Stream, StreamExt};
use rig_agent::Agent;
use rig_agent::run::{AgentRun, PromptResponse, RunSpec};
use rig_core::completion::Message;
use rig_core::effect::{EffectFamily, HandlerKey};
use rig_core::streaming::{Item, StreamEvent};
use rig_core::tool::ToolContext;
use rig_core::wasm_compat::WasmCompatSend;

use crate::clock::{Clock, SystemClock};
use crate::driver::{CommitError, Log, Take, Writer};
use crate::error::{BuildError, RunError};
use crate::event::{Event, RunOptions, RunStarted, Versions};
use crate::id::{RunId, Seq};
use crate::storage::{Acquired, Lease, Storage};

/// How a [`DurableAgent`] takes leases and what it records in each new run.
#[derive(Clone)]
pub struct DurableOptions {
    /// The lease owner id. `None`: a fresh random id for each [`DurableAgent`] value,
    /// which then always reclaims its own leases (design note, section 11).
    pub owner: Option<String>,
    /// With a stable `owner` only: take a lease this owner already holds at once, as
    /// after a crash. Set it only when a lock ensures that no other process uses the
    /// storage under the same owner id.
    pub reclaim_own_leases: bool,
    /// How long a lease lasts before a waiting worker may take the run over.
    pub lease_ttl_ms: u64,
    /// The time and timers.
    pub clock: Arc<dyn Clock>,
    /// Copied into each new run's `RunStarted`. A run keeps the options it started
    /// with.
    pub run: RunOptions,
}

impl Default for DurableOptions {
    /// A fresh owner id, leases of 30 s, the [`SystemClock`] and the default
    /// [`RunOptions`].
    fn default() -> Self {
        Self {
            owner: None,
            reclaim_own_leases: false,
            lease_ttl_ms: 30_000,
            clock: Arc::new(SystemClock),
            run: RunOptions::default(),
        }
    }
}

impl fmt::Debug for DurableOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DurableOptions")
            .field("owner", &self.owner)
            .field("reclaim_own_leases", &self.reclaim_own_leases)
            .field("lease_ttl_ms", &self.lease_ttl_ms)
            .field("run", &self.run)
            .finish_non_exhaustive()
    }
}

/// What a run starts from.
#[derive(Clone, Debug)]
pub struct RunInput {
    /// The prompt.
    pub prompt: Message,
    /// The history before the prompt. Rig's conversation memory is not read: the
    /// caller passes the history.
    pub history: Vec<Message>,
}

impl RunInput {
    /// A run of `prompt` with no history.
    pub fn new(prompt: impl Into<Message>) -> Self {
        Self {
            prompt: prompt.into(),
            history: Vec::new(),
        }
    }

    /// The same input with `history` before the prompt.
    #[must_use]
    pub fn with_history(mut self, history: impl IntoIterator<Item = Message>) -> Self {
        self.history = history.into_iter().collect();
        self
    }
}

/// One item of [`DurableAgent::stream`].
#[derive(Clone, Debug)]
#[non_exhaustive]
pub enum Progress {
    /// The steps replayed from the log, up to and including `through`. First, unless
    /// the run is refused before it is opened; [`Seq::ZERO`] for a new run.
    Replayed {
        /// The last event read from the log.
        through: Seq,
    },
    /// An item of a model's streamed reply, not recorded, forwarded as Rig's streaming
    /// driver forwards it (the items of a call to a tool the turn does not allow are
    /// held until the call's end settles it). It comes between a `ModelCallStarted` and
    /// its `ModelCallFinished`. When that outcome is `Failed`, the attempt's items are
    /// void: the call is tried again or the run ends, and a consumer discards what it
    /// showed for them.
    Provisional(Item<StreamEvent>),
    /// An event, after its append returned. The event is the one decoded from what was
    /// stored.
    Committed {
        /// The event's seq.
        seq: Seq,
        /// The event, boxed: an event is large and most items are small.
        event: Box<Event>,
    },
    /// The run's answer: last, once `RunFinished` is durable.
    Done(PromptResponse),
}

/// A Rig agent whose runs are durable: each prompt, model call and tool call is appended
/// to the run's event log in `S` before it takes effect, and each outcome before it is
/// used.
///
/// The agent may have no `AgentHook`s and no dynamic context ([`DurableAgent::new`]
/// refuses them), and its conversation memory is ignored: pass the history in
/// [`RunInput`]. Each value draws its own lease owner id unless
/// [`DurableOptions::owner`] gives one, and keeps its own set of the runs it drives, so
/// two values over one storage behave as two workers.
pub struct DurableAgent<S> {
    agent: Agent,
    storage: S,
    options: DurableOptions,
    owner: String,
    reclaim: bool,
    busy: Mutex<BTreeSet<RunId>>,
}

impl<S> fmt::Debug for DurableAgent<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DurableAgent")
            .field("owner", &self.owner)
            .field("options", &self.options)
            .finish_non_exhaustive()
    }
}

impl<S: Storage> DurableAgent<S> {
    /// Wraps `agent`, refusing one that has hooks or dynamic context (design note,
    /// section 2.4). The agent's conversation memory, if any, is ignored.
    pub fn new(agent: Agent, storage: S, options: DurableOptions) -> Result<Self, BuildError> {
        // Dynamic context first: it also installs a hook.
        let retrieval = agent.tool_server_handle().retrieval_keys();
        let dynamic: Vec<HandlerKey> = agent
            .required_row()
            .iter()
            .filter(|(key, family)| **family == EffectFamily::Retrieve && !retrieval.contains(key))
            .map(|(key, _)| key.clone())
            .collect();
        if !dynamic.is_empty() {
            return Err(BuildError::DynamicContext(dynamic));
        }
        // `program_names` is the hooks' names, then every handler's layers.
        let mut names = agent.program_names();
        let layers: usize = agent
            .handlers()
            .descriptors()
            .iter()
            .map(|descriptor| descriptor.layers.len())
            .sum();
        let hooks = names.len().saturating_sub(layers);
        if hooks > 0 {
            names.truncate(hooks);
            return Err(BuildError::Hooks(names));
        }
        let (owner, reclaim) = match &options.owner {
            Some(owner) => (owner.clone(), options.reclaim_own_leases),
            None => (uuid::Uuid::new_v4().to_string(), true),
        };
        Ok(Self {
            agent,
            storage,
            options,
            owner,
            reclaim,
            busy: Mutex::new(BTreeSet::new()),
        })
    }

    /// Starts run `id` and drives it to its end. The run's model calls are not
    /// streamed.
    ///
    /// The prompt, history, the agent's spec, [`DurableOptions::run`] and the model's
    /// label are recorded in `RunStarted`; every later decision of the run reads them
    /// from there. `context` is the tool context every tool call runs with, beside its
    /// [`IdempotencyKey`](crate::IdempotencyKey); it is never recorded.
    ///
    /// An id whose log has any event is refused with [`RunError::RunIdReused`], without
    /// taking its lease. (Resuming such a run comes with D-06.)
    pub async fn start(
        &self,
        id: RunId,
        input: RunInput,
        context: ToolContext,
    ) -> Result<PromptResponse, RunError> {
        self.drive_new(id, input, context, self.agent.run_spec(), None)
            .await
    }

    /// [`start`](Self::start) with the model calls streamed: the items of each reply as
    /// they arrive, and each event as it is committed. The stream ends with
    /// [`Progress::Done`] or with the error `start` would return. Dropping it drops the
    /// run at that point, as a crash would.
    pub fn stream(
        &self,
        id: RunId,
        input: RunInput,
        context: ToolContext,
    ) -> impl Stream<Item = Result<Progress, RunError>> + WasmCompatSend + '_ {
        self.stream_new(id, input, context, self.agent.run_spec())
    }

    /// [`stream`](Self::stream) with `spec` recorded as the run's spec, as
    /// [`drive_new`](Self::drive_new).
    pub(crate) fn stream_new(
        &self,
        id: RunId,
        input: RunInput,
        context: ToolContext,
        spec: RunSpec,
    ) -> impl Stream<Item = Result<Progress, RunError>> + WasmCompatSend + '_ {
        let (sender, mut receiver) = mpsc::unbounded();
        let mut drive = Some(Box::pin(self.drive_new(
            id,
            input,
            context,
            spec,
            Some(sender),
        )));
        let mut result = None;
        let mut closed = false;
        let mut done = false;
        futures::stream::poll_fn(move |cx| {
            if done {
                return Poll::Ready(None);
            }
            if let Some(future) = drive.as_mut()
                && let Poll::Ready(outcome) = future.as_mut().poll(cx)
            {
                // The sender went with the future: the receiver ends once drained.
                drive = None;
                result = Some(outcome);
            }
            if !closed {
                match receiver.poll_next_unpin(cx) {
                    Poll::Ready(Some(progress)) => return Poll::Ready(Some(Ok(progress))),
                    Poll::Ready(None) => closed = true,
                    Poll::Pending => return Poll::Pending,
                }
            }
            match result.take() {
                Some(outcome) => {
                    done = true;
                    Poll::Ready(Some(outcome.map(Progress::Done)))
                }
                // The run released its lease after its last event; its future wakes
                // this stream when it ends.
                None if drive.is_some() => Poll::Pending,
                None => {
                    done = true;
                    Poll::Ready(None)
                }
            }
        })
    }

    /// Deletes a finished run's events. Refuses a run without `RunFinished`; `Ok` for an
    /// unknown run. The lease row stays, so a deleted id started again goes on with the
    /// next epoch (design note, section 12).
    pub async fn delete(&self, id: &RunId) -> Result<(), RunError> {
        Ok(self.storage.delete(id).await?)
    }

    /// The runs without `RunFinished`.
    pub async fn open_runs(&self) -> Result<Vec<RunId>, RunError> {
        Ok(self.storage.open_runs().await?)
    }

    /// The wrapped agent.
    pub fn agent(&self) -> &Agent {
        &self.agent
    }

    /// The storage.
    pub fn storage(&self) -> &S {
        &self.storage
    }

    /// Starts run `id` with `spec` recorded as its spec. `start` and `stream` pass the
    /// agent's; tests pass specs `AgentBuilder` cannot make.
    pub(crate) async fn drive_new(
        &self,
        id: RunId,
        input: RunInput,
        context: ToolContext,
        spec: RunSpec,
        progress: Option<UnboundedSender<Progress>>,
    ) -> Result<PromptResponse, RunError> {
        let _busy = Busy::enter(&self.busy, &id)?;
        let model = self
            .agent
            .handlers()
            .bind(self.agent.model_key())
            .map_err(|report| RunError::ModelUnavailable(Box::new(report)))?;
        // Look before taking the lease: taking it raises the epoch and would fence a
        // worker driving the run (design note, section 11).
        if !self.storage.load(&id, Seq::ZERO).await?.is_empty() {
            return Err(RunError::RunIdReused);
        }
        let lease = self.acquire(&id).await?;
        let writer = Writer {
            storage: &self.storage,
            clock: &*self.options.clock,
            run: id,
            fence: lease.fence.clone(),
            log: Log::default(),
            progress,
        };
        let result = self.open_new(writer, input, context, spec, model).await;
        // On every return path; a release that fails leaves the lease to expire.
        let _ = self.storage.release(&lease).await;
        result
    }

    /// Records `RunStarted` and drives the run, under the lease `writer` holds.
    async fn open_new(
        &self,
        mut writer: Writer<'_, S>,
        input: RunInput,
        context: ToolContext,
        spec: RunSpec,
        model: rig_agent::handlers::ModelHandle,
    ) -> Result<PromptResponse, RunError> {
        if !self.storage.load(&writer.run, Seq::ZERO).await?.is_empty() {
            return Err(RunError::RunIdReused);
        }
        writer.send(Progress::Replayed { through: Seq::ZERO });
        let started = Event::RunStarted(RunStarted {
            prompt: input.prompt,
            history: input.history,
            spec,
            options: self.options.run.clone(),
            model: model.label(),
            versions: Versions::current(),
        });
        // A run whose first event cannot be recorded is not started: nothing is written.
        if let Err(CommitError::Unrecordable { error, .. } | CommitError::Host(error)) =
            writer.commit(vec![started]).await
        {
            return Err(error);
        }
        let started = writer.log.run_started().cloned().ok_or_else(|| {
            RunError::Internal("the committed `RunStarted` is not in the log".into())
        })?;
        // The machine is built from the run's own record, as on every resume.
        let history = started.history.iter().cloned().map(Arc::new).collect();
        let mut run = AgentRun::from_spec(&started.spec, started.prompt.clone(), Some(history));
        let mut take = Take {
            writer,
            agent: &self.agent,
            model,
            started,
            context,
        };
        let outcome = take.steps(&mut run).await;
        take.finish(&run, outcome).await
    }

    /// Takes the run's lease, waiting on the clock while another owner holds it.
    async fn acquire(&self, id: &RunId) -> Result<Lease, RunError> {
        loop {
            let now = self.options.clock.now_ms();
            match self
                .storage
                .acquire(
                    id,
                    &self.owner,
                    self.options.lease_ttl_ms,
                    now,
                    self.reclaim,
                )
                .await?
            {
                Acquired::Taken(lease) => return Ok(lease),
                Acquired::Held { expires_at_ms, .. } => {
                    self.options
                        .clock
                        .sleep(expires_at_ms.saturating_sub(now).max(1))
                        .await;
                }
            }
        }
    }
}

/// A run in the busy set of a [`DurableAgent`], until dropped.
struct Busy<'a> {
    set: &'a Mutex<BTreeSet<RunId>>,
    id: RunId,
}

impl<'a> Busy<'a> {
    fn enter(set: &'a Mutex<BTreeSet<RunId>>, id: &RunId) -> Result<Self, RunError> {
        if !lock(set).insert(id.clone()) {
            return Err(RunError::Busy);
        }
        Ok(Self {
            set,
            id: id.clone(),
        })
    }
}

impl Drop for Busy<'_> {
    fn drop(&mut self) {
        lock(self.set).remove(&self.id);
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

#[cfg(test)]
mod tests;
