//! [`DurableAgent`]: a Rig agent whose runs are recorded in an event log before each step
//! takes effect, and resumed from it (design note, sections 2.5, 6, 11 and 14).

mod fork;
mod runs;

use std::fmt;
use std::future::Future;
use std::sync::Arc;
use std::task::Poll;

use futures::channel::mpsc::{self, UnboundedSender};
use futures::{Stream, StreamExt};
use rig_agent::Agent;
use rig_agent::handlers::ModelHandle;
use rig_agent::run::{AgentRun, PromptResponse, RunSpec};
use rig_core::completion::Message;
use rig_core::effect::{EffectFamily, HandlerKey};
use rig_core::streaming::{Item, StreamEvent};
use rig_core::tool::ToolContext;
use rig_core::wasm_compat::WasmCompatSend;

pub use self::fork::{DroppedCall, Forked};
use self::runs::{Busy, Runs};
use crate::clock::{Clock, SystemClock};
use crate::driver::open::{
    Found, check_formats, classify, close_open, decode, end_unreplayed, pending_restarts,
    restarts_in_a_row,
};
use crate::driver::poll::{cancel, poll_context};
use crate::driver::{
    CommitError, GivenUp, Log, Pollers, Take, Waited, Watch, Writer, append, renewal_interval,
    renewed,
};
use crate::error::{BuildError, RunError, failure};
use crate::event::{Event, FailureKind, RunOptions, RunResumed, RunStarted, Versions, kind};
use crate::id::{RunId, Seq};
use crate::long::LongPoll;
use crate::storage::{Acquired, Lease, Storage, StoredEvent};

/// How a [`DurableAgent`] takes leases and what it records in each new run.
///
/// Built from [`Default`] with the `with_*` setters, so that a field added later is not
/// a breaking change:
///
/// ```
/// use rig_durable::DurableOptions;
///
/// let options = DurableOptions::default()
///     .with_owner("worker-1")
///     .with_lease_ttl_ms(60_000);
/// assert_eq!(options.owner.as_deref(), Some("worker-1"));
/// ```
#[derive(Clone)]
#[non_exhaustive]
pub struct DurableOptions {
    /// The lease owner id. `None`: a fresh random id for each [`DurableAgent`] value,
    /// which then always reclaims its own leases (design note, section 11).
    pub owner: Option<String>,
    /// With a stable `owner` only: take a lease this owner already holds at once, as
    /// after a crash. Set it only when a lock ensures that no other process uses the
    /// storage under the same owner id.
    pub reclaim_own_leases: bool,
    /// How long a lease lasts before a waiting worker may take the run over. A take
    /// renews its lease every third of this while it drives the run, so a step, a
    /// backoff or a suspend grace may last longer; a worker frozen or blocked for more
    /// than two thirds of it may be taken over (design note, section 26).
    pub lease_ttl_ms: u64,
    /// How long a running tool call may go on after [`DurableAgent::suspend`] before it
    /// is dropped. Not recorded: it is the host's policy. The lease is renewed through
    /// it, so it may be longer than `lease_ttl_ms`.
    pub suspend_grace_ms: u64,
    /// A wait between two polls of a submitted tool call longer than this parks the
    /// run: it appends `RunSuspended`, releases the lease and returns
    /// [`RunError::Parked`] (design note, section 31). Not recorded: it is the host's
    /// policy. `u64::MAX` never parks.
    pub park_after_ms: u64,
    /// The takes in a row, crashed, dropped or taken over while a submitted tool call
    /// is pending, that end the run as `RestartLimit` (design note, section 31). A take
    /// after a suspend or a park is not counted. Such takes are not restarts, so a run
    /// can wait for its work through any number of them up to this bound, which stops
    /// a poll that crashes the app every time. Not recorded: it is the host's policy.
    ///
    /// It applies only while such takes have been counted: a run with no submitted
    /// call pending is never ended by it, even at `0`. A takeover by another worker
    /// counts like a crash, so a host with many workers that hand runs over often
    /// should set it above the takeovers it expects during one long call.
    pub pending_restart_limit: u32,
    /// The time and timers.
    pub clock: Arc<dyn Clock>,
    /// Copied into each new run's `RunStarted`. A run keeps the options it started
    /// with.
    pub run: RunOptions,
}

impl Default for DurableOptions {
    /// A fresh owner id, leases of 30 s, a suspend grace of 5 s, parking after 60 s, a
    /// pending restart limit of 100, the [`SystemClock`] and the default
    /// [`RunOptions`].
    fn default() -> Self {
        Self {
            owner: None,
            reclaim_own_leases: false,
            lease_ttl_ms: 30_000,
            suspend_grace_ms: 5_000,
            park_after_ms: 60_000,
            pending_restart_limit: 100,
            clock: Arc::new(SystemClock),
            run: RunOptions::default(),
        }
    }
}

impl DurableOptions {
    /// The same options with `owner` as the lease owner id.
    #[must_use]
    pub fn with_owner(mut self, owner: impl Into<String>) -> Self {
        self.owner = Some(owner.into());
        self
    }

    /// The same options with [`reclaim_own_leases`](Self::reclaim_own_leases) set.
    #[must_use]
    pub fn with_reclaim_own_leases(mut self, reclaim: bool) -> Self {
        self.reclaim_own_leases = reclaim;
        self
    }

    /// The same options with leases of `ms` milliseconds.
    #[must_use]
    pub fn with_lease_ttl_ms(mut self, ms: u64) -> Self {
        self.lease_ttl_ms = ms;
        self
    }

    /// The same options with a suspend grace of `ms` milliseconds.
    #[must_use]
    pub fn with_suspend_grace_ms(mut self, ms: u64) -> Self {
        self.suspend_grace_ms = ms;
        self
    }

    /// The same options parking after a wait of more than `ms` milliseconds between
    /// polls.
    #[must_use]
    pub fn with_park_after_ms(mut self, ms: u64) -> Self {
        self.park_after_ms = ms;
        self
    }

    /// The same options with `limit` takes in a row while a submitted call is pending.
    #[must_use]
    pub fn with_pending_restart_limit(mut self, limit: u32) -> Self {
        self.pending_restart_limit = limit;
        self
    }

    /// The same options with `clock`.
    #[must_use]
    pub fn with_clock(mut self, clock: Arc<dyn Clock>) -> Self {
        self.clock = clock;
        self
    }

    /// The same options with `run` recorded in each new run.
    #[must_use]
    pub fn with_run(mut self, run: RunOptions) -> Self {
        self.run = run;
        self
    }
}

impl fmt::Debug for DurableOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DurableOptions")
            .field("owner", &self.owner)
            .field("reclaim_own_leases", &self.reclaim_own_leases)
            .field("lease_ttl_ms", &self.lease_ttl_ms)
            .field("suspend_grace_ms", &self.suspend_grace_ms)
            .field("park_after_ms", &self.park_after_ms)
            .field("pending_restart_limit", &self.pending_restart_limit)
            .field("run", &self.run)
            .finish_non_exhaustive()
    }
}

/// What a run starts from: [`RunInput::new`], and [`RunInput::with_history`].
#[derive(Clone, Debug)]
#[non_exhaustive]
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
    /// The events already in the log when the take began, up to and including
    /// `through`: read them from the storage to show the run so far. First, unless the
    /// run is refused before it is opened; [`Seq::ZERO`] for a new run. The take's own
    /// events, its `RunResumed` first, follow as [`Progress::Committed`].
    Replayed {
        /// The last event in the log when the take began.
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
    /// A poll of the submitted tool call at `turn` and `index` found its work not done
    /// (design note, section 31). Not recorded.
    Polled {
        /// The call's turn.
        turn: u32,
        /// The call's index.
        index: u32,
        /// What the poller said, for example "waiting for approval".
        status: Option<String>,
    },
    /// The run's answer: last, once `RunFinished` is durable.
    Done(PromptResponse),
}

/// A Rig agent whose runs are durable: each prompt, model call and tool call is appended
/// to the run's event log in `S` before it takes effect, and each outcome before it is
/// used. A run stopped by a crash, a dropped future or [`suspend`](Self::suspend) is
/// continued from its log by [`resume`](Self::resume).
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
    runs: Runs,
    pollers: Pollers,
}

impl<S> fmt::Debug for DurableAgent<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DurableAgent")
            .field("owner", &self.owner)
            .field("options", &self.options)
            .finish_non_exhaustive()
    }
}

/// How a take begins.
pub(crate) enum Begin {
    /// `start` or `stream`: a new run with this input and spec, or the run of the id if
    /// it was started with the same input. Boxed: both are large.
    Start {
        input: Box<RunInput>,
        spec: Box<RunSpec>,
    },
    /// `resume` or `resume_stream`: the run of the id.
    Resume,
}

impl Begin {
    fn input(&self) -> Option<&RunInput> {
        match self {
            Begin::Start { input, .. } => Some(input.as_ref()),
            Begin::Resume => None,
        }
    }
}

/// What the log says before a take.
enum Look {
    /// The run is finished: this is the answer. Boxed: it is large.
    Done(Box<Result<PromptResponse, RunError>>),
    /// No event yet: a new run, with the agent's model.
    New(ModelHandle),
    /// An open run, with its `RunStarted`, and the agent's model, which is the run's.
    Open(ModelHandle, Box<RunStarted>),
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
            runs: Runs::default(),
            pollers: Pollers::new(),
        })
    }

    /// Registers `poller` for the long calls of the tool `name`: a call whose tool
    /// publishes a [`Submitted`](crate::Submitted) handle is then polled until its work
    /// is done, also after a restart, instead of being answered "interrupted" (design
    /// note, section 31). A second poller for one name replaces the first. A name that
    /// no tool has is not refused, since tools can be registered later.
    #[must_use]
    pub fn with_long_poll(
        mut self,
        name: impl Into<String>,
        poller: impl LongPoll + 'static,
    ) -> Self {
        self.pollers.insert(name.into(), Arc::new(poller));
        self
    }

    /// Starts run `id` and drives it to its end. The run's model calls are not
    /// streamed.
    ///
    /// The prompt, history, the agent's spec, [`DurableOptions::run`] and the model's
    /// label are recorded in `RunStarted`; every later decision of the run reads them
    /// from there. `context` is the tool context every tool call runs with, beside its
    /// [`IdempotencyKey`](crate::IdempotencyKey); it is never recorded.
    ///
    /// When the id's log already holds a run started with the same prompt and history,
    /// compared as JSON, that run is resumed as by [`resume`](Self::resume), or its
    /// recorded outcome returned if it finished: a retried `start` finds its run. A run
    /// with another input is refused with [`RunError::RunIdReused`]. The log is read
    /// before the lease is taken, so a refusal or a finished run takes no lease.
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
    /// run at that point, as a crash would. The run, and the renewal of its lease, move
    /// only while the stream is polled: a stream left unpolled for more than two thirds
    /// of `lease_ttl_ms` is a frozen worker, and another worker may take the run over.
    ///
    /// The stream is `Unpin`, so `StreamExt::next` works on it without pinning.
    pub fn stream(
        &self,
        id: RunId,
        input: RunInput,
        context: ToolContext,
    ) -> impl Stream<Item = Result<Progress, RunError>> + WasmCompatSend + Unpin + '_ {
        self.stream_new(id, input, context, self.agent.run_spec())
    }

    /// Continues run `id` from its log and drives it to its end, with its model calls
    /// not streamed (design note, section 6).
    ///
    /// The steps in the log are replayed into Rig's machine without being run again:
    /// recorded answers and results are fed back as they were. Then the run goes on
    /// live. A model call the run stopped during is sent again with its recorded
    /// request. A tool call it stopped during is answered "interrupted, may or may not
    /// have taken effect" and never run again, unless its tool was declared safe to run
    /// again, which then runs again with the same idempotency key (section 7).
    ///
    /// A finished run returns its recorded outcome; its `PromptResponse` reports 0
    /// `output_tool_calls`, which is not recorded. An id with no event is
    /// [`RunError::NotFound`].
    ///
    /// The take is refused, writing nothing, when an event's log format is newer than
    /// this build's ([`RunError::LogTooNew`]) or the agent's model is not the run's
    /// ([`RunError::ModelChanged`]). Otherwise it first appends `RunResumed`. A run
    /// resumed `restart_limit` times in a row with no committed outcome between ends
    /// with [`FailureKind::RestartLimit`](crate::FailureKind::RestartLimit); a resume
    /// after [`suspend`](Self::suspend) is not counted. A log that does not match what
    /// the machine does is [`RunError::Divergence`], or [`RunError::Incompatible`] when
    /// another version wrote it; the run stays open, and the host may abandon it.
    ///
    /// While another worker holds the run's lease, this waits on the clock until the
    /// lease expires or is released; a worker that drives the run renews it, so this
    /// waits while it does. Once taken, the lease is renewed every third of
    /// `lease_ttl_ms` while this drives the run. If another worker takes it over
    /// meanwhile, this stops with [`RunError::LeaseLost`] (design note, section 26).
    pub async fn resume(
        &self,
        id: RunId,
        context: ToolContext,
    ) -> Result<PromptResponse, RunError> {
        self.drive(id, Begin::Resume, context, None).await
    }

    /// [`resume`](Self::resume) with the live model calls streamed, as
    /// [`stream`](Self::stream) streams them. The steps replayed from the log are not
    /// streamed: [`Progress::Replayed`] comes first and names the last event already in
    /// the log. As with `stream`, the lease is renewed only while the stream is polled.
    pub fn resume_stream(
        &self,
        id: RunId,
        context: ToolContext,
    ) -> impl Stream<Item = Result<Progress, RunError>> + WasmCompatSend + Unpin + '_ {
        self.stream_drive(id, Begin::Resume, context)
    }

    /// Stops run `id`, driven by this value, cleanly (design note, section 14), and
    /// returns once its take has ended and released the lease. The take returns
    /// [`RunError::Suspended`]. A resume after a suspend is not counted as a restart.
    ///
    /// The take stops before its next model or tool call. A running model call is
    /// dropped, closed with `ModelCallInterrupted`, and sent again on resume; a backoff
    /// or a wait for the lease ends at once. A running tool call may finish within
    /// [`DurableOptions::suspend_grace_ms`], and its result is recorded; past the grace
    /// it is dropped and nothing more is written, so the stop counts as a crash at that
    /// point. `RunSuspended` is appended last, with the close of a model call in its
    /// transaction. A safe tool call that a resume runs again is not stopped before it
    /// starts: it continues the call that was interrupted. Steps replayed from the log
    /// are never interrupted.
    ///
    /// `Ok(())` and nothing written when this value is not driving the run, also when
    /// its take has not begun yet. A new run suspended before its `RunStarted` writes
    /// nothing. A run that reaches its end first finishes. When the append of
    /// `RunSuspended` fails, the take returns that error and this still returns
    /// `Ok(())`. The take must be polled to stop: if its future is neither polled nor
    /// dropped, this never returns.
    pub async fn suspend(&self, id: &RunId) -> Result<(), RunError> {
        if let Some(ended) = self.runs.suspend(id) {
            // Cancelled when the take's guard drops, which is how it signals its end.
            let _ = ended.await;
        }
        Ok(())
    }

    /// Ends run `id`, which cannot go on, with `RunFinished { Err(Abandoned) }` and
    /// `reason` as its message, after the close of an open call, in one transaction.
    ///
    /// The run is not replayed, so this works on a run refused as
    /// [`RunError::Incompatible`] or [`RunError::Divergence`]; the summary then has no
    /// token counts. An open call whose stored intent does not parse is left without a
    /// close, and `RunFinished` is written alone. It takes the run's lease, waiting
    /// while another worker holds it, and writes no `RunResumed`; a
    /// [`suspend`](Self::suspend) of `id` during that wait ends it, and this returns
    /// [`RunError::Suspended`] and writes nothing. `Ok(())` for a run that has finished,
    /// whatever its outcome, also when it finished while this waited for the lease, so
    /// a retried abandon is harmless; [`RunError::NotFound`] for an id with no event;
    /// [`RunError::Busy`] while this value drives the run (suspend it first);
    /// [`RunError::LogTooNew`] for a log this build cannot read, which is left untouched.
    pub async fn abandon(&self, id: &RunId, reason: impl Into<String>) -> Result<(), RunError> {
        let reason = reason.into();
        let busy = self.runs.enter(id)?;
        let watch = self.watch(&busy);
        let raw = self.storage.load(id, Seq::ZERO).await?;
        if !abandonable(&raw)? {
            return Ok(());
        }
        let lease = self.acquire(id, &watch).await?;
        let result = self
            .renewed(&lease, async {
                // Again under the lease: the run may have finished meanwhile.
                let raw = self.storage.load(id, Seq::ZERO).await?;
                if !abandonable(&raw)? {
                    return Ok(());
                }
                let (close, given_up) = close_open(&raw).unzip();
                end_unreplayed(
                    &self.storage,
                    &*self.options.clock,
                    id,
                    &lease.fence,
                    raw.last().map_or(Seq::ZERO, |event| event.seq),
                    close,
                    failure(FailureKind::Abandoned, reason),
                    None,
                )
                .await?;
                // Only once the close is committed (design note, section 31). `abandon`
                // has no tool context: the poller gets the key and the token alone.
                if let Some(given_up) = given_up.flatten() {
                    self.give_up(&raw, &ToolContext::new(), &lease, &given_up)
                        .await;
                }
                Ok(())
            })
            .await;
        // On every return path; a release that fails leaves the lease to expire.
        let _ = self.storage.release(&lease).await;
        result
    }

    /// Deletes a finished run's events. Refuses a run without `RunFinished`; `Ok` for an
    /// unknown run. The lease row stays, so a deleted id started again goes on with the
    /// next epoch (design note, section 12).
    pub async fn delete(&self, id: &RunId) -> Result<(), RunError> {
        Ok(self.storage.delete(id).await?)
    }

    /// The runs without `RunFinished`, for the host to resume at start-up.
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

    /// [`start`](Self::start) with `spec` recorded as the run's spec, if it is new.
    /// `start` and `stream` pass the agent's; tests pass specs `AgentBuilder` cannot
    /// make.
    pub(crate) async fn drive_new(
        &self,
        id: RunId,
        input: RunInput,
        context: ToolContext,
        spec: RunSpec,
        progress: Option<UnboundedSender<Progress>>,
    ) -> Result<PromptResponse, RunError> {
        let (input, spec) = (Box::new(input), Box::new(spec));
        self.drive(id, Begin::Start { input, spec }, context, progress)
            .await
    }

    /// [`stream`](Self::stream) with `spec` recorded as the run's spec, as
    /// [`drive_new`](Self::drive_new).
    pub(crate) fn stream_new(
        &self,
        id: RunId,
        input: RunInput,
        context: ToolContext,
        spec: RunSpec,
    ) -> impl Stream<Item = Result<Progress, RunError>> + WasmCompatSend + Unpin + '_ {
        let (input, spec) = (Box::new(input), Box::new(spec));
        self.stream_drive(id, Begin::Start { input, spec }, context)
    }

    /// A take as a stream of its progress, ending with [`Progress::Done`] or the error.
    fn stream_drive(
        &self,
        id: RunId,
        begin: Begin,
        context: ToolContext,
    ) -> impl Stream<Item = Result<Progress, RunError>> + WasmCompatSend + Unpin + '_ {
        let (sender, mut receiver) = mpsc::unbounded();
        let mut drive = Some(Box::pin(self.drive(id, begin, context, Some(sender))));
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

    /// One take of run `id`, new or resumed (design note, section 6): the busy set, a
    /// look at the log without the lease, the lease, a second look under it, and the
    /// steps. The lease is renewed beside the whole take and released on every return
    /// path, after the renewal stopped; the busy guard is dropped last.
    async fn drive(
        &self,
        id: RunId,
        begin: Begin,
        context: ToolContext,
        progress: Option<UnboundedSender<Progress>>,
    ) -> Result<PromptResponse, RunError> {
        let busy = self.runs.enter(&id)?;
        let watch = self.watch(&busy);
        // Look before taking the lease: taking it raises the epoch, which would fence a
        // worker driving the run (design note, section 11), and neither a refused nor a
        // finished run needs it.
        let raw = self.storage.load(&id, Seq::ZERO).await?;
        if let Look::Done(result) = self.look(&raw, &begin, progress.as_ref())? {
            return *result;
        }
        let lease = self.acquire(&id, &watch).await?;
        let result = self
            .renewed(&lease, self.take(&lease, begin, context, watch, progress))
            .await;
        // On every return path; a release that fails leaves the lease to expire.
        let _ = self.storage.release(&lease).await;
        drop(busy);
        result
    }

    /// What the log says before a take: a finished run's outcome, which is sent after
    /// [`Progress::Replayed`]; a refusal; or the agent's model to go on with, which
    /// must be the run's.
    fn look(
        &self,
        raw: &[StoredEvent],
        begin: &Begin,
        progress: Option<&UnboundedSender<Progress>>,
    ) -> Result<Look, RunError> {
        match classify(raw, begin.input())? {
            Found::Empty => match begin {
                Begin::Resume => Err(RunError::NotFound),
                Begin::Start { .. } => Ok(Look::New(self.model()?)),
            },
            Found::Finished(outcome) => {
                if let Some(progress) = progress {
                    let through = raw.last().map_or(Seq::ZERO, |event| event.seq);
                    let _ = progress.unbounded_send(Progress::Replayed { through });
                }
                Ok(Look::Done(Box::new((*outcome).map_err(RunError::Failed))))
            }
            Found::Open(started) => {
                let model = self.model()?;
                let current = model.label();
                if current != started.model {
                    return Err(RunError::ModelChanged {
                        recorded: started.model.clone(),
                        current,
                    });
                }
                Ok(Look::Open(model, started))
            }
        }
    }

    /// The agent's model, bound in its handler table.
    fn model(&self) -> Result<ModelHandle, RunError> {
        self.agent
            .handlers()
            .bind(self.agent.model_key())
            .map_err(|report| RunError::ModelUnavailable(Box::new(report)))
    }

    /// The take under its lease: the log read again, then a new run or a resume.
    async fn take(
        &self,
        lease: &Lease,
        begin: Begin,
        context: ToolContext,
        watch: Watch,
        progress: Option<UnboundedSender<Progress>>,
    ) -> Result<PromptResponse, RunError> {
        let raw = self.storage.load(&lease.run, Seq::ZERO).await?;
        let writer = Writer {
            storage: &self.storage,
            clock: &*self.options.clock,
            run: lease.run.clone(),
            fence: lease.fence.clone(),
            log: Log::default(),
            progress,
        };
        match (self.look(&raw, &begin, writer.progress.as_ref())?, begin) {
            (Look::Done(result), _) => *result,
            (Look::New(model), Begin::Start { input, spec }) => {
                self.open_new(writer, *input, *spec, model, context, watch)
                    .await
            }
            (Look::Open(model, started), _) => {
                self.resume_leased(writer, raw, *started, model, context, watch)
                    .await
            }
            (Look::New(_), Begin::Resume) => Err(RunError::NotFound),
        }
    }

    /// Records `RunStarted` and drives the new run, under the lease `writer` holds.
    async fn open_new(
        &self,
        mut writer: Writer<'_, S>,
        input: RunInput,
        spec: RunSpec,
        model: ModelHandle,
        context: ToolContext,
        watch: Watch,
    ) -> Result<PromptResponse, RunError> {
        writer.send(Progress::Replayed { through: Seq::ZERO });
        // Suspended before it began: the run is not started.
        if watch.suspending() {
            return Err(RunError::Suspended);
        }
        let started = Event::RunStarted(RunStarted {
            prompt: input.prompt,
            history: input.history,
            spec,
            options: self.options.run.clone(),
            model: model.label(),
            versions: Versions::current(),
            start: uuid::Uuid::new_v4().simple().to_string(),
            fork: None,
        });
        // A run whose first event cannot be recorded is not started: nothing is written.
        writer
            .commit(vec![started])
            .await
            .map_err(CommitError::into_error)?;
        let started = writer.log.run_started().cloned().ok_or_else(|| {
            RunError::Internal("the committed `RunStarted` is not in the log".into())
        })?;
        self.steps(writer, started, model, context, watch).await
    }

    /// Resumes an open run under the lease (design note, section 6). The format and
    /// model checks are done; nothing is written before `RunResumed`.
    async fn resume_leased(
        &self,
        mut writer: Writer<'_, S>,
        raw: Vec<StoredEvent>,
        started: RunStarted,
        model: ModelHandle,
        context: ToolContext,
        watch: Watch,
    ) -> Result<PromptResponse, RunError> {
        let through = raw.last().map_or(Seq::ZERO, |event| event.seq);
        writer.send(Progress::Replayed { through });
        if watch.suspending() {
            return Err(RunError::Suspended);
        }
        let resumed = append(
            writer.storage,
            writer.clock,
            &writer.run,
            &writer.fence,
            through,
            vec![Event::RunResumed(RunResumed {
                owner: writer.fence.owner.clone(),
                epoch: writer.fence.epoch,
            })],
            writer.progress.as_ref(),
        )
        .await
        .map_err(CommitError::into_error)?;
        // Counted from the stored kinds, before anything else is decoded, so that a
        // crash while decoding counts too. The run then ends without a replay, which
        // also ends a log that would not decode or replay.
        let kinds = raw
            .iter()
            .map(|event| event.kind.as_str())
            .chain([kind::RUN_RESUMED]);
        let restarts = restarts_in_a_row(kinds.clone());
        let pending = pending_restarts(kinds);
        let ended = if restarts >= started.options.restart_limit {
            Some(failure(
                FailureKind::RestartLimit,
                format!("the run was resumed {restarts} times in a row without progress"),
            ))
        } else if pending > 0 && pending >= self.options.pending_restart_limit {
            Some(failure(
                FailureKind::RestartLimit,
                format!(
                    "the run was resumed {pending} times in a row while it waited for \
                     submitted work"
                ),
            ))
        } else {
            None
        };
        if let Some(failure) = ended {
            let after = resumed.last().map_or(through, |(seq, _)| *seq);
            let (close, given_up) = close_open(&raw).unzip();
            end_unreplayed(
                writer.storage,
                writer.clock,
                &writer.run,
                &writer.fence,
                after,
                close,
                failure.clone(),
                writer.progress.as_ref(),
            )
            .await?;
            if let Some(given_up) = given_up.flatten() {
                let lease = Lease {
                    run: writer.run.clone(),
                    fence: writer.fence.clone(),
                    expires_at_ms: 0,
                };
                self.give_up(&raw, &context, &lease, &given_up).await;
            }
            return Err(RunError::Failed(failure));
        }
        let versions = Some(started.versions.clone());
        let mut events = decode(&raw).map_err(|error| error.written_by(versions.as_ref()))?;
        events.extend(resumed);
        writer.log = Log::replay(events).map_err(|error| error.written_by(versions.as_ref()))?;
        self.steps(writer, started, model, context, watch)
            .await
            .map_err(|error| error.written_by(versions.as_ref()))
    }

    /// Builds the machine from the run's own `RunStarted`, as on every take, and runs
    /// the steps to the run's end.
    async fn steps(
        &self,
        writer: Writer<'_, S>,
        started: RunStarted,
        model: ModelHandle,
        context: ToolContext,
        watch: Watch,
    ) -> Result<PromptResponse, RunError> {
        let history = started.history.iter().cloned().map(Arc::new).collect();
        let mut run = AgentRun::from_spec(&started.spec, started.prompt.clone(), Some(history));
        let mut take = Take {
            writer,
            agent: &self.agent,
            model,
            started,
            context,
            watch,
            fork_at: None,
            pollers: &self.pollers,
            park_after_ms: self.options.park_after_ms,
        };
        let outcome = take.steps(&mut run).await;
        take.finish(&run, outcome).await
    }

    /// What a take of a run held by `busy` watches.
    fn watch(&self, busy: &Busy<'_>) -> Watch {
        Watch {
            signal: busy.signal.clone(),
            clock: self.options.clock.clone(),
            grace_ms: self.options.suspend_grace_ms,
        }
    }

    /// Runs `work` under `lease`, renewing it beside `work` (design note, section 26).
    async fn renewed<T>(
        &self,
        lease: &Lease,
        work: impl Future<Output = Result<T, RunError>>,
    ) -> Result<T, RunError> {
        renewed(
            &self.storage,
            &*self.options.clock,
            lease,
            self.options.lease_ttl_ms,
            work,
        )
        .await
    }

    /// Takes the run's lease, waiting on the clock while another owner holds it, and
    /// asking again at least every third of the TTL. A `suspend` ends the wait.
    async fn acquire(&self, id: &RunId, watch: &Watch) -> Result<Lease, RunError> {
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
                    // Not past the expiry, and not so long that a release goes unseen
                    // for a whole TTL.
                    let wait = expires_at_ms
                        .saturating_sub(now)
                        .min(renewal_interval(self.options.lease_ttl_ms))
                        .max(1);
                    let wait = self.options.clock.sleep(wait);
                    if let Waited::Suspended = watch.run(wait, false).await {
                        return Err(RunError::Suspended);
                    }
                }
            }
        }
    }
}

impl<S: Storage> DurableAgent<S> {
    /// Cancels the work of a submitted call that a run ended without a replay gave
    /// up, once the close is committed: at the restart limit or by `abandon`. The
    /// run's start id is read from its `RunStarted` row; without it, or without a
    /// poller for the call, nothing is cancelled.
    async fn give_up(
        &self,
        raw: &[StoredEvent],
        context: &ToolContext,
        lease: &Lease,
        given_up: &GivenUp,
    ) {
        let Some(poller) = self.pollers.get(&given_up.name) else {
            return;
        };
        let start = raw
            .first()
            .and_then(|row| serde_json::from_str::<serde_json::Value>(&row.body).ok())
            .and_then(|body| body.get("start")?.as_str().map(str::to_owned));
        let Some(start) = start else {
            return;
        };
        let Ok(context) = poll_context(
            context,
            &lease.run,
            &start,
            given_up.turn,
            given_up.index,
            lease.fence.epoch,
        ) else {
            return;
        };
        cancel(
            poller.as_ref(),
            &given_up.handle,
            &context,
            &*self.options.clock,
            self.options.suspend_grace_ms,
        )
        .await;
    }
}

/// Whether `abandon` has a run to end: `NotFound` for no event, `LogTooNew` for a log
/// this build cannot read, `false` for a finished run.
fn abandonable(raw: &[StoredEvent]) -> Result<bool, RunError> {
    let Some(last) = raw.last() else {
        return Err(RunError::NotFound);
    };
    check_formats(raw)?;
    Ok(last.kind != kind::RUN_FINISHED)
}

#[cfg(test)]
mod tests;
