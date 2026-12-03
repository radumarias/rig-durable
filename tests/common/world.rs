//! The world of the kill tests (design note, section 15).
//!
//! A run is driven by processes over one shared [`MemoryStorage`]. A process is a
//! [`DurableAgent`] value over a [`Node`], a handle on the storage that yields before
//! each call and after each append, so that a take can be dropped or suspended there,
//! and that is dead from its first injected fault on, as a crashed process is. The model
//! is a [`Responder`], which answers from the request alone: every process and every
//! take gets the same answer to the same request. A take is polled by hand, so it can be
//! dropped or suspended after any poll, and two processes' takes can be polled in turn
//! ([`Process::begin`]).
//!
//! [`World::check`] is the oracle: a run that ended is compared with an unbroken run,
//! or, when a call to a tool not safe to repeat was cut off, with an unbroken run in
//! which the model was told so ([`References`]).
//!
//! Every storage call that reaches the storage and every tool's effect is written, in
//! the order they happen, to the world's [`Journal`], with the process that made it, so
//! that a test with two workers can tell who did what, and when.
//!
//! A world made by [`World::ticking`] runs on a [`TickClock`], which moves only when the
//! test moves it, for the duels of two workers in `common::duel` (design note,
//! section 26).

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

use futures::future::LocalBoxFuture;
use futures::task::noop_waker;
use futures::{FutureExt, StreamExt};
use rig_agent::AgentBuilder;
use rig_agent::run::PromptResponse;
use rig_agent::test_utils::{
    MockCompletionModel, MockError, MockFrame, MockScript, MockStreamEvent, MockTurn,
};
use rig_core::ProviderResponseError;
use rig_core::completion::{CompletionRequest, Message};
use rig_core::driver::{Exchange, Model, Opening, Transport};
use rig_core::message::UserContent;
use rig_core::tool::{Tool, ToolContext, ToolOutput, ToolResult};
use rig_core::wasm_compat::WasmBoxedFuture;
use rig_core::wire::Mode as WireMode;
use rig_durable::{
    Acquired, AppendFault, Clock, DurableAgent, DurableOptions, Event, FailureKind, Fence,
    InjectedFault, Lease, MemoryStorage, NewEvent, Progress, RunError, RunId, RunInput, RunOptions,
    Seq, Storage, StorageError, StoredEvent,
};
use rig_durable::{FencingToken, IdempotencyKey, LongPoll, Polled, RetryPolicy, Submitted};
use serde_json::{Value, json};

use super::{
    ANSWER, AppendToNote, PROMPT, Probe, SearchNotes, Witness, Worker, YieldNow, append_args, call,
    search_args,
};

/// The answer of a model told that `append_to_note` may not have taken effect.
pub const NOT_CONFIRMED: &str = "I could not confirm that the link was added to Trip plan.";

/// The run a [`World::forked`] forks.
pub const SOURCE: &str = "source";

/// The text of the answer to a call that was cut off (design note, section 7).
const MAY_OR_MAY_NOT: &str = "may or may not have taken effect";

/// The calls a [`Responder`] makes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Shape {
    /// Section 8: both calls in the first reply, the answer in the second.
    Section8,
    /// One call a turn: `search_notes`, then `append_to_note`, then the answer.
    ThreeTurns,
}

/// A model that answers from the request alone: the calls of its [`Shape`] by the
/// number of tool results in the request, then [`ANSWER`], or [`NOT_CONFIRMED`] when a
/// result says a call may not have taken effect. A flaky one fails the first send of
/// each distinct request with a retryable error. Clones share what was sent.
#[derive(Clone)]
pub struct Responder {
    shape: Shape,
    flaky: bool,
    sent: Arc<Mutex<Sent>>,
    /// How long a reply takes to open, on this clock.
    delay: Option<(Arc<dyn Clock>, u64)>,
}

#[derive(Default)]
struct Sent {
    requests: Vec<Value>,
    failed: BTreeSet<String>,
}

impl Responder {
    /// A model shaped `shape`, flaky or not, that has sent nothing yet.
    pub fn new(shape: Shape, flaky: bool) -> Self {
        Self {
            shape,
            flaky,
            sent: Arc::default(),
            delay: None,
        }
    }

    /// Every request sent so far, as JSON, in order.
    pub fn requests(&self) -> Vec<Value> {
        self.sent.lock().unwrap().requests.clone()
    }

    /// The scripted model of one reply to `request`.
    fn reply(&self, request: &CompletionRequest, mode: WireMode) -> MockCompletionModel {
        let value = serde_json::to_value(request).unwrap();
        let text = value.to_string();
        let fail = {
            let mut sent = self.sent.lock().unwrap();
            sent.requests.push(value);
            self.flaky && sent.failed.insert(text.clone())
        };
        let streamed = matches!(mode, WireMode::Streaming);
        if fail {
            let status = http::StatusCode::SERVICE_UNAVAILABLE;
            return if streamed {
                MockCompletionModel::from_stream_turns([vec![
                    MockStreamEvent::text("Let me"),
                    MockStreamEvent::Error(MockError::ProviderResponse(
                        ProviderResponseError::new(status, "overloaded"),
                    )),
                ]])
            } else {
                MockCompletionModel::from_turns([MockTurn::provider_response_error(
                    status,
                    "overloaded",
                    "req-1",
                )])
            };
        }
        let results: usize = request
            .chat_history
            .iter()
            .map(|message| match &**message {
                Message::User { content } => content
                    .iter()
                    .filter(|content| matches!(content, UserContent::ToolResult(_)))
                    .count(),
                _ => 0,
            })
            .sum();
        let calls = match (self.shape, results) {
            (Shape::Section8, 0) => vec![
                ("call-1", "search_notes", search_args()),
                ("call-2", "append_to_note", append_args()),
            ],
            (Shape::ThreeTurns, 0) => vec![("call-1", "search_notes", search_args())],
            (Shape::ThreeTurns, 1) => vec![("call-2", "append_to_note", append_args())],
            _ => Vec::new(),
        };
        let answer = if text.contains(MAY_OR_MAY_NOT) {
            NOT_CONFIRMED
        } else {
            ANSWER
        };
        match (streamed, calls.is_empty()) {
            (false, false) => MockCompletionModel::from_turns([MockTurn::from_contents(
                calls
                    .into_iter()
                    .map(|(id, name, args)| call(id, name, args)),
            )]),
            (false, true) => MockCompletionModel::from_turns([MockTurn::text(answer)]),
            (true, false) => MockCompletionModel::from_stream_turns([calls
                .into_iter()
                .map(|(id, name, args)| MockStreamEvent::tool_call(id, name, args))
                .chain([MockStreamEvent::final_response_with_default_usage()])
                .collect::<Vec<_>>()]),
            (true, true) => {
                let (first, rest) = answer.split_at(answer.len() / 2);
                MockCompletionModel::from_stream_turns([vec![
                    MockStreamEvent::text(first),
                    MockStreamEvent::text(rest),
                    MockStreamEvent::final_response_with_default_usage(),
                ]])
            }
        }
    }
}

impl Transport<MockScript> for Responder {
    /// The reply opens after a yield, and each of its frames comes after one: a take
    /// can be dropped or suspended while the model call runs.
    fn send(&self, request: CompletionRequest, exchange: Exchange) -> Opening<MockFrame> {
        let opening = self
            .reply(&request, exchange.mode)
            .transport
            .send(request, exchange);
        let delay = self.delay.as_ref().map(|(clock, ms)| clock.sleep(*ms));
        Opening::new(async move {
            YieldNow::default().await;
            if let Some(delay) = delay {
                delay.await;
            }
            let opened = opening.await?;
            Ok(opened.map_frames(|frames| {
                frames.then(|frame| async move {
                    YieldNow::default().await;
                    frame
                })
            }))
        })
    }
}

/// A clock that moves only when slept on: a sleep yields once, then moves it on.
#[derive(Clone, Debug, Default)]
pub struct KillClock {
    now: Arc<AtomicU64>,
}

impl KillClock {
    /// A clock that reads `ms` until slept on.
    pub fn at(ms: u64) -> Self {
        Self {
            now: Arc::new(AtomicU64::new(ms)),
        }
    }
}

impl Clock for KillClock {
    fn now_ms(&self) -> u64 {
        self.now.load(Ordering::SeqCst)
    }

    fn sleep(&self, ms: u64) -> WasmBoxedFuture<'static, ()> {
        let now = self.now.clone();
        Box::pin(async move {
            YieldNow::default().await;
            now.fetch_add(ms, Ordering::SeqCst);
        })
    }
}

/// A clock that moves only when the test moves it, one tick at a time: a sleep ends at
/// the first poll once the time has reached its end. Clones share the time; a clock
/// made by [`ahead_by`](Self::ahead_by) reads it later by a fixed amount, as the clock
/// of another machine might.
#[derive(Clone, Debug)]
pub struct TickClock {
    now: Arc<AtomicU64>,
    ahead: u64,
}

impl Default for TickClock {
    fn default() -> Self {
        Self {
            now: Arc::new(AtomicU64::new(1_000)),
            ahead: 0,
        }
    }
}

impl TickClock {
    /// Moves the shared time on by one.
    pub fn tick(&self) {
        self.now.fetch_add(1, Ordering::SeqCst);
    }

    /// The shared time, without this clock's lead.
    pub fn shared(&self) -> u64 {
        self.now.load(Ordering::SeqCst)
    }

    /// A clock on the same time that reads `ms` later.
    pub fn ahead_by(&self, ms: u64) -> Self {
        Self {
            now: self.now.clone(),
            ahead: self.ahead + ms,
        }
    }
}

impl Clock for TickClock {
    fn now_ms(&self) -> u64 {
        self.shared() + self.ahead
    }

    fn sleep(&self, ms: u64) -> WasmBoxedFuture<'static, ()> {
        let (now, end) = (self.now.clone(), self.shared() + ms);
        Box::pin(futures::future::poll_fn(move |_| {
            if now.load(Ordering::SeqCst) >= end {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        }))
    }
}

/// What the storage answered an append.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Answered {
    /// Committed.
    Accepted,
    /// Refused: the lease row holds another fence.
    Fenced,
    /// Refused or failed otherwise.
    Failed(String),
}

/// One storage call or tool effect, as the journal holds it.
#[derive(Clone, Debug)]
pub enum Did {
    /// `acquire`, with the `now` the caller passed and the answer.
    Acquire {
        owner: String,
        now: u64,
        reclaim: bool,
        answer: Acquired,
    },
    /// `renew` of the lease with `fence`, with the `now` passed: the new expiry, or
    /// `None` when another fence holds the row.
    Renew {
        fence: Fence,
        now: u64,
        answer: Option<u64>,
    },
    /// `release` of `fence`.
    Release { fence: Fence },
    /// `append` under `fence`, with its events.
    Append {
        fence: Fence,
        events: Vec<Event>,
        answer: Answered,
    },
    /// A tool's effect, with its key and its fencing token.
    Ran {
        tool: &'static str,
        key: Option<IdempotencyKey>,
        token: Option<FencingToken>,
    },
    /// A poll of a long tool's work, with the poll's key and token, and whether it
    /// found the work done.
    Polled {
        tool: &'static str,
        key: Option<IdempotencyKey>,
        token: Option<FencingToken>,
        done: bool,
    },
    /// A `cancel` of a long tool's work, with its key and token.
    Cancelled {
        tool: &'static str,
        key: Option<IdempotencyKey>,
        token: Option<FencingToken>,
    },
}

/// One entry of the journal: what was done, by which process.
#[derive(Clone, Debug)]
pub struct Record {
    /// The process, by [`Process::index`]; `None` for a tool run whose host did not
    /// say.
    pub process: Option<usize>,
    /// What it did.
    pub did: Did,
}

/// Every storage call that reached the storage and every tool effect, in the order they
/// happened. The storage does each call in one poll, and the journal is written in that
/// poll, so its order is the order the storage saw. Clones share it.
#[derive(Clone, Debug, Default)]
pub struct Journal(Arc<Mutex<Vec<Record>>>);

impl Journal {
    fn push(&self, process: Option<usize>, did: Did) {
        self.0.lock().unwrap().push(Record { process, did });
    }

    /// Everything so far.
    pub fn records(&self) -> Vec<Record> {
        self.0.lock().unwrap().clone()
    }
}

impl Witness for Journal {
    fn ran(
        &self,
        process: Option<usize>,
        tool: &'static str,
        key: Option<IdempotencyKey>,
        token: Option<FencingToken>,
    ) {
        self.push(process, Did::Ran { tool, key, token });
    }
}

/// How a long world's tools submit their work, and how its poller answers (design
/// note, section 31).
#[derive(Clone, Copy, Debug)]
pub struct LongSpec {
    /// The polls of a handle answered `Pending` before its work is done.
    pub pending: u32,
    /// The wait a `Pending` asks for.
    pub retry_after_ms: u64,
    /// A submit's deadline, after the time of the submit.
    pub deadline_after_ms: u64,
    /// Whether the processes register the poller.
    pub poller: bool,
    /// What the tools publish.
    pub publish: Publish,
}

/// What a long world's tools publish beside their result.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Publish {
    /// A [`Submitted`] handle, with a result that is not failed.
    Submitted,
    /// A [`Submitted`] handle, and the tool fails.
    Failed,
    /// A value under [`Submitted`]'s key that does not decode as one.
    Undecodable,
}

/// A value under [`Submitted`]'s key that is not one.
#[derive(serde::Serialize, serde::Deserialize)]
struct NotSubmitted(String);

impl rig_core::tool::ContextValue for NotSubmitted {
    const KEY: &'static str = <Submitted as rig_core::tool::ContextValue>::KEY;
}

impl LongSpec {
    /// Work done at the poll after `pending` pending ones, which ask for `retry_after_ms`;
    /// a deadline far away; the poller registered.
    pub fn new(pending: u32, retry_after_ms: u64) -> Self {
        Self {
            pending,
            retry_after_ms,
            deadline_after_ms: 1 << 50,
            poller: true,
            publish: Publish::Submitted,
        }
    }
}

/// The server long tools submit their work to: one work per handle, the handle being
/// the call's idempotency key, so a second submit under one key finds the same work.
/// Clones share it.
#[derive(Clone, Default)]
pub struct Server(Arc<Mutex<ServerState>>);

#[derive(Default)]
struct ServerState {
    polls: BTreeMap<String, u32>,
    cancelled: Vec<String>,
}

impl Server {
    /// The polls of every handle so far.
    pub fn polls(&self) -> u32 {
        self.0.lock().unwrap().polls.values().sum()
    }

    /// The handles cancelled so far, in order.
    pub fn cancelled(&self) -> Vec<String> {
        self.0.lock().unwrap().cancelled.clone()
    }

    fn poll(&self, handle: &str) -> u32 {
        let mut state = self.0.lock().unwrap();
        let polls = state.polls.entry(handle.to_owned()).or_default();
        *polls += 1;
        *polls
    }
}

/// A world's tool `T` made long: it takes its effect as `T` does, then publishes a
/// [`Submitted`] handle, its idempotency key, with a deadline on the world's clock.
#[derive(Clone)]
pub struct LongTool<T> {
    /// The tool.
    pub inner: T,
    /// The world's clock.
    pub clock: Arc<dyn Clock>,
    /// How the world's long tools behave.
    pub spec: LongSpec,
}

impl<T: Tool<Error = rig_core::tool::ToolExecutionError>> Tool for LongTool<T> {
    const NAME: &'static str = T::NAME;
    type Args = T::Args;
    type Output = String;
    type Error = T::Error;

    fn description(&self) -> String {
        self.inner.description()
    }

    fn parameters(&self) -> Value {
        self.inner.parameters()
    }

    fn annotations(&self) -> rig_core::completion::ToolAnnotations {
        self.inner.annotations()
    }

    async fn call(&self, context: &mut ToolContext, args: T::Args) -> Result<String, T::Error> {
        self.inner.call(context, args).await?;
        let key = context.get::<IdempotencyKey>().unwrap().unwrap();
        let deadline = self
            .clock
            .now_ms()
            .saturating_add(self.spec.deadline_after_ms);
        let handle = json!(key.to_string());
        match self.spec.publish {
            Publish::Submitted => {
                context
                    .insert_result(Submitted::new(handle, deadline))
                    .unwrap();
                Ok("submitted".into())
            }
            Publish::Failed => {
                context
                    .insert_result(Submitted::new(handle, deadline))
                    .unwrap();
                Err(rig_core::tool::ToolExecutionError::provider(
                    "the work was started and then refused",
                ))
            }
            Publish::Undecodable => {
                context.insert_result(NotSubmitted("no".into())).unwrap();
                Ok("submitted".into())
            }
        }
    }
}

/// The poller of a long world's tool `tool`, over the world's server.
pub struct WorldPoller {
    tool: &'static str,
    server: Server,
    journal: Journal,
    spec: LongSpec,
}

/// What a poll or a cancel's context says: its process, key and token.
fn seen_in(context: &ToolContext) -> (Option<usize>, Option<IdempotencyKey>, Option<FencingToken>) {
    (
        context.get::<Worker>().unwrap().map(|worker| worker.0),
        context.get::<IdempotencyKey>().unwrap(),
        context.get::<FencingToken>().unwrap(),
    )
}

/// The result a long world's work ends with.
pub fn done_result(tool: &str) -> ToolResult {
    ToolResult::success(ToolOutput::text(format!("{tool} is done")))
}

impl LongPoll for WorldPoller {
    fn poll<'a>(
        &'a self,
        handle: &'a Value,
        context: &'a ToolContext,
    ) -> WasmBoxedFuture<'a, Polled> {
        Box::pin(async move {
            YieldNow::default().await;
            let polls = self.server.poll(handle.as_str().unwrap());
            let done = polls > self.spec.pending;
            let (process, key, token) = seen_in(context);
            self.journal.push(
                process,
                Did::Polled {
                    tool: self.tool,
                    key,
                    token,
                    done,
                },
            );
            if done {
                Polled::Done(done_result(self.tool))
            } else {
                Polled::Pending {
                    retry_after_ms: self.spec.retry_after_ms,
                    status: Some(format!("poll {polls}")),
                }
            }
        })
    }

    fn cancel<'a>(
        &'a self,
        handle: &'a Value,
        context: &'a ToolContext,
    ) -> WasmBoxedFuture<'a, ()> {
        Box::pin(async move {
            let (process, key, token) = seen_in(context);
            self.journal.push(
                process,
                Did::Cancelled {
                    tool: self.tool,
                    key,
                    token,
                },
            );
            let handle = handle.as_str().unwrap_or_default().to_owned();
            self.server.0.lock().unwrap().cancelled.push(handle);
        })
    }
}

/// One process's handle on the shared storage. It yields before each call and after
/// each append, and is dead from its first injected fault on: every later call fails,
/// as in a process that crashed, so its lease is not released and expires. What reaches
/// the storage is written to the journal.
#[derive(Clone)]
pub struct Node {
    storage: MemoryStorage,
    dead: Arc<AtomicBool>,
    calls: Arc<Calls>,
    process: usize,
    journal: Journal,
}

/// What a [`Node`] is doing and what it was answered, for [`Process::take`].
#[derive(Default)]
struct Calls {
    /// The events of the append under way, from its first poll until the storage
    /// answers: an append the take began before a suspend, which may still commit.
    appending: AtomicUsize,
    /// The acquires answered `Held`.
    held: AtomicUsize,
    /// The acquires answered `Taken`.
    taken: AtomicUsize,
}

impl Node {
    fn alive(&self) -> Result<(), StorageError> {
        if self.dead.load(Ordering::SeqCst) {
            Err(StorageError::Backend("the process is dead".into()))
        } else {
            Ok(())
        }
    }

    fn died_of<T>(&self, result: &Result<T, StorageError>) {
        if let Err(StorageError::Backend(error)) = result
            && error.downcast_ref::<InjectedFault>().is_some()
        {
            self.dead.store(true, Ordering::SeqCst);
        }
    }
}

impl Storage for Node {
    fn append<'a>(
        &'a self,
        run: &'a RunId,
        fence: &'a Fence,
        after: Seq,
        events: &'a [NewEvent],
    ) -> WasmBoxedFuture<'a, Result<Seq, StorageError>> {
        Box::pin(async move {
            self.calls.appending.store(events.len(), Ordering::SeqCst);
            YieldNow::default().await;
            let result = match self.alive() {
                Ok(()) => {
                    let result = self.storage.append(run, fence, after, events).await;
                    let answer = match &result {
                        Ok(_) => Answered::Accepted,
                        Err(StorageError::Fenced) => Answered::Fenced,
                        Err(error) => Answered::Failed(error.to_string()),
                    };
                    let mut seq = after;
                    let events = events
                        .iter()
                        .map(|event| {
                            seq = seq.next();
                            StoredEvent::from_new(seq, event).decode().unwrap()
                        })
                        .collect();
                    self.journal.push(
                        Some(self.process),
                        Did::Append {
                            fence: fence.clone(),
                            events,
                            answer,
                        },
                    );
                    result
                }
                Err(error) => Err(error),
            };
            self.calls.appending.store(0, Ordering::SeqCst);
            self.died_of(&result);
            YieldNow::default().await;
            result
        })
    }

    fn load<'a>(
        &'a self,
        run: &'a RunId,
        after: Seq,
    ) -> WasmBoxedFuture<'a, Result<Vec<StoredEvent>, StorageError>> {
        Box::pin(async move {
            YieldNow::default().await;
            self.alive()?;
            self.storage.load(run, after).await
        })
    }

    fn acquire<'a>(
        &'a self,
        run: &'a RunId,
        owner: &'a str,
        ttl_ms: u64,
        now_ms: u64,
        reclaim: bool,
    ) -> WasmBoxedFuture<'a, Result<Acquired, StorageError>> {
        Box::pin(async move {
            YieldNow::default().await;
            self.alive()?;
            let acquired = self
                .storage
                .acquire(run, owner, ttl_ms, now_ms, reclaim)
                .await?;
            self.journal.push(
                Some(self.process),
                Did::Acquire {
                    owner: owner.to_owned(),
                    now: now_ms,
                    reclaim,
                    answer: acquired.clone(),
                },
            );
            let count = match &acquired {
                Acquired::Held { .. } => &self.calls.held,
                Acquired::Taken(_) => &self.calls.taken,
            };
            count.fetch_add(1, Ordering::SeqCst);
            Ok(acquired)
        })
    }

    fn renew<'a>(
        &'a self,
        lease: &'a Lease,
        ttl_ms: u64,
        now_ms: u64,
    ) -> WasmBoxedFuture<'a, Result<Option<Lease>, StorageError>> {
        Box::pin(async move {
            YieldNow::default().await;
            self.alive()?;
            let renewed = self.storage.renew(lease, ttl_ms, now_ms).await?;
            self.journal.push(
                Some(self.process),
                Did::Renew {
                    fence: lease.fence.clone(),
                    now: now_ms,
                    answer: renewed.as_ref().map(|lease| lease.expires_at_ms),
                },
            );
            Ok(renewed)
        })
    }

    fn release<'a>(&'a self, lease: &'a Lease) -> WasmBoxedFuture<'a, Result<(), StorageError>> {
        Box::pin(async move {
            YieldNow::default().await;
            self.alive()?;
            self.storage.release(lease).await?;
            self.journal.push(
                Some(self.process),
                Did::Release {
                    fence: lease.fence.clone(),
                },
            );
            Ok(())
        })
    }

    fn delete<'a>(&'a self, run: &'a RunId) -> WasmBoxedFuture<'a, Result<(), StorageError>> {
        Box::pin(async move {
            YieldNow::default().await;
            self.alive()?;
            self.storage.delete(run).await
        })
    }

    fn open_runs(&self) -> WasmBoxedFuture<'_, Result<Vec<RunId>, StorageError>> {
        Box::pin(async move {
            YieldNow::default().await;
            self.alive()?;
            self.storage.open_runs().await
        })
    }
}

/// How a take's model calls run.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mode {
    /// `start` or `resume`.
    Unary,
    /// `stream` or `resume_stream`.
    Streamed,
}

/// Which call a take makes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Entry {
    /// `resume` when `open_runs` lists the run, `start` otherwise, as a host does at
    /// start-up.
    Auto,
    /// Always `start`, with the run's input: a retried `start` finds its run.
    Start,
}

/// Where a take is cut.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Cut {
    /// Not cut.
    None,
    /// Dropped after this many polls.
    Drop(usize),
    /// Suspended after this many polls.
    Suspend(usize),
    /// The take's append number `n`, from 1, fails with the fault.
    Fault(u64, AppendFault),
    /// Suspended after this many polls, and the next append fails with the fault.
    SuspendThenFault(usize, AppendFault),
}

/// What one take did.
#[derive(Debug)]
pub struct Take {
    /// How its model calls ran.
    pub mode: Mode,
    /// Where it was cut.
    pub cut: Cut,
    /// Its polls.
    pub polls: usize,
    /// What it returned; `None` when it was dropped.
    pub ended: Option<Result<PromptResponse, RunError>>,
    /// What the cut's `suspend` returned.
    pub suspended: Option<Result<(), RunError>>,
    /// Another worker held the lease, and it ended without taking it: it was cut while
    /// it waited for the lease.
    pub waited_for_lease: bool,
    /// Its progress, when streamed.
    pub progress: Vec<Progress>,
}

/// A take being polled by hand.
pub struct Pending<'p> {
    future: LocalBoxFuture<'p, Result<PromptResponse, RunError>>,
    progress: Rc<RefCell<Vec<Progress>>>,
}

impl Pending<'_> {
    /// Polls the take once; its result once it ends.
    pub fn poll_once(&mut self) -> Option<Result<PromptResponse, RunError>> {
        let waker = noop_waker();
        let mut cx = Context::from_waker(&waker);
        match self.future.as_mut().poll(&mut cx) {
            Poll::Ready(result) => Some(result),
            Poll::Pending => None,
        }
    }

    /// Its progress so far, when streamed.
    pub fn progress(&self) -> Vec<Progress> {
        self.progress.borrow().clone()
    }
}

/// A [`DurableAgent`] value over its own [`Node`]: one process.
pub struct Process<'w> {
    /// The agent.
    pub agent: DurableAgent<Node>,
    /// Its number in the world, from 0, which the journal names it by.
    pub index: usize,
    dead: Arc<AtomicBool>,
    calls: Arc<Calls>,
    world: &'w World,
}

impl Process<'_> {
    /// Begins `abandon` of the world's run, to be polled by hand.
    pub fn abandon(&self) -> LocalBoxFuture<'_, Result<(), RunError>> {
        self.agent
            .abandon(&self.world.id, "abandoned by the test")
            .boxed_local()
    }

    /// Whether an injected fault killed it.
    pub fn dead(&self) -> bool {
        self.dead.load(Ordering::SeqCst)
    }

    /// Begins a take of the world's run, to be polled by hand.
    pub fn begin(&self, mode: Mode, entry: Entry) -> Pending<'_> {
        self.begin_with(mode, entry, false)
    }

    /// The same; when `stepwise`, a streamed take's host yields after each item, so
    /// that a poll moves the take on by one item at most. Without it, a poll takes every
    /// item that is ready, and moves the take past an append and the step after it.
    pub fn begin_with(&self, mode: Mode, entry: Entry, stepwise: bool) -> Pending<'_> {
        let progress = Rc::new(RefCell::new(Vec::new()));
        let sink = progress.clone();
        let (agent, world, index) = (&self.agent, self.world, self.index);
        let future = async move {
            let open = match entry {
                Entry::Start => false,
                Entry::Auto => agent.open_runs().await?.contains(&world.id),
            };
            let mut context = ToolContext::new();
            context.insert(Worker(index)).unwrap();
            if mode == Mode::Unary {
                return if open {
                    agent.resume(world.id.clone(), context).await
                } else {
                    agent.start(world.id.clone(), world.input(), context).await
                };
            }
            let mut stream = if open {
                agent.resume_stream(world.id.clone(), context).boxed_local()
            } else {
                agent
                    .stream(world.id.clone(), world.input(), context)
                    .boxed_local()
            };
            let mut result = None;
            while let Some(item) = stream.next().await {
                match item {
                    Ok(item) => {
                        if let Progress::Done(response) = &item {
                            result = Some(Ok(response.clone()));
                        }
                        sink.borrow_mut().push(item);
                    }
                    Err(error) => result = Some(Err(error)),
                }
                if stepwise {
                    YieldNow::default().await;
                }
            }
            result.expect("the stream ended without an outcome")
        };
        Pending {
            future: future.boxed_local(),
            progress,
        }
    }

    /// One take of the world's run, polled to its end unless `cut` cuts it.
    ///
    /// A take that was suspended while it ran commits no new intent, nor `RunStarted`
    /// or `RunResumed`, after the signal, except in an append it had begun.
    pub fn take(&self, mode: Mode, entry: Entry, cut: Cut) -> Take {
        let storage = &self.world.storage;
        let calls = &self.calls;
        calls.appending.store(0, Ordering::SeqCst);
        let (held, taken) = (
            calls.held.load(Ordering::SeqCst),
            calls.taken.load(Ordering::SeqCst),
        );
        // The events stored when the signal was raised, with those of an append under
        // way.
        let mut signalled = None;
        let mut pending = self.begin(mode, entry);
        if let Cut::Fault(n, fault) = cut {
            storage.fail_append(storage.appends() + n, fault);
        }
        let waker = noop_waker();
        let mut cx = Context::from_waker(&waker);
        let mut suspend: Option<LocalBoxFuture<'_, Result<(), RunError>>> = None;
        let mut suspended = None;
        let mut polls = 0;
        let ended = loop {
            match cut {
                Cut::Drop(n) if polls == n => break None,
                Cut::Suspend(n) | Cut::SuspendThenFault(n, _) if polls == n => {
                    let mut future = self.agent.suspend(&self.world.id).boxed_local();
                    // The first poll raises the signal.
                    match future.as_mut().poll(&mut cx) {
                        Poll::Ready(result) => suspended = Some(result),
                        Poll::Pending => {
                            signalled = Some(
                                self.world.stored().len() + calls.appending.load(Ordering::SeqCst),
                            );
                            suspend = Some(future);
                        }
                    }
                    if let Cut::SuspendThenFault(_, fault) = cut {
                        storage.fail_append(storage.appends() + 1, fault);
                    }
                }
                _ => {}
            }
            polls += 1;
            if let Some(result) = pending.poll_once() {
                break Some(result);
            }
            if let Some(future) = &mut suspend {
                assert!(
                    future.as_mut().poll(&mut cx).is_pending(),
                    "suspend returned before its take ended"
                );
            }
            assert!(polls < 100_000, "the take does not end");
        };
        let progress = pending.progress();
        // Its end, or a drop: the take's busy entry goes, which ends a waiting suspend.
        drop(pending);
        if let Some(mut future) = suspend {
            match future.as_mut().poll(&mut cx) {
                Poll::Ready(result) => suspended = Some(result),
                Poll::Pending => panic!("suspend did not return once its take ended"),
            }
        }
        if let Some(from) = signalled
            && let Some(event) = self.world.events().iter().skip(from).find(|event| {
                // A safe call run again continues the call that was interrupted.
                match event {
                    Event::RunStarted(_) | Event::RunResumed(_) | Event::ModelCallStarted(_) => {
                        true
                    }
                    Event::ToolCallStarted(started) => started.attempt == 1,
                    _ => false,
                }
            })
        {
            panic!(
                "after its suspend, the take committed {}: {cut:?}",
                event.kind()
            );
        }
        Take {
            mode,
            cut,
            polls,
            ended,
            suspended,
            waited_for_lease: calls.held.load(Ordering::SeqCst) > held
                && calls.taken.load(Ordering::SeqCst) == taken,
            progress,
        }
    }
}

/// The takes of one schedule.
#[derive(Clone, Debug)]
pub struct Schedule {
    /// The first take's mode.
    pub first: Mode,
    /// The later takes' mode.
    pub then: Mode,
    /// Which call each take makes.
    pub entry: Entry,
    /// The cuts of the first takes, in order. The takes after them are not cut.
    pub cuts: Vec<Cut>,
    /// After a take that was dropped or suspended, take again with the same value. A
    /// process that died is always replaced.
    pub same_value: bool,
}

impl Schedule {
    /// Takes in `mode`, by [`Entry::Auto`], none cut, each by a new process.
    pub fn new(mode: Mode) -> Self {
        Self {
            first: mode,
            then: mode,
            entry: Entry::Auto,
            cuts: Vec::new(),
            same_value: false,
        }
    }

    /// The same, with these cuts.
    pub fn cut(mut self, cuts: impl IntoIterator<Item = Cut>) -> Self {
        self.cuts = cuts.into_iter().collect();
        self
    }
}

/// A run driven to its end.
#[derive(Debug)]
pub struct Ran {
    /// Every take.
    pub takes: Vec<Take>,
    /// What the last take returned: the run's end.
    pub result: Result<PromptResponse, RunError>,
    /// Whether two processes' takes overlapped: a frozen worker may then send a
    /// request after another worker sent the next ones.
    pub overlapping: bool,
}

/// One storage, model, clock and set of tools, for one run.
pub struct World {
    /// The calls the model makes.
    pub shape: Shape,
    /// The run.
    pub id: RunId,
    /// The storage every process shares.
    pub storage: MemoryStorage,
    /// The model every process shares.
    pub responder: Responder,
    /// What the tools did, in every process.
    pub probe: Probe,
    /// The options of every process.
    pub options: DurableOptions,
    /// Every storage call and tool effect, by process.
    pub journal: Journal,
    /// The clock of a world made by [`World::ticking`].
    pub ticks: Option<TickClock>,
    /// For a world made by [`World::forked`]: the turn its run was forked before.
    pub fork_at: Option<u32>,
    /// For a long world: how its tools submit and its poller answers.
    pub long: Option<LongSpec>,
    /// The server a long world's tools submit to.
    pub server: Server,
    /// The processes made so far.
    processes: AtomicUsize,
}

/// The run options of a world: a ticking world's backoff, 40 ticks, is longer than its
/// lease, 30 ticks.
pub fn run_options(restart_limit: u32, ticking: bool) -> RunOptions {
    let options = RunOptions::default().with_restart_limit(restart_limit);
    if ticking {
        options.with_model_retry(
            RetryPolicy::default()
                .with_max_attempts(3)
                .with_base_delay_ms(40)
                .with_max_delay_ms(40),
        )
    } else {
        options
    }
}

/// The lease of a ticking world, in ticks: renewed every 10.
pub const TTL: u64 = 30;
/// How long a slow ticking world's tool calls and model replies last, in ticks.
pub const SLOW: u64 = 2 * TTL;
/// The suspend grace of a ticking world, in ticks: longer than the lease.
pub const GRACE: u64 = 3 * TTL;

impl World {
    /// A world whose model is shaped `shape`, flaky or not, and whose runs end after
    /// `restart_limit` restarts in a row.
    pub fn new(shape: Shape, flaky: bool, restart_limit: u32) -> Self {
        Self::with_run(shape, flaky, run_options(restart_limit, false))
    }

    /// A world on [`KillClock`] whose runs record `run`.
    pub fn with_run(shape: Shape, flaky: bool, run: RunOptions) -> Self {
        let options = DurableOptions::default()
            .with_clock(Arc::new(KillClock::default()))
            .with_run(run);
        let journal = Journal::default();
        Self {
            shape,
            id: RunId::new("kill").unwrap(),
            storage: MemoryStorage::new(),
            responder: Responder::new(shape, flaky),
            probe: Probe::yielding().witnessed(Arc::new(journal.clone())),
            options,
            journal,
            ticks: None,
            fork_at: None,
            long: None,
            server: Server::default(),
            processes: AtomicUsize::new(0),
        }
    }

    /// A world on a [`TickClock`]: leases of [`TTL`] ticks, a suspend grace of
    /// [`GRACE`], and the backoff of [`run_options`]. When `slow`, every tool call and
    /// model reply lasts [`SLOW`] ticks, longer than the lease.
    pub fn ticking(shape: Shape, flaky: bool, restart_limit: u32, slow: bool) -> Self {
        let mut world = Self::with_run(shape, flaky, run_options(restart_limit, true));
        let clock = TickClock::default();
        world.options.clock = Arc::new(clock.clone());
        world.options.lease_ttl_ms = TTL;
        world.options.suspend_grace_ms = GRACE;
        if slow {
            let shared: Arc<dyn Clock> = Arc::new(clock.clone());
            world.responder.delay = Some((shared.clone(), SLOW));
            world.probe = world.probe.clone().slowed(shared, SLOW);
        }
        world.ticks = Some(clock);
        world
    }

    /// A world whose run is a fork (design note, section 30): the run [`SOURCE`] is
    /// driven unbroken in `mode` by one process and forked before `turn` into the
    /// world's run. The model, the tools and the journal then start afresh, so that the
    /// oracle sees only what the fork does.
    pub fn forked(
        shape: Shape,
        flaky: bool,
        restart_limit: u32,
        mode: Mode,
        turn: u32,
    ) -> (Self, rig_durable::Forked) {
        Self::forked_with(shape, flaky, restart_limit, mode, turn, None)
    }

    /// The same, with long tools when `long` is given.
    pub fn forked_with(
        shape: Shape,
        flaky: bool,
        restart_limit: u32,
        mode: Mode,
        turn: u32,
        long: Option<LongSpec>,
    ) -> (Self, rig_durable::Forked) {
        let mut world = Self::new(shape, flaky, restart_limit);
        world.long = long;
        let fork = world.id.clone();
        world.id = RunId::new(SOURCE).unwrap();
        let ran = world.run(&Schedule::new(mode));
        assert!(ran.result.is_ok(), "the source failed: {:?}", ran.result);
        let forked =
            futures::executor::block_on(world.process().agent.fork(&world.id, turn, fork.clone()))
                .unwrap();
        world.id = fork;
        world.journal = Journal::default();
        world.probe = Probe::yielding().witnessed(Arc::new(world.journal.clone()));
        world.responder = Responder::new(shape, flaky);
        world.fork_at = Some(turn);
        (world, forked)
    }

    /// The same world with long tools (design note, section 31).
    #[must_use]
    pub fn made_long(mut self, spec: LongSpec) -> Self {
        self.long = Some(spec);
        self
    }

    /// Moves a ticking world's time on by one.
    pub fn tick(&self) {
        self.ticks.as_ref().expect("not a ticking world").tick();
    }

    /// A ticking world's shared time.
    pub fn now(&self) -> u64 {
        self.ticks.as_ref().expect("not a ticking world").shared()
    }

    /// The run's input.
    pub fn input(&self) -> RunInput {
        RunInput::new(PROMPT)
    }

    /// A new process.
    pub fn process(&self) -> Process<'_> {
        self.process_with(|_| {})
    }

    /// A new process whose options `adjust` changes from the world's.
    pub fn process_with(&self, adjust: impl FnOnce(&mut DurableOptions)) -> Process<'_> {
        let mut options = self.options.clone();
        adjust(&mut options);
        let index = self.processes.fetch_add(1, Ordering::SeqCst);
        let model = Model::new(MockScript::default(), self.responder.clone());
        let builder = AgentBuilder::new(model).preamble("You keep the user's notes.");
        let builder = match self.long {
            None => builder
                .tool(SearchNotes(self.probe.clone()))
                .tool(AppendToNote(self.probe.clone())),
            Some(spec) => builder
                .tool(LongTool {
                    inner: SearchNotes(self.probe.clone()),
                    clock: options.clock.clone(),
                    spec,
                })
                .tool(LongTool {
                    inner: AppendToNote(self.probe.clone()),
                    clock: options.clock.clone(),
                    spec,
                }),
        };
        let agent = builder.default_max_turns(4).build();
        let dead = Arc::new(AtomicBool::new(false));
        let calls = Arc::new(Calls::default());
        let node = Node {
            storage: self.storage.clone(),
            dead: dead.clone(),
            calls: calls.clone(),
            process: index,
            journal: self.journal.clone(),
        };
        let mut agent = DurableAgent::new(agent, node, options).unwrap();
        if let Some(spec) = self.long.filter(|spec| spec.poller) {
            for tool in ["search_notes", "append_to_note"] {
                agent = agent.with_long_poll(
                    tool,
                    WorldPoller {
                        tool,
                        server: self.server.clone(),
                        journal: self.journal.clone(),
                        spec,
                    },
                );
            }
        }
        Process {
            agent,
            index,
            dead,
            calls,
            world: self,
        }
    }

    /// Drives the run as `schedule` says, taking again after each cut take, until a
    /// take ends the run.
    pub fn run(&self, schedule: &Schedule) -> Ran {
        let mut process = self.process();
        let mut takes: Vec<Take> = Vec::new();
        loop {
            let i = takes.len();
            assert!(i < 40, "the run does not end: {takes:#?}");
            let cut = schedule.cuts.get(i).copied().unwrap_or(Cut::None);
            let mode = if i == 0 {
                schedule.first
            } else {
                schedule.then
            };
            let take = process.take(mode, schedule.entry, cut);
            let new_process = match &take.ended {
                Some(Ok(_)) | Some(Err(RunError::Failed(_))) => {
                    assert!(!process.dead(), "a dead process ended the run");
                    let result = take.ended.as_ref().map(clone_result).unwrap();
                    takes.push(take);
                    return Ran {
                        takes,
                        result,
                        overlapping: false,
                    };
                }
                Some(Err(RunError::Storage(_))) if process.dead() => true,
                None | Some(Err(RunError::Suspended | RunError::Parked { .. })) => {
                    !schedule.same_value
                }
                Some(Err(error)) => panic!("take {i} failed: {error}\n{takes:#?}\n{take:#?}"),
            };
            takes.push(take);
            if new_process {
                process = self.process();
            }
        }
    }

    /// The run's stored events.
    pub fn stored(&self) -> Vec<StoredEvent> {
        futures::executor::block_on(self.storage.load(&self.id, Seq::ZERO)).unwrap()
    }

    /// The run's events, decoded.
    pub fn events(&self) -> Vec<Event> {
        self.stored()
            .iter()
            .map(|event| event.decode().unwrap())
            .collect()
    }

    /// The oracle: checks a run that `schedule` drove to its end against the unbroken
    /// runs of `references`, and what the tools and the model saw.
    pub fn check(
        &self,
        ran: &Ran,
        references: &References,
        mixed: bool,
    ) -> Result<Verdict, String> {
        let stored = self.stored();
        let events = self.events();
        grammar(&stored, &events)?;

        // Restarts: the run ends with `RestartLimit` exactly when the log counts the
        // limit.
        let (counted, streak) = restarts(&events);
        let limit = self.options.run.restart_limit as usize;
        let restart_limit = match &ran.result {
            Err(RunError::Failed(failure)) if failure.kind == FailureKind::RestartLimit => true,
            Err(error) => return Err(format!("the run failed: {error}")),
            Ok(_) => false,
        };
        ensure(
            restart_limit == (streak >= limit),
            format!(
                "{streak} restarts in a row, limit {limit}, ended {:?}",
                ran.result
            ),
        )?;

        // `RunFinished` holds what the last take returned.
        let Some(Event::RunFinished(finished)) = events.last() else {
            return Err("the log does not end with `RunFinished`".into());
        };
        let same = match (&finished.outcome, &ran.result) {
            (Ok(recorded), Ok(returned)) => json(recorded) == json(returned),
            (Err(recorded), Err(RunError::Failed(returned))) => recorded == returned,
            _ => false,
        };
        ensure(
            same,
            "`RunFinished` does not hold what the take returned".into(),
        )?;

        // A cut-off call to `append_to_note` is the only one the model is told of.
        let told = events.iter().any(|event| {
            matches!(event, Event::ToolCallInterrupted(interrupted) if interrupted.answer.is_some())
        });
        let reference = if told {
            &references.told
        } else {
            &references.untold
        };

        // The tools: `append_to_note` never runs twice, and runs once unless the model
        // is told; every call ran under a recorded intent.
        let seen = self.probe.seen();
        let appends = seen
            .iter()
            .filter(|seen| seen.tool == "append_to_note")
            .count();
        ensure(
            appends <= 1,
            format!("`append_to_note` ran {appends} times"),
        )?;
        // A fork runs only the calls at and after its fork point.
        let from_turn = self.fork_at.unwrap_or(1);
        let appends_due = reference.events.iter().any(|event| {
            matches!(event, Event::ToolCallStarted(started)
                if started.name == "append_to_note" && started.turn >= from_turn)
        });
        if !told && !restart_limit {
            ensure(
                appends == usize::from(appends_due),
                format!("`append_to_note` ran {appends} times"),
            )?;
        }
        let start = match events.first() {
            Some(Event::RunStarted(started)) => started.start.clone(),
            _ => return Err("the log does not begin with RunStarted".into()),
        };
        for seen in &seen {
            let key = seen.key.as_ref().ok_or("a call without a key")?;
            // A fork never runs a call of the turns it copied.
            ensure(
                key.turn >= from_turn,
                format!("{} ran under {key}, before the fork point", seen.tool),
            )?;
            ensure(
                key.start == start && key.run == self.id,
                format!("{} ran under the key {key} of another run", seen.tool),
            )?;
            let intents = events
                .iter()
                .filter(|event| {
                    matches!(event, Event::ToolCallStarted(started)
                        if started.turn == key.turn && started.index == key.index
                            && started.name == seen.tool)
                })
                .count();
            ensure(intents > 0, format!("{} ran with no intent", seen.tool))?;
        }
        for tool in ["search_notes", "append_to_note"] {
            let runs = seen.iter().filter(|seen| seen.tool == tool).count();
            let intents = events
                .iter()
                .filter(|event| matches!(event, Event::ToolCallStarted(started) if started.name == tool))
                .count();
            ensure(
                runs <= intents,
                format!("`{tool}` ran {runs} times under {intents} intents"),
            )?;
        }

        // The model: every send under a recorded intent, and the same requests as the
        // unbroken run, each sent again only after a cut or a retryable failure.
        let sent = self.responder.requests();
        let intents = events
            .iter()
            .filter(|event| matches!(event, Event::ModelCallStarted(_)))
            .count();
        ensure(
            sent.len() <= intents,
            format!("{} sends under {intents} intents", sent.len()),
        )?;

        if !restart_limit {
            let response = ran.result.as_ref().unwrap();
            ensure(
                response.output() == reference.output,
                format!(
                    "answered {:?}, expected {:?}",
                    response.output(),
                    reference.output
                ),
            )?;
            if !mixed {
                let response = json(response);
                let differing: Vec<&String> = response
                    .as_object()
                    .unwrap()
                    .iter()
                    .filter(|(key, value)| reference.response.get(key.as_str()) != Some(value))
                    .map(|(key, _)| key)
                    .collect();
                ensure(
                    response == reference.response,
                    format!("the answer differs from the unbroken run's in {differing:?}"),
                )?;
                // A frozen worker's late send repeats an earlier request: with two
                // workers, the requests are compared in the order first sent.
                let sent = if ran.overlapping {
                    first_sent(&sent)
                } else {
                    dedup(&sent)
                };
                // A fork sends the requests of the turns from its fork point on.
                let expected = dedup(&reference.requests);
                let expected = &expected[expected.len().min(from_turn as usize - 1)..];
                ensure(
                    sent == expected,
                    "the requests differ from the unbroken run's".into(),
                )?;
            }
            let strip = self.responder.flaky;
            let log = normalize(&events, strip, !mixed);
            let expected = normalize(&reference.events, strip, !mixed);
            if log != expected {
                return Err(format!(
                    "the log differs from the unbroken run's\n{}",
                    diff(&log, &expected)
                ));
            }
        }

        // Each streamed take's progress: `Replayed` first, then the events it committed,
        // in order and as stored, then `Done` with what it returned.
        for (i, take) in ran.takes.iter().enumerate() {
            if take.mode == Mode::Streamed {
                progress(take, &events).map_err(|error| format!("take {i}: {error}"))?;
            }
        }

        // The run is closed, and a `start` again, in the last take's mode, returns what
        // it returned and does nothing.
        let process = self.process();
        let open = futures::executor::block_on(process.agent.open_runs()).unwrap();
        ensure(open.is_empty(), format!("open runs: {open:?}"))?;
        let (appended, runs) = (self.storage.appends(), seen.len());
        let mode = ran.takes.last().unwrap().mode;
        let again = process.take(mode, Entry::Start, Cut::None);
        let same = match (again.ended.as_ref().unwrap(), &ran.result) {
            (Ok(again), Ok(returned)) => json(again) == json(returned),
            (Err(RunError::Failed(again)), Err(RunError::Failed(returned))) => again == returned,
            _ => false,
        };
        ensure(same, format!("a start again returned {:?}", again.ended))?;
        if mode == Mode::Streamed {
            let through = stored.last().unwrap().seq;
            ensure(
                matches!(again.progress.first(), Some(Progress::Replayed { through: seq }) if *seq == through),
                "a start again did not replay the whole log".into(),
            )?;
            progress(&again, &events).map_err(|error| format!("a start again: {error}"))?;
        }
        ensure(
            self.storage.appends() == appended
                && self.probe.seen().len() == runs
                && self.responder.requests().len() == sent.len(),
            "a start of the finished run did something".into(),
        )?;
        Ok(Verdict {
            told,
            restart_limit,
            counted,
            appends,
            searches: seen.len() - appends,
            sends: sent.len(),
            suspends: events
                .iter()
                .filter(|event| matches!(event, Event::RunSuspended(_)))
                .count(),
        })
    }
}

/// What [`World::check`] found.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Verdict {
    /// The model was told a call to `append_to_note` may not have taken effect.
    pub told: bool,
    /// The run ended with `RestartLimit`.
    pub restart_limit: bool,
    /// The restarts the log counts.
    pub counted: usize,
    /// How many times `append_to_note` ran.
    pub appends: usize,
    /// How many times `search_notes` ran.
    pub searches: usize,
    /// How many requests the model received.
    pub sends: usize,
    /// How many times the run was suspended.
    pub suspends: usize,
}

/// An unbroken run's end, and what the model received.
pub struct Reference {
    /// Its events.
    pub events: Vec<Event>,
    /// Its answer, as JSON.
    pub response: Value,
    /// Its answer's text.
    pub output: String,
    /// The requests the model received, as JSON.
    pub requests: Vec<Value>,
}

/// The unbroken runs a cut run is compared with.
pub struct References {
    /// An unbroken run.
    pub untold: Reference,
    /// An unbroken run in which the call to `append_to_note` was cut off after its
    /// intent was recorded, so that the model was told it may not have taken effect.
    pub told: Reference,
    /// The appends of the unbroken run.
    pub appends: u64,
    /// The polls of the unbroken run's take.
    pub polls: usize,
}

impl References {
    /// The unbroken runs of `shape` in `mode`, with `restart_limit` recorded.
    pub fn of(shape: Shape, flaky: bool, mode: Mode, restart_limit: u32) -> Self {
        Self::with(shape, flaky, mode, restart_limit, false)
    }

    /// The same, recording the run options of a ticking world when `ticking`. The runs
    /// are made on the kill clock: the events, the answer and the requests do not
    /// depend on the clock, only the polls do.
    pub fn with(shape: Shape, flaky: bool, mode: Mode, restart_limit: u32, ticking: bool) -> Self {
        Self::build(shape, flaky, mode, restart_limit, ticking, None)
    }

    /// The unbroken runs of a long world (design note, section 31).
    pub fn long(
        shape: Shape,
        flaky: bool,
        mode: Mode,
        restart_limit: u32,
        ticking: bool,
        spec: LongSpec,
    ) -> Self {
        Self::build(shape, flaky, mode, restart_limit, ticking, Some(spec))
    }

    fn build(
        shape: Shape,
        flaky: bool,
        mode: Mode,
        restart_limit: u32,
        ticking: bool,
        long: Option<LongSpec>,
    ) -> Self {
        let mut world = World::with_run(shape, flaky, run_options(restart_limit, ticking));
        world.long = long;
        let ran = world.run(&Schedule::new(mode));
        // A long world that parks takes again until the run ends.
        assert!(long.is_some() || ran.takes.len() == 1);
        let untold = world.reference(&ran);
        // One event per append, so the append of the intent of `append_to_note` is its
        // seq.
        let stored = world.stored();
        let appends = world.storage.appends();
        assert_eq!(appends, stored.len() as u64);
        let intent = untold
            .events
            .iter()
            .position(|event| {
                matches!(event, Event::ToolCallStarted(started) if started.name == "append_to_note")
            })
            .unwrap() as u64
            + 1;

        // A limit of 1 would end the told run at its restart: it runs with a limit of
        // 2, and its `RunStarted` is given the limit of the runs it is compared with.
        let mut cut = World::with_run(shape, flaky, run_options(restart_limit.max(2), ticking));
        cut.long = long;
        cut.storage.fail_append(intent, AppendFault::AfterCommit);
        let mut told = cut.reference(&cut.run(&Schedule::new(mode)));
        assert_eq!(told.output, NOT_CONFIRMED);
        let Some(Event::RunStarted(started)) = told.events.first_mut() else {
            unreachable!()
        };
        started.options.restart_limit = restart_limit;
        assert!(
            cut.probe
                .seen()
                .iter()
                .all(|seen| seen.tool != "append_to_note")
        );
        Self {
            untold,
            told,
            appends,
            polls: ran.takes[0].polls,
        }
    }
}

impl World {
    fn reference(&self, ran: &Ran) -> Reference {
        let response = ran.result.as_ref().unwrap();
        Reference {
            events: self.events(),
            response: json(response),
            output: response.output(),
            requests: self.responder.requests(),
        }
    }
}

/// A run's end, cloned.
pub fn clone_result(result: &Result<PromptResponse, RunError>) -> Result<PromptResponse, RunError> {
    match result {
        Ok(response) => Ok(response.clone()),
        Err(RunError::Failed(failure)) => Err(RunError::Failed(failure.clone())),
        Err(error) => panic!("not an end: {error}"),
    }
}

/// `Ok` when `condition` holds, else `message`.
pub fn ensure(condition: bool, message: String) -> Result<(), String> {
    if condition { Ok(()) } else { Err(message) }
}

/// `value` as JSON.
pub fn json(value: &impl serde::Serialize) -> Value {
    serde_json::to_value(value).unwrap()
}

/// `values` without consecutive repeats: a request sent again after a cut or a
/// retryable failure counts once.
fn dedup(values: &[Value]) -> Vec<&Value> {
    let mut out: Vec<&Value> = Vec::new();
    for value in values {
        if out.last() != Some(&value) {
            out.push(value);
        }
    }
    out
}

/// `values` without any repeat, in the order each was first seen.
fn first_sent(values: &[Value]) -> Vec<&Value> {
    let mut out: Vec<&Value> = Vec::new();
    for value in values {
        if !out.contains(&value) {
            out.push(value);
        }
    }
    out
}

fn diff(log: &[Value], expected: &[Value]) -> String {
    let mut out = String::new();
    for i in 0..log.len().max(expected.len()) {
        let (a, b) = (log.get(i), expected.get(i));
        if a != b {
            out.push_str(&format!(
                "at {i}:\n  got      {}\n  expected {}\n",
                a.map_or("-".into(), Value::to_string),
                b.map_or("-".into(), Value::to_string)
            ));
        }
    }
    out
}

/// The log as an unbroken run would have written it: without `RunResumed` and
/// `RunSuspended`, without the attempts that were interrupted and run again (and,
/// with `strip_failed`, without failed model attempts), attempts numbered again from 1,
/// and each turn's request on its first attempt. Without `outcomes`, model outcomes,
/// requests and the run's answer are left out but for its text: they differ between
/// unary and streamed calls.
pub fn normalize(events: &[Event], strip_failed: bool, outcomes: bool) -> Vec<Value> {
    let mut dropped_models = BTreeSet::new();
    let mut dropped_tools = BTreeSet::new();
    let mut requests = BTreeMap::new();
    for event in events {
        match event {
            Event::ModelCallStarted(started) if started.attempt == 1 => {
                requests.insert(started.turn, started.request.clone());
            }
            Event::ModelCallInterrupted(interrupted) => {
                dropped_models.insert((interrupted.turn, interrupted.attempt));
            }
            Event::ModelCallFinished(finished)
                if strip_failed
                    && matches!(finished.outcome, rig_durable::ModelOutcome::Failed(_)) =>
            {
                dropped_models.insert((finished.turn, finished.attempt));
            }
            Event::ToolCallInterrupted(interrupted) if interrupted.answer.is_none() => {
                dropped_tools.insert((interrupted.turn, interrupted.index, interrupted.attempt));
            }
            _ => {}
        }
    }
    let mut model_attempts: BTreeMap<u32, u32> = BTreeMap::new();
    let mut model_numbers = BTreeMap::new();
    let mut tool_attempts: BTreeMap<(u32, u32), u32> = BTreeMap::new();
    let mut tool_numbers = BTreeMap::new();
    let mut out = Vec::new();
    for event in events {
        let mut event = event.clone();
        match &mut event {
            Event::RunResumed(_) | Event::RunSuspended(_) => continue,
            Event::ModelCallStarted(started) => {
                if dropped_models.contains(&(started.turn, started.attempt)) {
                    continue;
                }
                let number = model_attempts.entry(started.turn).or_default();
                *number += 1;
                model_numbers.insert((started.turn, started.attempt), *number);
                started.attempt = *number;
                started.request = if *number == 1 {
                    requests.get(&started.turn).cloned().flatten()
                } else {
                    None
                };
            }
            Event::ModelCallFinished(finished) => {
                if dropped_models.contains(&(finished.turn, finished.attempt)) {
                    continue;
                }
                finished.attempt = model_numbers[&(finished.turn, finished.attempt)];
            }
            Event::ModelCallInterrupted(interrupted) => {
                if dropped_models.contains(&(interrupted.turn, interrupted.attempt)) {
                    continue;
                }
                interrupted.attempt = model_numbers[&(interrupted.turn, interrupted.attempt)];
            }
            Event::ToolCallStarted(started) => {
                let key = (started.turn, started.index, started.attempt);
                if dropped_tools.contains(&key) {
                    continue;
                }
                let number = tool_attempts
                    .entry((started.turn, started.index))
                    .or_default();
                *number += 1;
                tool_numbers.insert(key, *number);
                started.attempt = *number;
            }
            Event::ToolCallFinished(finished) => {
                let key = (finished.turn, finished.index, finished.attempt);
                finished.attempt = tool_numbers[&key];
            }
            Event::ToolCallSubmitted(submitted) => {
                let key = (submitted.turn, submitted.index, submitted.attempt);
                submitted.attempt = tool_numbers[&key];
                // Each submit draws its handle and deadline from its own key and time.
                submitted.handle = Value::Null;
                submitted.deadline_ms = 0;
            }
            Event::ToolCallInterrupted(interrupted) => {
                let key = (interrupted.turn, interrupted.index, interrupted.attempt);
                if dropped_tools.contains(&key) {
                    continue;
                }
                interrupted.attempt = tool_numbers[&key];
            }
            Event::RunStarted(_) | Event::RunFinished(_) => {}
            other => panic!("an event kind the oracle does not know: {}", other.kind()),
        }
        let mut value = json(&event);
        // Each run draws its own start id; the oracle checks the keys against it. A
        // fork's origin is checked by the fork tests.
        if let Event::RunStarted(_) = &event {
            value["start"] = Value::Null;
            value["fork"] = Value::Null;
        }
        if !outcomes {
            match &event {
                Event::ModelCallStarted(_) => value["request"] = Value::Null,
                Event::ModelCallFinished(_) => value["outcome"] = Value::Null,
                Event::RunFinished(finished) => {
                    value = json!({
                        "type": "run_finished",
                        "ok": finished.summary.ok,
                        "text": finished.summary.text,
                    });
                }
                _ => {}
            }
        }
        out.push(value);
    }
    out
}

/// The log's grammar, checked apart from the crate's own check: seqs from 1 without a
/// gap, `RunStarted` first and only there, `RunFinished` last, every intent closed by
/// its outcome or interruption before the next step (a `RunResumed` may come between),
/// `RunSuspended` only when nothing is open, and a tool call closed to be run again
/// followed by its next attempt.
pub fn grammar(stored: &[StoredEvent], events: &[Event]) -> Result<(), String> {
    for (i, event) in stored.iter().enumerate() {
        ensure(
            event.seq.get() == i as u64 + 1,
            format!("seq {} at {i}", event.seq),
        )?;
    }
    ensure(
        matches!(events.first(), Some(Event::RunStarted(_))),
        "the log does not begin with `RunStarted`".into(),
    )?;
    #[derive(Debug, PartialEq)]
    enum Open {
        Model(u32, u32),
        Tool(u32, u32, u32),
    }
    let mut open = None;
    // The open tool call has a handle.
    let mut submitted = false;
    let mut rerun: Option<(u32, u32, u32)> = None;
    let last = events.len() - 1;
    for (i, event) in events.iter().enumerate().skip(1) {
        let at = |what: &str| format!("seq {}: {what}", i + 1);
        if let Some((turn, index, attempt)) = rerun.take() {
            ensure(
                matches!(event, Event::ToolCallStarted(started)
                    if (started.turn, started.index, started.attempt) == (turn, index, attempt)),
                at("not the next attempt of a call to run again"),
            )?;
        }
        match event {
            Event::RunStarted(_) => return Err(at("a second `RunStarted`")),
            Event::RunResumed(_) => {}
            Event::RunSuspended(_) => ensure(
                open.is_none() || submitted,
                at("suspended with a call without a handle open"),
            )?,
            Event::ToolCallSubmitted(e) => {
                ensure(
                    !submitted && open == Some(Open::Tool(e.turn, e.index, e.attempt)),
                    at("a handle of no open tool call"),
                )?;
                submitted = true;
            }
            Event::ModelCallStarted(started) => {
                ensure(open.is_none(), at("an intent with a call open"))?;
                open = Some(Open::Model(started.turn, started.attempt));
            }
            Event::ModelCallFinished(finished) => {
                ensure(
                    open.take() == Some(Open::Model(finished.turn, finished.attempt)),
                    at("an outcome of no open model call"),
                )?;
            }
            Event::ModelCallInterrupted(interrupted) => {
                ensure(
                    open.take() == Some(Open::Model(interrupted.turn, interrupted.attempt)),
                    at("an interruption of no open model call"),
                )?;
            }
            Event::ToolCallStarted(started) => {
                ensure(open.is_none(), at("an intent with a call open"))?;
                open = Some(Open::Tool(started.turn, started.index, started.attempt));
                submitted = false;
            }
            Event::ToolCallFinished(finished) => {
                ensure(
                    open.take()
                        == Some(Open::Tool(finished.turn, finished.index, finished.attempt)),
                    at("an outcome of no open tool call"),
                )?;
                submitted = false;
            }
            Event::ToolCallInterrupted(interrupted) => {
                ensure(
                    open.take()
                        == Some(Open::Tool(
                            interrupted.turn,
                            interrupted.index,
                            interrupted.attempt,
                        )),
                    at("an interruption of no open tool call"),
                )?;
                ensure(
                    !(submitted && interrupted.answer.is_none()),
                    at("a submitted call run again"),
                )?;
                submitted = false;
                if interrupted.answer.is_none() {
                    rerun = Some((interrupted.turn, interrupted.index, interrupted.attempt + 1));
                }
            }
            Event::RunFinished(_) => {
                ensure(i == last, at("`RunFinished` not last"))?;
                ensure(open.is_none(), at("finished with a call open"))?;
            }
            _ => return Err(at("an event kind the grammar does not know")),
        }
    }
    ensure(rerun.is_none(), "a call to run again was not".into())
}

/// The restarts the log counts, and the most in a row, as the design note counts them
/// (sections 6 and 31): a `RunResumed` not directly after `RunSuspended`, and not while
/// a submitted call is pending; an outcome, a submit or `RunStarted` ends a row.
pub fn restarts(events: &[Event]) -> (usize, usize) {
    let (mut counted, mut row, mut most) = (0, 0, 0);
    let mut previous: Option<&Event> = None;
    let mut pending = false;
    for event in events {
        match event {
            Event::RunStarted(_) | Event::ModelCallFinished(_) | Event::ToolCallFinished(_) => {
                row = 0;
                pending = false;
            }
            Event::ToolCallSubmitted(_) => {
                row = 0;
                pending = true;
            }
            Event::RunResumed(_)
                if !pending && !matches!(previous, Some(Event::RunSuspended(_))) =>
            {
                counted += 1;
                row += 1;
                most = most.max(row);
            }
            Event::RunResumed(_) | Event::RunSuspended(_) => {}
            _ => pending = false,
        }
        previous = Some(event);
    }
    (counted, most)
}

/// A streamed take's progress: `Replayed` first, then the events it committed, in seq
/// order from the next one and as stored, then `Done` with what it returned, last.
fn progress(take: &Take, events: &[Event]) -> Result<(), String> {
    let mut items = take.progress.iter();
    let mut next = match items.next() {
        None => return Ok(()),
        Some(Progress::Replayed { through }) => through.get() + 1,
        Some(other) => return Err(format!("began with {other:?}")),
    };
    let mut done = None;
    for item in items {
        ensure(done.is_none(), "an item after `Done`".into())?;
        match item {
            Progress::Replayed { .. } => return Err("a second `Replayed`".into()),
            Progress::Provisional(_) | Progress::Polled { .. } => {}
            Progress::Committed { seq, event } => {
                ensure(
                    seq.get() == next,
                    format!("committed {seq}, expected {next}"),
                )?;
                let stored = events
                    .get(next as usize - 1)
                    .ok_or(format!("committed {seq}, not stored"))?;
                ensure(
                    json(&**event) == json(stored),
                    format!("committed {seq} differs"),
                )?;
                next += 1;
            }
            Progress::Done(response) => done = Some(response),
            other => return Err(format!("an unknown item {other:?}")),
        }
    }
    match (&take.ended, done) {
        (Some(Ok(returned)), Some(done)) => {
            ensure(json(returned) == json(done), "`Done` differs".into())
        }
        (Some(Ok(_)), None) => Err("no `Done`".into()),
        (_, Some(_)) => Err("`Done` with no answer".into()),
        _ => Ok(()),
    }
}
