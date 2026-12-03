//! The events of a run's log, their encoding and the log format (design note, sections
//! 4 and 13).
//!
//! Every event is one JSON object, tagged with its kind under `"type"`. Rig types inside
//! events are stored with Rig's own serde. This crate's structs refuse unknown fields,
//! and every change to them raises [`LOG_FORMAT`].

use std::collections::BTreeMap;

use rig_agent::run::streamed::StreamedTurn;
use rig_agent::run::{ModelTurn, PreparedRequest, PromptResponse, RunSpec};
use rig_core::completion::{FinishReason, Message, ModelRef, ResponseIdentity, Usage};
use rig_core::error::ErrorReport;
use rig_core::message::CallId;
use rig_core::tool::ToolResult;
use serde::{Deserialize, Serialize};

use crate::id::Seq;
use crate::storage::{NewEvent, StoredEvent};

/// The format this build writes, stored on every event. It changes whenever one of this
/// crate's event structs changes in any way.
///
/// Format 2 added [`RunStarted::fork`]; a format 1 `RunStarted` is read with
/// `fork: None`. Format 3 added [`ToolCallSubmitted`], which formats 1 and 2 do not
/// have. Every other event is the same in all three formats.
pub const LOG_FORMAT: u16 = 3;

/// The exact `rig-agent` version this build pins, recorded in [`Versions`].
pub const RIG_AGENT_VERSION: &str = "0.47.2";

/// The stored kind of each event: its `"type"` tag and [`Event::kind`].
pub mod kind {
    /// [`Event::RunStarted`](crate::Event::RunStarted).
    pub const RUN_STARTED: &str = "run_started";
    /// [`Event::RunResumed`](crate::Event::RunResumed).
    pub const RUN_RESUMED: &str = "run_resumed";
    /// [`Event::RunSuspended`](crate::Event::RunSuspended).
    pub const RUN_SUSPENDED: &str = "run_suspended";
    /// [`Event::ModelCallStarted`](crate::Event::ModelCallStarted).
    pub const MODEL_CALL_STARTED: &str = "model_call_started";
    /// [`Event::ModelCallFinished`](crate::Event::ModelCallFinished).
    pub const MODEL_CALL_FINISHED: &str = "model_call_finished";
    /// [`Event::ModelCallInterrupted`](crate::Event::ModelCallInterrupted).
    pub const MODEL_CALL_INTERRUPTED: &str = "model_call_interrupted";
    /// [`Event::ToolCallStarted`](crate::Event::ToolCallStarted).
    pub const TOOL_CALL_STARTED: &str = "tool_call_started";
    /// [`Event::ToolCallSubmitted`](crate::Event::ToolCallSubmitted).
    pub const TOOL_CALL_SUBMITTED: &str = "tool_call_submitted";
    /// [`Event::ToolCallFinished`](crate::Event::ToolCallFinished).
    pub const TOOL_CALL_FINISHED: &str = "tool_call_finished";
    /// [`Event::ToolCallInterrupted`](crate::Event::ToolCallInterrupted).
    pub const TOOL_CALL_INTERRUPTED: &str = "tool_call_interrupted";
    /// [`Event::RunFinished`](crate::Event::RunFinished).
    pub const RUN_FINISHED: &str = "run_finished";

    /// The constant of a stored kind, or `None` for a kind this build does not know.
    pub(crate) fn of(kind: &str) -> Option<&'static str> {
        [
            RUN_STARTED,
            RUN_RESUMED,
            RUN_SUSPENDED,
            MODEL_CALL_STARTED,
            MODEL_CALL_FINISHED,
            MODEL_CALL_INTERRUPTED,
            TOOL_CALL_STARTED,
            TOOL_CALL_SUBMITTED,
            TOOL_CALL_FINISHED,
            TOOL_CALL_INTERRUPTED,
            RUN_FINISHED,
        ]
        .into_iter()
        .find(|known| *known == kind)
    }
}

/// One entry of a run's log.
///
/// An event is stored as one JSON object, tagged with its kind under `"type"` (the
/// names in [`kind`]). Rig types inside events are stored with Rig's own serde. This
/// crate's event structs refuse unknown fields, and every change to them raises
/// [`LOG_FORMAT`]: a build reads the logs of older builds and refuses, untouched, an
/// event of a newer one ([`DecodeError::TooNew`]).
///
/// Events reach a host through [`Progress::Committed`](crate::Progress::Committed) and
/// [`StoredEvent::decode`]. The event types are `#[non_exhaustive]`: a new kind or field
/// comes with a new log format and is not a breaking change of the API.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
#[non_exhaustive]
pub enum Event {
    /// The first event of every run.
    RunStarted(RunStarted),
    /// Written first by every driver that takes over a run with no `RunFinished`.
    RunResumed(RunResumed),
    /// Written last by `suspend`: the run was stopped on purpose.
    RunSuspended(RunSuspended),
    /// The intent of a model call.
    ModelCallStarted(ModelCallStarted),
    /// The model call returned.
    ModelCallFinished(ModelCallFinished),
    /// Closes a model call that did not return.
    ModelCallInterrupted(ModelCallInterrupted),
    /// The intent of a tool call.
    ToolCallStarted(ToolCallStarted),
    /// The tool call started work that outlives it, and returned its handle (design
    /// note, section 31).
    ToolCallSubmitted(ToolCallSubmitted),
    /// The tool call returned.
    ToolCallFinished(ToolCallFinished),
    /// Closes a tool call that did not return, or that was never run.
    ToolCallInterrupted(ToolCallInterrupted),
    /// The last event of a finished run.
    RunFinished(RunFinished),
}

/// The first event of every run.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct RunStarted {
    /// The run's prompt.
    pub prompt: Message,
    /// The history the run was given.
    pub history: Vec<Message>,
    /// The run's own copy of the spec: authoritative on resume.
    pub spec: RunSpec,
    /// Everything that steers the driver's decisions.
    pub options: RunOptions,
    /// Every model call of the run goes to it.
    pub model: ModelRef,
    /// The versions that wrote the run.
    pub versions: Versions,
    /// The run's start id: 32 lowercase hex digits (a random UUID v4 in its simple
    /// form), drawn when the run starts, and checked when the event is decoded. It is part of every [`IdempotencyKey`] of the
    /// run, so that two logs that use the same run id, or a run id started again after
    /// `delete`, give different keys.
    ///
    /// [`IdempotencyKey`]: crate::IdempotencyKey
    pub start: String,
    /// Where a run made by [`DurableAgent::fork`](crate::DurableAgent::fork) came from;
    /// `None` for any other run. For people and tools that read logs: no decision
    /// reads it. Written in every `RunStarted` of format 2, as `null` when `None`, and
    /// required there; a format 1 `RunStarted` is read with `None`.
    #[serde(deserialize_with = "Option::deserialize")]
    pub fork: Option<ForkOrigin>,
}

/// Where a forked run came from: the run it was copied from, that run's start id, and
/// the turn it was forked before (design note, section 30).
///
/// A fork's `RunStarted` is written when the fork is made, and its copied events keep
/// the times they were first written at, so the `at_ms` of a fork's log are not in
/// order.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct ForkOrigin {
    /// The run the fork was copied from.
    pub run: crate::RunId,
    /// That run's start id, from its `RunStarted`.
    pub start: String,
    /// The fork holds that run's steps before this turn.
    pub turn: u32,
}

impl ForkOrigin {
    /// The origin of a fork of `run`, started as `start`, before `turn`.
    pub fn new(run: crate::RunId, start: impl Into<String>, turn: u32) -> Self {
        Self {
            run,
            start: start.into(),
            turn,
        }
    }
}

/// Format 1's `RunStarted`, which has no `fork`.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RunStartedV1 {
    prompt: Message,
    history: Vec<Message>,
    spec: RunSpec,
    options: RunOptions,
    model: ModelRef,
    versions: Versions,
    start: String,
}

/// The format 1 events whose structs differ from the current ones.
#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum EventV1 {
    RunStarted(RunStartedV1),
}

impl From<RunStartedV1> for RunStarted {
    /// The upcast from format 1: not a fork.
    fn from(v1: RunStartedV1) -> Self {
        Self {
            prompt: v1.prompt,
            history: v1.history,
            spec: v1.spec,
            options: v1.options,
            model: v1.model,
            versions: v1.versions,
            start: v1.start,
            fork: None,
        }
    }
}

/// The versions that wrote a run.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct Versions {
    /// This crate's version.
    pub rig_durable: String,
    /// The exact `rig-agent` version this build pins.
    pub rig_agent: String,
    /// `rig_agent::run::RUN_FORMAT`.
    pub rig_run_format: u32,
}

impl Versions {
    /// The versions of this build.
    pub fn current() -> Self {
        Self {
            rig_durable: env!("CARGO_PKG_VERSION").to_owned(),
            rig_agent: RIG_AGENT_VERSION.to_owned(),
            rig_run_format: rig_agent::run::RUN_FORMAT,
        }
    }
}

/// Everything that steers decisions, recorded so that every resume of the run decides
/// the same way, whatever the host's options are by then. Built from [`Default`] with
/// the `with_*` setters.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct RunOptions {
    /// Restarts in a row, with no committed outcome between them, that end the run: the
    /// take that would resume the run for the `restart_limit`-th time in a row ends it
    /// instead. So 1 ends a run at its first restart, and 2 allows one retry. A resume
    /// after [`suspend`](crate::DurableAgent::suspend) is not a restart (design note,
    /// section 6).
    pub restart_limit: u32,
    /// For model errors Rig marks retryable.
    pub model_retry: RetryPolicy,
    /// Replay class overrides, by tool name.
    pub tool_replay: BTreeMap<String, ToolReplay>,
}

impl RunOptions {
    /// The same options with `restart_limit`.
    #[must_use]
    pub fn with_restart_limit(mut self, restart_limit: u32) -> Self {
        self.restart_limit = restart_limit;
        self
    }

    /// The same options with `model_retry`.
    #[must_use]
    pub fn with_model_retry(mut self, model_retry: RetryPolicy) -> Self {
        self.model_retry = model_retry;
        self
    }

    /// The same options with calls to the tool `name` given the replay class `replay`,
    /// whatever its annotations say.
    #[must_use]
    pub fn with_tool_replay(mut self, name: impl Into<String>, replay: ToolReplay) -> Self {
        self.tool_replay.insert(name.into(), replay);
        self
    }
}

impl Default for RunOptions {
    /// `restart_limit` 5, the default [`RetryPolicy`], no overrides.
    fn default() -> Self {
        Self {
            restart_limit: 5,
            model_retry: RetryPolicy::default(),
            tool_replay: BTreeMap::new(),
        }
    }
}

/// How a model call that failed with a retryable error is tried again. Built from
/// [`Default`] with the `with_*` setters.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct RetryPolicy {
    /// Failed attempts of one turn after which the run ends.
    pub max_attempts: u32,
    /// The wait after the first failed attempt; it doubles after each.
    pub base_delay_ms: u64,
    /// The longest wait.
    pub max_delay_ms: u64,
}

impl RetryPolicy {
    /// The same policy with `max_attempts`.
    #[must_use]
    pub fn with_max_attempts(mut self, max_attempts: u32) -> Self {
        self.max_attempts = max_attempts;
        self
    }

    /// The same policy with a first wait of `ms` milliseconds.
    #[must_use]
    pub fn with_base_delay_ms(mut self, ms: u64) -> Self {
        self.base_delay_ms = ms;
        self
    }

    /// The same policy with waits of at most `ms` milliseconds.
    #[must_use]
    pub fn with_max_delay_ms(mut self, ms: u64) -> Self {
        self.max_delay_ms = ms;
        self
    }
}

impl Default for RetryPolicy {
    /// 3 attempts, waits from 1 s up to 30 s.
    fn default() -> Self {
        Self {
            max_attempts: 3,
            base_delay_ms: 1_000,
            max_delay_ms: 30_000,
        }
    }
}

/// Written first by every driver that takes over a run with no `RunFinished`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct RunResumed {
    /// The lease owner that took the run.
    pub owner: String,
    /// The lease epoch of the take.
    pub epoch: u64,
}

/// Written last by `suspend`: the run was stopped on purpose.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct RunSuspended {}

/// The intent of a model call.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct ModelCallStarted {
    /// `AgentRunStep::CallModel.turn`.
    pub turn: u32,
    /// 1, 2, ... within the turn.
    pub attempt: u32,
    /// The model the call goes to.
    pub model: ModelRef,
    /// The exact request. `Some` on attempt 1; `None` on a later attempt, which sends
    /// attempt 1's request again.
    pub request: Option<PreparedRequest>,
}

/// The model call returned.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct ModelCallFinished {
    /// The call's turn.
    pub turn: u32,
    /// The call's attempt.
    pub attempt: u32,
    /// What the call returned.
    pub outcome: ModelOutcome,
}

/// What a model call returned.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum ModelOutcome {
    /// A whole reply, fed to `AgentRun::model_response`.
    Answered(ModelTurn),
    /// A streamed reply, fed to `record_streamed_completion_call`, then `streamed_turn`.
    Streamed(StreamedAnswer),
    /// The call returned an error.
    Failed(ErrorReport),
}

/// A streamed reply, as the stream assembled it.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct StreamedAnswer {
    /// The reply's token usage.
    pub usage: Usage,
    /// The response and transport ids the reply reported.
    pub identity: ResponseIdentity,
    /// Why the reply ended, when the provider said.
    pub finish_reason: Option<FinishReason>,
    /// The provider's own response document.
    pub raw: serde_json::Value,
    /// The assembled turn; carries `cut_off`.
    pub turn: StreamedTurn,
}

/// Closes a model call that did not return: the process stopped during it (written by
/// resume), or `suspend` stopped it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct ModelCallInterrupted {
    /// The call's turn.
    pub turn: u32,
    /// The call's attempt.
    pub attempt: u32,
}

/// The intent of a tool call.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct ToolCallStarted {
    /// The turn of the reply that made the call.
    pub turn: u32,
    /// Position of the call in the `CallTools` list.
    pub index: u32,
    /// 1, 2, ... within the call.
    pub attempt: u32,
    /// The provider's call id (not unique within a reply).
    pub call_id: CallId,
    /// The tool's name.
    pub name: String,
    /// Raw JSON arguments, as dispatched.
    pub args: String,
    /// Decided at attempt 1, never changed after.
    pub replay: ToolReplay,
}

/// A tool call started work that outlives the call and published its handle in a
/// [`Submitted`](crate::Submitted) (design note, section 31). It follows the call's
/// intent. The call stays open: its [`LongPoll`](crate::LongPoll) is polled until the
/// work is done, and `ToolCallFinished` closes it with the result.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct ToolCallSubmitted {
    /// The call's turn.
    pub turn: u32,
    /// The call's index.
    pub index: u32,
    /// The call's attempt.
    pub attempt: u32,
    /// Finds the work again; given to the poller.
    pub handle: serde_json::Value,
    /// When the run stops waiting for the work, in Unix milliseconds on the clock.
    pub deadline_ms: u64,
}

/// The tool call returned.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct ToolCallFinished {
    /// The call's turn.
    pub turn: u32,
    /// The call's index.
    pub index: u32,
    /// The call's attempt.
    pub attempt: u32,
    /// What the call returned.
    pub outcome: ToolOutcome,
}

/// What a tool call returned.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum ToolOutcome {
    /// What the model is told: the tool's result, or the failed result made of a
    /// dispatch error.
    Returned(ToolResult),
    /// A dispatch error that ends the run. `RunFinished` follows in the same
    /// transaction.
    Fatal(ErrorReport),
}

/// Closes a tool call that did not return, or that was never run.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct ToolCallInterrupted {
    /// The call's turn.
    pub turn: u32,
    /// The call's index.
    pub index: u32,
    /// The call's attempt.
    pub attempt: u32,
    /// `Some`: the call is answered with this result and never run again.
    /// `None`: it runs again; attempt + 1's `ToolCallStarted` is in the same transaction.
    pub answer: Option<ToolResult>,
}

/// Whether a tool call may run again after a crash.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum ToolReplay {
    /// Runs again, with the same idempotency key.
    Safe,
    /// Answered "interrupted" and never run again. The call is started at most once,
    /// by the worker that recorded it, even when another worker takes the run over;
    /// but a worker frozen after recording it may start it late, after the model was
    /// told it may or may not have taken effect (design note, section 26); the call's
    /// [`FencingToken`](crate::FencingToken) lets the outside system refuse it.
    Unsafe,
}

/// The last event of a finished run.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct RunFinished {
    /// No Rig types: readable after any Rig upgrade, with
    /// [`StoredEvent::decode_summary`].
    pub summary: RunSummary,
    /// The run's answer or why it failed.
    pub outcome: Result<PromptResponse, RunFailure>,
}

/// What a finished run gave, without Rig types.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct RunSummary {
    /// Whether the run answered.
    pub ok: bool,
    /// The answer's text, or the failure's message.
    pub text: String,
    /// Input tokens of the whole run, when reported. `None` also for a run ended without
    /// a replay, at its restart limit or by `abandon`, whose tokens are not counted.
    pub input_tokens: Option<u64>,
    /// Output tokens of the whole run, when reported, and `None` as for `input_tokens`.
    pub output_tokens: Option<u64>,
}

/// Why a run failed.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct RunFailure {
    /// The class of failure.
    pub kind: FailureKind,
    /// What happened.
    pub message: String,
    /// The run's history when it failed, from `PromptError::MaxTurns` and `Cancelled`,
    /// so that a chat can go on from it. Empty when Rig gives none.
    pub history: Vec<Message>,
}

/// The class of a run's failure.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum FailureKind {
    /// A model call failed.
    Model,
    /// The run used up its turns.
    MaxTurns,
    /// The model made a tool call the run's policy fails on.
    InvalidToolCall,
    /// The answer does not fit the output schema.
    OutputSchema,
    /// A tool dispatch error ended the run.
    ToolDispatch,
    /// The run was cancelled.
    Cancelled,
    /// Too many restarts in a row.
    RestartLimit,
    /// The host abandoned the run.
    Abandoned,
    /// Anything else.
    Other,
}

/// Why a stored event does not decode.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum DecodeError {
    /// The event was written by a newer build. The run is refused and left untouched.
    ///
    /// Only [`StoredEvent::decode`] called directly returns it: a
    /// [`DurableAgent`](crate::DurableAgent) checks the formats of a run's events before
    /// decoding any, and reports a newer one as [`RunError::LogTooNew`](crate::RunError::LogTooNew).
    #[error("event {seq} has log format {format}; this build reads up to {LOG_FORMAT}")]
    TooNew {
        /// The event's seq.
        seq: Seq,
        /// The event's format.
        format: u16,
    },
    /// The event's format is one no build writes.
    #[error("event {seq} has log format {format}, which no build writes")]
    UnknownFormat {
        /// The event's seq.
        seq: Seq,
        /// The event's format.
        format: u16,
    },
    /// The stored kind and the body's `"type"` differ.
    #[error("event {seq} is stored as `{stored}` but its body is `{body}`")]
    KindMismatch {
        /// The event's seq.
        seq: Seq,
        /// The stored kind.
        stored: String,
        /// The body's kind.
        body: &'static str,
    },
    /// A `RunStarted` whose start id is not 32 lowercase hex digits.
    #[error("event {seq} has the start id {start:?}, not 32 lowercase hex digits")]
    InvalidStart {
        /// The event's seq.
        seq: Seq,
        /// The start id it holds.
        start: String,
    },
    /// The event is of a kind that its format does not have.
    #[error("event {seq} is a `{kind}`, which log format {format} does not have")]
    NotInFormat {
        /// The event's seq.
        seq: Seq,
        /// The event's kind.
        kind: String,
        /// The event's format.
        format: u16,
    },
    /// The body is not an event of this format. The JSON error is the `source()`.
    #[error("event {seq} does not decode")]
    Json {
        /// The event's seq.
        seq: Seq,
        /// The JSON error.
        source: serde_json::Error,
    },
}

impl Event {
    /// The event's kind: its `"type"` tag, one of the names in [`kind`].
    pub fn kind(&self) -> &'static str {
        match self {
            Event::RunStarted(_) => kind::RUN_STARTED,
            Event::RunResumed(_) => kind::RUN_RESUMED,
            Event::RunSuspended(_) => kind::RUN_SUSPENDED,
            Event::ModelCallStarted(_) => kind::MODEL_CALL_STARTED,
            Event::ModelCallFinished(_) => kind::MODEL_CALL_FINISHED,
            Event::ModelCallInterrupted(_) => kind::MODEL_CALL_INTERRUPTED,
            Event::ToolCallStarted(_) => kind::TOOL_CALL_STARTED,
            Event::ToolCallSubmitted(_) => kind::TOOL_CALL_SUBMITTED,
            Event::ToolCallFinished(_) => kind::TOOL_CALL_FINISHED,
            Event::ToolCallInterrupted(_) => kind::TOOL_CALL_INTERRUPTED,
            Event::RunFinished(_) => kind::RUN_FINISHED,
        }
    }

    /// Encodes the event in [`LOG_FORMAT`], stamped with `at_ms`: an event read from a
    /// log, for a test or a tool that copies or edits logs.
    pub fn encode(&self, at_ms: u64) -> Result<NewEvent, serde_json::Error> {
        Ok(NewEvent {
            format: LOG_FORMAT,
            kind: self.kind(),
            at_ms,
            body: serde_json::to_string(self)?,
        })
    }
}

/// Whether `start` is a run's start id: 32 lowercase hex digits.
pub(crate) fn is_start_id(start: &str) -> bool {
    start.len() == 32
        && start
            .bytes()
            .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

/// Checks that this build reads the event's format, without decoding it.
pub(crate) fn check_format(event: &StoredEvent) -> Result<(), DecodeError> {
    match event.format {
        0 => Err(DecodeError::UnknownFormat {
            seq: event.seq,
            format: event.format,
        }),
        f if f > LOG_FORMAT => Err(DecodeError::TooNew {
            seq: event.seq,
            format: event.format,
        }),
        _ => Ok(()),
    }
}

impl StoredEvent {
    /// Decodes the event. An event of an older format is upcast to the current structs;
    /// one of a newer format is refused with [`DecodeError::TooNew`].
    pub fn decode(&self) -> Result<Event, DecodeError> {
        check_format(self)?;
        let json = |source| DecodeError::Json {
            seq: self.seq,
            source,
        };
        // An older format is decoded with its own structs and upcast here, one version
        // at a time. Format 1 differs from format 2 only in `RunStarted`; format 2
        // differs from format 3 only in not having `ToolCallSubmitted`.
        if self.format < 3 && self.kind == kind::TOOL_CALL_SUBMITTED {
            return Err(DecodeError::NotInFormat {
                seq: self.seq,
                kind: self.kind.clone(),
                format: self.format,
            });
        }
        let event: Event = if self.format == 1 && self.kind == kind::RUN_STARTED {
            match serde_json::from_str(&self.body).map_err(json)? {
                EventV1::RunStarted(v1) => Event::RunStarted(v1.into()),
            }
        } else {
            serde_json::from_str(&self.body).map_err(json)?
        };
        if event.kind() != self.kind {
            return Err(DecodeError::KindMismatch {
                seq: self.seq,
                stored: self.kind.clone(),
                body: event.kind(),
            });
        }
        if let Event::RunStarted(started) = &event
            && !is_start_id(&started.start)
        {
            return Err(DecodeError::InvalidStart {
                seq: self.seq,
                start: started.start.clone(),
            });
        }
        Ok(event)
    }

    /// The summary of a `RunFinished`, read without decoding its outcome, which holds
    /// Rig types. `None` for any other kind.
    pub fn decode_summary(&self) -> Result<Option<RunSummary>, DecodeError> {
        if self.kind != kind::RUN_FINISHED {
            return Ok(None);
        }
        check_format(self)?;

        #[derive(Deserialize)]
        struct SummaryOnly {
            summary: RunSummary,
        }

        let only: SummaryOnly =
            serde_json::from_str(&self.body).map_err(|source| DecodeError::Json {
                seq: self.seq,
                source,
            })?;
        Ok(Some(only.summary))
    }
}

#[cfg(test)]
mod tests;
