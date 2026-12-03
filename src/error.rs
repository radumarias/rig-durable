//! The errors of [`DurableAgent`](crate::DurableAgent), and how Rig's errors become a
//! run's [`RunFailure`] (design note, section 6).

use rig_agent::run::PromptError;
use rig_core::completion::ModelRef;
use rig_core::effect::HandlerKey;
use rig_core::error::ErrorReport;

use crate::event::{DecodeError, FailureKind, RunFailure, Versions};
use crate::id::Seq;
use crate::storage::StorageError;

/// Why a run returned without an answer.
///
/// [`Failed`](Self::Failed) means the run ended: its `RunFinished` is in the log. Every
/// other variant is an error about the host, and the run stays open.
///
/// A wrapped error, such as a storage backend's, is the `source()` and is not repeated
/// in the message: print the chain (`anyhow`'s `{:#}`, or walk `source()`) to see it.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum RunError {
    /// The run ended without an answer. Its `RunFinished { Err }` is in the log.
    #[error("the run failed: {}", .0.message)]
    Failed(RunFailure),
    /// `start` or `stream` of a run id whose log holds another prompt or history.
    /// Nothing was written.
    #[error("the run id is already used by another run")]
    RunIdReused,
    /// `resume` or `abandon` of a run id whose log has no event. Nothing was written.
    #[error("no run has this id")]
    NotFound,
    /// The run is being driven by this [`DurableAgent`](crate::DurableAgent) already.
    #[error("the run is being driven in this process")]
    Busy,
    /// [`DurableAgent::suspend`](crate::DurableAgent::suspend) stopped the run. It is
    /// open, and `resume` continues it. From `abandon`, the suspend ended its wait for
    /// the lease, and nothing was written.
    #[error("the run was suspended")]
    Suspended,
    /// The run parked itself: a submitted tool call's poller said the work will not be
    /// done for `retry_after_ms`, longer than
    /// [`DurableOptions::park_after_ms`](crate::DurableOptions::park_after_ms) (design
    /// note, section 31). `RunSuspended` is the log's last event and the lease is
    /// released. The run is open: resume it after `retry_after_ms`, or when the host
    /// learns that the work is done. A resume before then polls once and parks again,
    /// adding a `RunResumed` and a `RunSuspended` to the log.
    #[error("the run is waiting for submitted work; resume it in {retry_after_ms} ms")]
    Parked {
        /// How long until the work is worth polling again.
        retry_after_ms: u64,
    },
    /// The log does not match the run that this build replays from it: the next
    /// recorded event is not the step the machine asks for, events are left over, or
    /// the log breaks its grammar. The log is damaged, or was written by a build whose
    /// machine behaves differently. Only the take's `RunResumed` was written; the run
    /// stays open, and the host may leave it or abandon it.
    #[error("the log diverges at event {seq}: expected {expected}, found {found}")]
    Divergence {
        /// The recorded event that does not match.
        seq: Seq,
        /// What this build expected there.
        expected: String,
        /// What the log holds.
        found: String,
    },
    /// The run was written by other versions, and its log does not decode or replay
    /// in this build. The host may abandon it.
    #[error("the run was written by rig-durable {} with rig-agent {} and cannot go on in this build", .written_by.rig_durable, .written_by.rig_agent)]
    Incompatible {
        /// The versions recorded in the run's `RunStarted`.
        written_by: Versions,
        /// The divergence or decode error; also the `source()`.
        #[source]
        cause: Box<RunError>,
    },
    /// An event was written by a newer build. Nothing was written, and the run is
    /// left as it is for that build to read. The formats are checked before anything is
    /// decoded, so a too-new event is this, never [`DecodeError::TooNew`] inside
    /// [`RunError::Decode`].
    #[error("event {seq} has log format {format}, newer than this build reads")]
    LogTooNew {
        /// The event's seq.
        seq: Seq,
        /// The event's format.
        format: u16,
    },
    /// The agent's model is not the run's: its label differs from the one recorded in
    /// `RunStarted`. Nothing was written.
    #[error("the run's model is `{recorded}`, the agent's is `{current}`")]
    ModelChanged {
        /// The model recorded in the run.
        recorded: ModelRef,
        /// The agent's model now.
        current: ModelRef,
    },
    /// [`DurableAgent::fork`](crate::DurableAgent::fork) cannot fork its source before
    /// this turn: a replay of the source does not reach turn `turn`'s model call with
    /// every earlier call answered. The source ends before it, has a call open before
    /// it, or never gets there. Nothing was written.
    #[error("the run cannot be forked before turn {turn}")]
    ForkPoint {
        /// The turn asked for.
        turn: u32,
    },
    /// Another worker took the run's lease: a renewal found it taken, or an append was
    /// refused. This take wrote nothing after the takeover, and the run is that
    /// worker's now. The take may have committed the run's `RunFinished` just before
    /// it learned of the takeover; `start` or `resume` then returns the recorded
    /// outcome.
    #[error("the run's lease was taken by another worker")]
    LeaseLost,
    /// The storage failed. Never [`StorageError::Fenced`], which is
    /// [`RunError::LeaseLost`].
    #[error(transparent)]
    Storage(StorageError),
    /// An event does not encode. Nothing was written.
    #[error("an event does not encode")]
    Encode(#[source] serde_json::Error),
    /// An event does not decode. When the event was about to be written, nothing was.
    #[error(transparent)]
    Decode(DecodeError),
    /// The agent's model is not served by its handler table. Nothing was written.
    #[error("the agent's model is not served")]
    ModelUnavailable(#[source] Box<ErrorReport>),
    /// Rig gave a step or a stream event that this build does not know (Rig's enum is
    /// `#[non_exhaustive]`).
    #[error("Rig gave a step this build of rig-durable does not know")]
    UnknownRigStep,
    /// A broken invariant: a storage answer no backend may give.
    #[error("internal error: {0}")]
    Internal(String),
}

impl RunError {
    /// `self` as [`RunError::Incompatible`] when it is a decode error or a divergence
    /// and the run was written by other versions than this build's.
    pub(crate) fn written_by(self, versions: Option<&Versions>) -> Self {
        match versions {
            Some(versions)
                if *versions != Versions::current()
                    && matches!(self, RunError::Decode(_) | RunError::Divergence { .. }) =>
            {
                RunError::Incompatible {
                    written_by: versions.clone(),
                    cause: Box::new(self),
                }
            }
            _ => self,
        }
    }
}

impl From<StorageError> for RunError {
    /// [`StorageError::Fenced`] is [`RunError::LeaseLost`]; every other storage error is
    /// [`RunError::Storage`].
    fn from(error: StorageError) -> Self {
        match error {
            StorageError::Fenced => RunError::LeaseLost,
            other => RunError::Storage(other),
        }
    }
}

/// Why [`DurableAgent::new`](crate::DurableAgent::new) refused an agent (design note,
/// section 2.4).
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum BuildError {
    /// The agent has `AgentHook`s, which only Rig's own driver can run.
    #[error("the agent has hooks, which rig-durable cannot run: {0:?}")]
    Hooks(Vec<String>),
    /// The agent has dynamic context, which only Rig's own driver can retrieve.
    #[error("the agent has dynamic context, which rig-durable cannot record: {0:?}")]
    DynamicContext(Vec<HandlerKey>),
}

/// `error`'s message, then the message of each of its sources, joined by ": ": the whole
/// cause as one line, for a message recorded in the log.
pub(crate) fn chain(error: &dyn std::error::Error) -> String {
    let mut line = error.to_string();
    let mut source = error.source();
    while let Some(cause) = source {
        line.push_str(": ");
        line.push_str(&cause.to_string());
        source = cause.source();
    }
    line
}

/// The run's failure for an error of Rig's machine. `MaxTurns` and `Cancelled` keep the
/// history they carry.
pub(crate) fn failure_of(error: PromptError) -> RunFailure {
    let message = error.to_string();
    let (kind, history) = match error {
        PromptError::MaxTurns { chat_history, .. } => (FailureKind::MaxTurns, chat_history),
        PromptError::Cancelled { chat_history, .. } => (FailureKind::Cancelled, chat_history),
        PromptError::OutputSchemaMismatch { .. } => (FailureKind::OutputSchema, Vec::new()),
        PromptError::UnknownToolCall { .. } => (FailureKind::InvalidToolCall, Vec::new()),
        PromptError::Provider(_) | PromptError::Report(_) => (FailureKind::Model, Vec::new()),
        _ => (FailureKind::Other, Vec::new()),
    };
    RunFailure {
        kind,
        message,
        history,
    }
}

/// A failure of `kind` with `message` and no history.
pub(crate) fn failure(kind: FailureKind, message: impl Into<String>) -> RunFailure {
    RunFailure {
        kind,
        message: message.into(),
        history: Vec::new(),
    }
}

#[cfg(test)]
mod tests {
    use rig_core::completion::Message;
    use rig_core::error::{ErrorKind, ProviderError};

    use super::*;

    #[test]
    fn prompt_errors_map_to_failure_kinds() {
        let history = vec![Message::user("hi"), Message::assistant("hello")];

        let max = failure_of(PromptError::MaxTurns {
            max_turns: 2,
            chat_history: history.clone(),
            prompt: Message::user("hi"),
        });
        assert_eq!(max.kind, FailureKind::MaxTurns);
        assert_eq!(max.history, history);
        assert_eq!(max.message, "reached the max turns limit of 2");

        let cancelled = failure_of(PromptError::cancelled(history.clone(), "stop"));
        assert_eq!(cancelled.kind, FailureKind::Cancelled);
        assert_eq!(cancelled.history, history);

        let unknown = failure_of(PromptError::UnknownToolCall {
            tool_name: "nope".into(),
            available_tools: vec![],
            allowed_tools: vec![],
            chat_history: history.clone(),
        });
        assert_eq!(unknown.kind, FailureKind::InvalidToolCall);
        assert!(unknown.history.is_empty());

        let provider = failure_of(PromptError::Provider(ProviderError::Provider(
            "down".into(),
        )));
        assert_eq!(provider.kind, FailureKind::Model);
        let report = failure_of(PromptError::Report(ErrorReport::new(
            ErrorKind::Internal,
            "broken",
        )));
        assert_eq!(report.kind, FailureKind::Model);
        assert_eq!(report.message, "broken");
    }

    #[test]
    fn fenced_is_lease_lost() {
        assert!(matches!(
            RunError::from(StorageError::Fenced),
            RunError::LeaseLost
        ));
        assert!(matches!(
            RunError::from(StorageError::NotFinished),
            RunError::Storage(StorageError::NotFinished)
        ));
    }
}
