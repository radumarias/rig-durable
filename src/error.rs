//! The errors of [`DurableAgent`](crate::DurableAgent), and how Rig's errors become a
//! run's [`RunFailure`] (design note, section 6).

use rig_agent::run::PromptError;
use rig_core::effect::HandlerKey;
use rig_core::error::ErrorReport;

use crate::event::{DecodeError, FailureKind, RunFailure};
use crate::storage::StorageError;

/// Why a run returned without an answer.
///
/// [`Failed`](Self::Failed) means the run ended: its `RunFinished` is in the log. Every
/// other variant is an error about the host, and the run stays open.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum RunError {
    /// The run ended without an answer. Its `RunFinished { Err }` is in the log.
    #[error("the run failed: {}", .0.message)]
    Failed(RunFailure),
    /// `start` of a run id whose log already has events. Nothing was written.
    #[error("the run id is already used by another run")]
    RunIdReused,
    /// The run is being driven by this [`DurableAgent`](crate::DurableAgent) already.
    #[error("the run is being driven in this process")]
    Busy,
    /// Another worker took the run's lease, and the append was refused. The run is
    /// that worker's now.
    #[error("the run's lease was taken by another worker")]
    LeaseLost,
    /// The storage failed.
    #[error(transparent)]
    Storage(StorageError),
    /// An event does not encode. Nothing was written.
    #[error("an event does not encode: {0}")]
    Encode(#[source] serde_json::Error),
    /// An event does not decode. When the event was about to be written, nothing was.
    #[error(transparent)]
    Decode(DecodeError),
    /// The agent's model is not served by its handler table. Nothing was written.
    #[error("the agent's model is not served: {0}")]
    ModelUnavailable(Box<ErrorReport>),
    /// Rig gave a step or a stream event that this build does not know (Rig's enum is
    /// `#[non_exhaustive]`).
    #[error("Rig gave a step this build of rig-durable does not know")]
    UnknownRigStep,
    /// A broken invariant: a storage answer no backend may give, or a log state only a
    /// resume can produce.
    #[error("internal error: {0}")]
    Internal(String),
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
