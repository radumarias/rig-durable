//! The tool step (design note, section 7): read the call's attempts from the log, or run
//! the call live with its replay class fixed and its idempotency key in its context.

use std::sync::Arc;

use rig_agent::run::{AgentRun, ExecCall};
use rig_agent::tool::ToolCatalog;
use rig_core::completion::ToolDefinition;
use rig_core::error::ErrorKind;
use rig_core::tool::feedback::unknown_tool_feedback;
use rig_core::tool::{ToolErrorKind, ToolExecutionError, ToolResult};

use super::log::ToolEnd;
use super::{Stop, Take, small};
use crate::error::{failure, failure_of};
use crate::event::{
    Event, FailureKind, RunOptions, ToolCallFinished, ToolCallInterrupted, ToolCallStarted,
    ToolOutcome, ToolReplay,
};
use crate::id::IdempotencyKey;
use crate::storage::Storage;

/// The replay class of a call to `name`, fixed at attempt 1: the run's
/// `options.tool_replay` override when it has one, which wins both ways so that a host
/// can demote a tool whose annotations it does not trust; else `Safe` if the tool's
/// definition in the turn's request says `read_only_hint` or `idempotent_hint`; else
/// `Unsafe`.
pub(crate) fn replay_class(
    options: &RunOptions,
    name: &str,
    tools: &[Arc<ToolDefinition>],
) -> ToolReplay {
    if let Some(replay) = options.tool_replay.get(name) {
        return *replay;
    }
    let idempotent = tools
        .iter()
        .find(|tool| tool.name.as_str() == name)
        .is_some_and(|tool| tool.annotations.idempotent());
    if idempotent {
        ToolReplay::Safe
    } else {
        ToolReplay::Unsafe
    }
}

/// The answer to a call that may have run and is not run again (design note, section
/// 7).
pub(crate) fn interrupted(name: &str) -> ToolResult {
    ToolResult::failed(
        ToolExecutionError::new(ToolErrorKind::Other, "interrupted").with_model_feedback(format!(
            "The app stopped while `{name}` was running. It may or may not have taken effect, \
             and it was not run again. Check before trying again."
        )),
    )
}

/// The answer to a call of a tool that is not registered now: Rig's own answer for a
/// tool missing from the turn's catalog.
pub(crate) fn unavailable(name: &str, catalog: &ToolCatalog) -> ToolResult {
    ToolResult::failed(
        ToolExecutionError::not_found(format!("no tool named `{name}` is registered"))
            .with_model_feedback(unknown_tool_feedback(name, catalog.names())),
    )
}

impl<S: Storage> Take<'_, S> {
    /// Runs the call at `index` of the current `CallTools` and returns the result the
    /// model is told, as committed.
    pub(super) async fn tool_step(
        &mut self,
        run: &AgentRun,
        index: u32,
        call: &ExecCall,
    ) -> Result<ToolResult, Stop> {
        // The batch's turn stays put until every call is answered.
        let turn = small(run.turn(), "turn")?;
        loop {
            // Read the call's attempts from the log; none means live.
            if let Some(last) = self.writer.log.tool_attempts(turn, index).last() {
                return match last.end {
                    Some(ToolEnd::Finished(ToolOutcome::Returned(result))) => Ok(result.clone()),
                    Some(ToolEnd::Interrupted(Some(answer))) => Ok(answer.clone()),
                    // Only a resume finds an open call, or one to run again (D-07); a
                    // fatal outcome is always followed by `RunFinished`.
                    _ => Err(Stop::internal(format!(
                        "tool call {turn}/{index}/{} is open in a run this take started",
                        last.started.attempt
                    ))),
                };
            }
            self.live_tool_call(run, turn, index, call).await?;
        }
    }

    /// Runs attempt 1 of a call under the commit rule.
    async fn live_tool_call(
        &mut self,
        run: &AgentRun,
        turn: u32,
        index: u32,
        call: &ExecCall,
    ) -> Result<(), Stop> {
        let request = self
            .writer
            .log
            .request(turn)
            .ok_or_else(|| Stop::internal(format!("turn {turn} has no recorded request")))?;
        let name = call.name().as_str().to_owned();
        let replay = replay_class(&self.started.options, &name, &request.request.tools);
        // The turn's catalog: the tools its request advertised, as registered now
        // (design note, section 2.2).
        let names: Vec<String> = request.policy.executable().iter().cloned().collect();
        let catalog = self
            .agent
            .tool_server_handle()
            .snapshot_with_dynamic(&names);
        let started = Event::ToolCallStarted(ToolCallStarted {
            turn,
            index,
            attempt: 1,
            call_id: call.id().clone(),
            name: name.clone(),
            args: call.tool_call().function.arguments_json(),
            replay,
        });
        let Some(tool) = catalog.get(&name) else {
            // Not registered now: answered "unavailable", never run.
            let answer = unavailable(&name, &catalog);
            return self
                .commit(vec![
                    started,
                    Event::ToolCallInterrupted(ToolCallInterrupted {
                        turn,
                        index,
                        attempt: 1,
                        answer: Some(answer),
                    }),
                ])
                .await;
        };
        let key = tool.key().clone();
        drop(catalog);

        // Before the intent: a failure here is not the effect's.
        let mut context = self.context.clone();
        context
            .insert(IdempotencyKey {
                run: self.writer.run.clone(),
                turn,
                index,
            })
            .map_err(|error| {
                Stop::run(
                    FailureKind::Other,
                    format!("the idempotency key cannot be put in the tool context: {error}"),
                )
            })?;

        self.commit(vec![started]).await?;
        let (name, args) = match self.writer.log.tool_attempts(turn, index).last() {
            Some(attempt) => (attempt.started.name.clone(), attempt.started.args.clone()),
            None => return Err(Stop::internal("a committed tool intent is not in the log")),
        };
        // The handler under the registration's key now. Rig's driver runs the handler
        // its catalog pinned; they differ only if the key was replaced meanwhile, and
        // then this dispatch fails as `HandlerUnavailable` (design note, section 24).
        let answer = match self.agent.handlers().bind(&key) {
            Ok(handle) => handle.call(name, args, context).await,
            Err(report) => Err(report),
        };
        // Rig's own mapping of dispatch errors (rig-agent, `agent/engine.rs`).
        let result = match answer {
            Ok(answer) => answer.result,
            Err(report) if report.kind == ErrorKind::Denied => {
                ToolResult::failed(report.refused().into())
            }
            Err(report)
                if matches!(
                    report.kind,
                    ErrorKind::HandlerUnavailable | ErrorKind::Divergence
                ) =>
            {
                let failure = failure(FailureKind::ToolDispatch, report.to_string());
                return Err(Stop::ends(failure, Some(fatal(turn, index, report))));
            }
            Err(report) if report.kind == ErrorKind::Cancelled => {
                let failure = failure_of(run.cancel_error(report.message.clone()));
                return Err(Stop::ends(failure, Some(fatal(turn, index, report))));
            }
            Err(report) => ToolResult::failed(report.into()),
        };
        self.commit(vec![Event::ToolCallFinished(ToolCallFinished {
            turn,
            index,
            attempt: 1,
            outcome: ToolOutcome::Returned(result),
        })])
        .await
    }
}

/// The outcome of a dispatch error that ends the run; `RunFinished` follows it in the
/// same transaction.
fn fatal(turn: u32, index: u32, report: rig_core::error::ErrorReport) -> Event {
    Event::ToolCallFinished(ToolCallFinished {
        turn,
        index,
        attempt: 1,
        outcome: ToolOutcome::Fatal(report),
    })
}

#[cfg(test)]
mod tests {
    use rig_core::completion::ToolAnnotations;
    use rig_core::message::ToolName;
    use serde_json::json;

    use super::*;

    fn tool(name: &str, annotations: ToolAnnotations) -> Arc<ToolDefinition> {
        let mut definition =
            ToolDefinition::new(ToolName::new(name).unwrap(), "", json!({"type": "object"}));
        definition.annotations = annotations;
        Arc::new(definition)
    }

    #[test]
    fn replay_class_reads_annotations_and_overrides_win_both_ways() {
        let tools = [
            tool("read", ToolAnnotations::default().with_read_only(true)),
            tool("idem", ToolAnnotations::default().with_idempotent(true)),
            tool("write", ToolAnnotations::default()),
            tool("no", ToolAnnotations::default().with_idempotent(false)),
        ];
        let mut options = RunOptions::default();
        assert_eq!(replay_class(&options, "read", &tools), ToolReplay::Safe);
        assert_eq!(replay_class(&options, "idem", &tools), ToolReplay::Safe);
        assert_eq!(replay_class(&options, "write", &tools), ToolReplay::Unsafe);
        assert_eq!(replay_class(&options, "no", &tools), ToolReplay::Unsafe);
        assert_eq!(
            replay_class(&options, "missing", &tools),
            ToolReplay::Unsafe
        );

        options.tool_replay.insert("write".into(), ToolReplay::Safe);
        options
            .tool_replay
            .insert("read".into(), ToolReplay::Unsafe);
        assert_eq!(replay_class(&options, "write", &tools), ToolReplay::Safe);
        assert_eq!(replay_class(&options, "read", &tools), ToolReplay::Unsafe);
    }
}
