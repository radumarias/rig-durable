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
use super::{Stop, Take, Waited, small};
use crate::error::{RunError, failure, failure_of};
use crate::event::{
    Event, FailureKind, RunOptions, ToolCallFinished, ToolCallInterrupted, ToolCallStarted,
    ToolOutcome, ToolReplay,
};
use crate::id::{FencingToken, IdempotencyKey};
use crate::long::Submitted;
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
    ///
    /// A recorded result is fed back and nothing runs. A recorded call left open by a
    /// stopped process is closed by its replay class (design note, section 7): an
    /// `Unsafe` one is answered "interrupted" and never run again; a `Safe` one runs
    /// again with the same key, or is answered "unavailable" when its tool is gone.
    pub(super) async fn tool_step(
        &mut self,
        run: &AgentRun,
        index: u32,
        call: &ExecCall,
    ) -> Result<ToolResult, Stop> {
        // The batch's turn stays put until every call is answered.
        let turn = small(run.turn(), "turn")?;
        let args = call.tool_call().function.arguments_json();
        self.writer
            .log
            .enter_tool(turn, index, call.name().as_str(), &args)
            .map_err(Stop::Host)?;
        loop {
            // Read the call's attempts from the log; none means live.
            let open = match self.writer.log.tool_attempts(turn, index).last() {
                None => None,
                Some(last) => match last.end {
                    Some(ToolEnd::Finished(ToolOutcome::Returned(result))) => {
                        return Ok(result.clone());
                    }
                    Some(ToolEnd::Interrupted(Some(answer))) => return Ok(answer.clone()),
                    None => Some((last.started.clone(), last.submitted.cloned())),
                    // The grammar refuses both in an open log: a fatal outcome is always
                    // followed by `RunFinished`, and the next attempt's intent follows
                    // `answer: None` in its transaction.
                    Some(ToolEnd::Finished(ToolOutcome::Fatal(_)) | ToolEnd::Interrupted(None)) => {
                        return Err(Stop::internal(format!(
                            "tool call {turn}/{index}/{} has no answer to replay",
                            last.started.attempt
                        )));
                    }
                },
            };
            // A dry replay stops before a call it would run or close.
            self.not_dry()?;
            match open {
                // A handle is committed: the work is polled, whatever the call's class
                // (design note, section 31).
                Some((open, Some(submitted))) => match self.pollers.get(&open.name).cloned() {
                    Some(poller) => self.wait_for(&open.name, submitted, poller).await?,
                    None => {
                        self.commit(vec![Event::ToolCallInterrupted(ToolCallInterrupted {
                            turn,
                            index,
                            attempt: open.attempt,
                            answer: Some(Self::no_poller(&open.name)),
                        })])
                        .await?;
                    }
                },
                None => {
                    // Suspended before a new intent: nothing more runs.
                    if self.watch.suspending() {
                        return Err(Stop::Suspend(None));
                    }
                    self.live_tool_call(run, turn, index, call, None).await?;
                }
                Some((open, None)) if open.replay == ToolReplay::Unsafe => {
                    self.commit(vec![Event::ToolCallInterrupted(ToolCallInterrupted {
                        turn,
                        index,
                        attempt: open.attempt,
                        answer: Some(interrupted(&open.name)),
                    })])
                    .await?;
                }
                // Run again, as the continuation of the interrupted call: not a point
                // where `suspend` stops the run before it starts.
                Some((open, None)) => {
                    self.live_tool_call(run, turn, index, call, Some(open))
                        .await?
                }
            }
        }
    }

    /// Runs one attempt of a call under the commit rule. `rerun` is the open attempt of
    /// a `Safe` call that a stopped process left: its close goes in the transaction of
    /// the next attempt's intent, which repeats it. Without it this is attempt 1, with
    /// the replay class fixed from the run's options and the turn's tool definitions.
    async fn live_tool_call(
        &mut self,
        run: &AgentRun,
        turn: u32,
        index: u32,
        call: &ExecCall,
        rerun: Option<ToolCallStarted>,
    ) -> Result<(), Stop> {
        let (_, request) = self
            .writer
            .log
            .request(turn)
            .ok_or_else(|| Stop::internal(format!("turn {turn} has no recorded request")))?;
        // The turn's catalog: the tools its request advertised, as registered now
        // (design note, section 2.2).
        let names: Vec<String> = request.policy.executable().iter().cloned().collect();
        let started = match &rerun {
            Some(open) => ToolCallStarted {
                attempt: open.attempt + 1,
                ..open.clone()
            },
            None => {
                let name = call.name().as_str().to_owned();
                ToolCallStarted {
                    turn,
                    index,
                    attempt: 1,
                    call_id: call.id().clone(),
                    replay: replay_class(&self.started.options, &name, &request.request.tools),
                    name,
                    args: call.tool_call().function.arguments_json(),
                }
            }
        };
        let attempt = started.attempt;
        let catalog = self
            .agent
            .tool_server_handle()
            .snapshot_with_dynamic(&names);
        let Some(tool) = catalog.get(&started.name) else {
            // Not registered now: answered "unavailable", never run.
            let answer = unavailable(&started.name, &catalog);
            let events = match &rerun {
                Some(open) => vec![Event::ToolCallInterrupted(ToolCallInterrupted {
                    turn,
                    index,
                    attempt: open.attempt,
                    answer: Some(answer),
                })],
                None => vec![
                    Event::ToolCallStarted(started),
                    Event::ToolCallInterrupted(ToolCallInterrupted {
                        turn,
                        index,
                        attempt,
                        answer: Some(answer),
                    }),
                ],
            };
            return self.commit(events).await;
        };
        let key = tool.key().clone();
        drop(catalog);

        // Before the intent: a failure here is not the effect's.
        let mut context = self.context.clone();
        let idempotency = IdempotencyKey::new(
            self.writer.run.clone(),
            self.started.start.clone(),
            turn,
            index,
        );
        let token = FencingToken::new(
            self.writer.run.clone(),
            self.started.start.clone(),
            self.writer.fence.epoch,
        );
        // An MCP tool sends them to its server in the request's `_meta` (design note,
        // section 29).
        #[cfg(all(feature = "mcp", not(target_arch = "wasm32")))]
        let meta = crate::mcp::put_meta(&mut context, &idempotency, &token);
        #[cfg(not(all(feature = "mcp", not(target_arch = "wasm32"))))]
        let meta = Ok::<(), rig_core::tool::ToolContextError>(());
        meta.and_then(|_| context.insert(idempotency))
            .and_then(|_| context.insert(token))
            .map_err(|error| {
                Stop::run(
                    FailureKind::Other,
                    format!(
                        "the idempotency key or the fencing token cannot be put in the tool \
                         context: {error}"
                    ),
                )
            })?;

        let close = rerun.map(|open| {
            Event::ToolCallInterrupted(ToolCallInterrupted {
                turn,
                index,
                attempt: open.attempt,
                answer: None,
            })
        });
        self.commit(
            close
                .into_iter()
                .chain([Event::ToolCallStarted(started)])
                .collect(),
        )
        .await?;
        let (name, args) = match self.writer.log.tool_attempts(turn, index).last() {
            Some(attempt) => (attempt.started.name.clone(), attempt.started.args.clone()),
            None => return Err(Stop::internal("a committed tool intent is not in the log")),
        };
        // The handler under the registration's key now. Rig's driver runs the handler
        // its catalog pinned; they differ only if the key was replaced meanwhile, and
        // then this dispatch fails as `HandlerUnavailable` (design note, section 24).
        let tool_name = name.clone();
        let answer = match self.agent.handlers().bind(&key) {
            Ok(handle) => {
                // A running tool may finish within the grace period of a `suspend`;
                // past it, it is dropped and nothing more is written, as in a crash
                // (design note, section 14).
                let watch = self.watch.clone();
                match watch.run(handle.call(name, args, context), true).await {
                    Waited::Done(answer) => answer,
                    Waited::Suspended => return Err(Stop::Host(RunError::Suspended)),
                }
            }
            Err(report) => Err(report),
        };
        // Rig's own mapping of dispatch errors (rig-agent, `agent/engine.rs`).
        let result = match answer {
            // A tool that started long work publishes its handle (design note, section
            // 31).
            Ok(answer) => match answer.context.result::<Submitted>() {
                Ok(None) => answer.result,
                Ok(Some(submitted)) => {
                    return self
                        .submitted(
                            turn,
                            index,
                            attempt,
                            &tool_name,
                            answer.result,
                            Ok(submitted),
                        )
                        .await;
                }
                Err(error) => {
                    return self
                        .submitted(turn, index, attempt, &tool_name, answer.result, Err(error))
                        .await;
                }
            },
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
                return Err(Stop::ends(
                    failure,
                    Some(fatal(turn, index, attempt, report)),
                ));
            }
            Err(report) if report.kind == ErrorKind::Cancelled => {
                let failure = failure_of(run.cancel_error(report.message.clone()));
                return Err(Stop::ends(
                    failure,
                    Some(fatal(turn, index, attempt, report)),
                ));
            }
            Err(report) => ToolResult::failed(report.into()),
        };
        self.commit(vec![Event::ToolCallFinished(ToolCallFinished {
            turn,
            index,
            attempt,
            outcome: ToolOutcome::Returned(result),
        })])
        .await
    }
}

/// The outcome of a dispatch error that ends the run; `RunFinished` follows it in the
/// same transaction.
fn fatal(turn: u32, index: u32, attempt: u32, report: rig_core::error::ErrorReport) -> Event {
    Event::ToolCallFinished(ToolCallFinished {
        turn,
        index,
        attempt,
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
