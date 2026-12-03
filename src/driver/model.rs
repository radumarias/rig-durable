//! The model step (design note, section 6): read the turn's attempts from the log, feed a
//! recorded answer to the machine, or run the next attempt live, unary or streamed. A
//! recorded step is first checked against the machine: its request's history must be
//! the machine's.

use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;

use futures::{FutureExt, StreamExt};
use rig_agent::run::{
    AgentRun, InvalidToolCallAction, ModelTurn, ModelTurnOutcome, PreparedRequest,
    StreamedResolution, StreamedTurnAssembler, StreamedTurnEvent, UnhandledInvalidToolCall,
    prepare_request,
};
use rig_core::completion::Message;
use rig_core::error::ErrorReport;
use rig_core::json_utils::to_canonical_string;
use rig_core::message::AssistantContent;
use rig_core::streaming::{Item, Part, StreamEvent};

use super::log::ModelEnd;
use super::unforce::unforce_output_tool;
use super::{Stop, Take, Waited, small};
use crate::agent::Progress;
use crate::error::RunError;
use crate::event::{
    Event, FailureKind, ModelCallFinished, ModelCallInterrupted, ModelCallStarted, ModelOutcome,
    RetryPolicy, StreamedAnswer,
};
use crate::storage::Storage;

/// What the log says to do next for a turn's model call.
enum Next {
    /// Run this attempt live, after waiting this long. `close` closes the attempt
    /// before it, which the process stopped during, in the transaction of the new
    /// attempt's intent.
    Live {
        attempt: u32,
        wait_ms: u64,
        close: Option<ModelCallInterrupted>,
    },
    /// Feed this recorded answer to the machine. Boxed: it is large.
    Apply(Box<ModelOutcome>),
    /// End the run.
    Stop(Stop),
}

/// The wait before the attempt after `failed` failed attempts: the policy's base delay,
/// doubled after each failure, at most its maximum.
fn backoff(policy: &RetryPolicy, failed: u32) -> u64 {
    let doublings = failed.saturating_sub(1).min(63);
    policy
        .base_delay_ms
        .saturating_mul(1u64 << doublings)
        .min(policy.max_delay_ms)
}

impl<S: Storage> Take<'_, S> {
    /// Runs `AgentRunStep::CallModel` for `turn`, until the machine has the turn's answer
    /// or the run stops.
    pub(super) async fn model_step(
        &mut self,
        run: &mut AgentRun,
        turn: usize,
        prompt: Arc<Message>,
        history: Vec<Arc<Message>>,
    ) -> Result<(), Stop> {
        let recorded_turn = small(turn, "turn")?;
        if self.fork_at == Some(recorded_turn) {
            return Err(Stop::ForkPoint);
        }
        if self
            .writer
            .log
            .enter_model(recorded_turn)
            .map_err(Stop::Host)?
        {
            self.check_history(recorded_turn, &prompt, &history)?;
        }
        loop {
            match self.next_model_action(recorded_turn) {
                Next::Apply(outcome) => return self.apply(run, turn, *outcome),
                Next::Stop(stop) => return Err(stop),
                Next::Live {
                    attempt,
                    wait_ms,
                    close,
                } => {
                    self.not_dry()?;
                    if wait_ms > 0 {
                        let watch = self.watch.clone();
                        let wait = self.writer.clock.sleep(wait_ms);
                        if let Waited::Suspended = watch.run(wait, false).await {
                            return Err(Stop::Suspend(close));
                        }
                    }
                    self.live_model_attempt(run, recorded_turn, attempt, close, &prompt, &history)
                        .await?;
                }
            }
        }
    }

    /// Checks a recorded step against the machine (design note, section 6): attempt 1's
    /// request holds the preamble message `prepare_request` puts first, if any, then
    /// the history and the prompt, which must be the machine's, as canonical JSON. A
    /// request with one message more than the history and the prompt has a preamble,
    /// which is a system message; any other length diverges.
    fn check_history(
        &self,
        turn: u32,
        prompt: &Arc<Message>,
        history: &[Arc<Message>],
    ) -> Result<(), Stop> {
        let (seq, request) = self
            .writer
            .log
            .request(turn)
            .ok_or_else(|| Stop::internal(format!("turn {turn} has no recorded request")))?;
        let recorded = &request.request.chat_history;
        let skip = match recorded.len().checked_sub(history.len() + 1) {
            Some(0) => Some(0),
            Some(1) if matches!(*recorded[0], Message::System { .. }) => Some(1),
            _ => None,
        };
        let machine: Vec<&Message> = history
            .iter()
            .chain(std::iter::once(prompt))
            .map(|message| &**message)
            .collect();
        let canonical = |messages: &[&Message]| {
            serde_json::to_value(messages).map(|value| to_canonical_string(&value))
        };
        let same = match skip {
            Some(skip) => {
                let recorded: Vec<&Message> =
                    recorded[skip..].iter().map(|message| &**message).collect();
                match (canonical(&recorded), canonical(&machine)) {
                    (Ok(recorded), Ok(machine)) => recorded == machine,
                    _ => false,
                }
            }
            None => false,
        };
        if same {
            return Ok(());
        }
        Err(Stop::Host(RunError::Divergence {
            seq,
            expected: format!(
                "model_call_started turn {turn} attempt 1 whose request holds the run's \
                 history and prompt ({} messages)",
                machine.len()
            ),
            found: format!(
                "model_call_started turn {turn} attempt 1 whose request holds other messages \
                 ({} of them{})",
                recorded.len() - skip.unwrap_or(0),
                if skip == Some(1) {
                    " after the system preamble"
                } else {
                    ""
                }
            ),
        }))
    }

    /// Reads the turn's attempts from the log; none means live.
    fn next_model_action(&self, turn: u32) -> Next {
        let attempts = self.writer.log.model_attempts(turn);
        let Some(last) = attempts.last() else {
            return Next::Live {
                attempt: 1,
                wait_ms: 0,
                close: None,
            };
        };
        match &last.end {
            Some(ModelEnd::Finished(ModelOutcome::Failed(report))) => {
                let policy = &self.started.options.model_retry;
                let failed = u32::try_from(attempts.iter().filter(|a| a.failed()).count())
                    .unwrap_or(u32::MAX);
                if !report.retryable || failed >= policy.max_attempts {
                    return Next::Stop(Stop::run(FailureKind::Model, report.to_string()));
                }
                Next::Live {
                    attempt: last.attempt.saturating_add(1),
                    wait_ms: backoff(policy, failed),
                    close: None,
                }
            }
            Some(ModelEnd::Finished(outcome)) => Next::Apply(Box::new((*outcome).clone())),
            // Stopped by `suspend`: attempt 1's request is sent again at once.
            Some(ModelEnd::Interrupted) => Next::Live {
                attempt: last.attempt.saturating_add(1),
                wait_ms: 0,
                close: None,
            },
            // The process stopped during the call: it is closed, and attempt 1's request
            // is sent again at once. That counts as a restart, not against
            // `model_retry` (design note, section 6).
            None => Next::Live {
                attempt: last.attempt.saturating_add(1),
                wait_ms: 0,
                close: Some(ModelCallInterrupted {
                    turn,
                    attempt: last.attempt,
                }),
            },
        }
    }

    /// Feeds a recorded answer through the API it was recorded from (design note,
    /// section 5). Nothing is sent.
    fn apply(&self, run: &mut AgentRun, turn: usize, outcome: ModelOutcome) -> Result<(), Stop> {
        let (_, request) = self
            .writer
            .log
            .request(small(turn, "turn")?)
            .ok_or_else(|| Stop::internal(format!("turn {turn} has no recorded request")))?;
        run.advertise_tools(turn, request.request.tools.clone());
        run.set_previous_model(self.started.model.clone());
        match outcome {
            ModelOutcome::Answered(answer) => {
                let mut outcome = run.model_response(answer).map_err(Stop::prompt)?;
                while let ModelTurnOutcome::NeedsResolution(_) = outcome {
                    outcome = run
                        .resolve_unhandled_invalid_tool_call()
                        .map_err(Stop::prompt)?;
                }
                Ok(())
            }
            ModelOutcome::Streamed(answer) => {
                run.record_streamed_completion_call(
                    answer.usage,
                    answer.identity,
                    answer.finish_reason,
                    answer.raw,
                )
                .map_err(Stop::prompt)?;
                run.streamed_turn(answer.turn).map_err(Stop::prompt)
            }
            ModelOutcome::Failed(_) => Err(Stop::internal("a failed model call has no answer")),
        }
    }

    /// Runs one attempt of turn `turn`'s model call under the commit rule: its intent,
    /// after `close` in one transaction, the call, its outcome. A `suspend` during the
    /// call drops it and closes the attempt.
    async fn live_model_attempt(
        &mut self,
        run: &mut AgentRun,
        turn: u32,
        attempt: u32,
        close: Option<ModelCallInterrupted>,
        prompt: &Arc<Message>,
        history: &[Arc<Message>],
    ) -> Result<(), Stop> {
        // Attempt 1 records the request; a later attempt sends attempt 1's again.
        let request = if attempt == 1 {
            Some(self.prepare(run, prompt, history).await?)
        } else {
            None
        };
        // Suspended before a new intent, also while the request was prepared: nothing
        // more is sent.
        if self.watch.suspending() {
            return Err(Stop::Suspend(close));
        }
        let started = Event::ModelCallStarted(ModelCallStarted {
            turn,
            attempt,
            model: self.started.model.clone(),
            request,
        });
        self.commit(
            close
                .map(Event::ModelCallInterrupted)
                .into_iter()
                .chain([started])
                .collect(),
        )
        .await?;
        let request = self
            .writer
            .log
            .request(turn)
            .map(|(_, request)| request.clone())
            .ok_or_else(|| Stop::internal(format!("turn {turn} has no recorded request")))?;
        let watch = self.watch.clone();
        let call = if self.writer.progress.is_some() {
            watch.run(self.stream_reply(run, &request), false).await
        } else {
            let call = self.model.call(request.request.clone());
            match watch.run(call, false).await {
                Waited::Done(Ok(response)) => Waited::Done(Ok(ModelOutcome::Answered(
                    ModelTurn::from_policy(&response, request.policy),
                ))),
                Waited::Done(Err(report)) => Waited::Done(Ok(ModelOutcome::Failed(report))),
                Waited::Suspended => Waited::Suspended,
            }
        };
        let outcome = match call {
            Waited::Done(outcome) => outcome?,
            // The reply is dropped; its provisional items are void.
            Waited::Suspended => {
                return Err(Stop::Suspend(Some(ModelCallInterrupted { turn, attempt })));
            }
        };
        self.commit(vec![Event::ModelCallFinished(ModelCallFinished {
            turn,
            attempt,
            outcome,
        })])
        .await
    }

    /// Builds the turn's request as Rig's driver does without hooks: the turn's tool
    /// definitions, retrieved with Rig's retrieval query, and the run's spec, unforced
    /// for a model that rejects a forced tool choice. An error ends the run.
    async fn prepare(
        &self,
        run: &AgentRun,
        prompt: &Arc<Message>,
        history: &[Arc<Message>],
    ) -> Result<PreparedRequest, Stop> {
        // Rig's `retrieval_query`: the prompt's text, else the latest history message's.
        let query = prompt
            .rag_text()
            .or_else(|| history.iter().rev().find_map(|message| message.rag_text()));
        let tools = self
            .agent
            .tool_definitions(query)
            .await
            .map_err(|error| Stop::run(FailureKind::Other, error.to_string()))?;
        let capabilities = self.model.capabilities();
        let unforced = unforce_output_tool(&self.started.spec, &capabilities);
        let committed_output_tool = run.output_tool_name();
        let (spec, committed_output_tool) = match &unforced {
            Some((spec, true)) => (spec, None),
            Some((spec, false)) => (spec, committed_output_tool),
            None => (&self.started.spec, committed_output_tool),
        };
        prepare_request(
            spec,
            &capabilities,
            Message::clone(prompt),
            history,
            tools,
            committed_output_tool,
            None,
        )
        .map_err(|error| Stop::run(FailureKind::Other, error.to_string()))
    }

    /// Streams the reply, sending each item the consumer may show as
    /// [`Progress::Provisional`], as Rig's streaming driver forwards it: items of a call
    /// to a tool the turn does not allow are held until the call's end settles it.
    /// Returns the assembled turn, or `Failed` for a stream error.
    async fn stream_reply(
        &mut self,
        run: &mut AgentRun,
        request: &PreparedRequest,
    ) -> Result<ModelOutcome, Stop> {
        let mut stream = self.model.stream(request.request.clone());
        let mut assembler = StreamedTurnAssembler::new(request.policy.clone());
        let mut held: BTreeMap<Part, Vec<StreamEvent>> = BTreeMap::new();
        // Items read ahead to learn whether the stream ended; `None` is its end.
        let mut ahead = VecDeque::new();
        while let Some(item) = match ahead.pop_front() {
            Some(item) => item,
            None => stream.next().await,
        } {
            let item = match item {
                Ok(item) => item,
                Err(error) => return Ok(ModelOutcome::Failed(ErrorReport::from(&error))),
            };
            let event = match assembler.ingest(&item) {
                Ok(event) => event,
                Err(error) => return Ok(ModelOutcome::Failed(ErrorReport::from(&error))),
            };
            let mut next = Some(event);
            let mut slot = Some(item);
            while let Some(event) = next.take() {
                match event {
                    StreamedTurnEvent::EmitIngested | StreamedTurnEvent::EmitToolCallDelta => {
                        if let Some(item) = slot.take() {
                            self.writer.send(Progress::Provisional(item));
                        }
                    }
                    StreamedTurnEvent::HoldToolCall => {
                        if let Some(Item::Event(event)) = slot.take() {
                            held.entry(event.part()).or_default().push(event);
                        }
                    }
                    StreamedTurnEvent::EmitToolCall { call } => {
                        let end = match slot.take() {
                            Some(Item::Event(StreamEvent::End { part, .. })) => Some(part),
                            _ => None,
                        };
                        let replay = end.and_then(|part| held.remove(&part)).unwrap_or_default();
                        for mut event in replay {
                            if let StreamEvent::Start { name, .. } = &mut event {
                                *name = Some(call.function.name.clone());
                            }
                            self.writer.send(Progress::Provisional(Item::Event(event)));
                        }
                        if let Some(part) = end {
                            self.writer.send(Progress::Provisional(Item::Event(
                                StreamEvent::End {
                                    part,
                                    content: AssistantContent::ToolCall(call),
                                },
                            )));
                        }
                    }
                    StreamedTurnEvent::InvalidToolCall(invalid) => {
                        // A call the reply was cut off in is answered as cut off,
                        // whatever its name. Rig ends such a call in the step that ends
                        // the reply, so the stream is read ahead through what has
                        // already arrived, as Rig's driver does.
                        while !matches!(ahead.back(), Some(None)) {
                            match stream.next().now_or_never() {
                                Some(item) => ahead.push_back(item),
                                None => break,
                            }
                        }
                        let cut = matches!(ahead.back(), Some(None))
                            && stream
                                .partial()
                                .cut_off_calls()
                                .any(|cut| cut.id == invalid.tool_call.id);
                        if cut {
                            next = assembler.keep_pending_cut_off();
                            continue;
                        }
                        let rejected = match slot.as_ref() {
                            Some(Item::Event(event)) => Some(event.part()),
                            _ => None,
                        };
                        let partial = assembler.partial_turn(&stream.partial());
                        // The run's policy, from its recorded spec (`AgentRun`'s own
                        // accessor is crate-private).
                        let resolution = match self.started.spec.unhandled_invalid_tool_call {
                            UnhandledInvalidToolCall::Fail => run
                                .resolve_streamed_invalid_tool_call(
                                    &partial,
                                    &invalid,
                                    InvalidToolCallAction::fail(),
                                ),
                            UnhandledInvalidToolCall::Ignore => {
                                run.ignore_streamed_invalid_tool_call()
                            }
                        }
                        .map_err(Stop::prompt)?;
                        match resolution {
                            StreamedResolution::Ignored => {
                                assembler.resolve_pending_invalid(&resolution);
                                if let Some(part) = rejected {
                                    held.remove(&part);
                                }
                                slot = None;
                            }
                            StreamedResolution::Repaired { .. } => {
                                next = assembler.resolve_pending_invalid(&resolution);
                            }
                            // Only a hook's retry or skip abandons a turn.
                            StreamedResolution::TurnAbandoned => {
                                return Err(Stop::Host(RunError::Internal(
                                    "Rig abandoned a streamed turn without a hook".into(),
                                )));
                            }
                        }
                    }
                    _ => return Err(Stop::Host(RunError::UnknownRigStep)),
                }
            }
        }
        match stream.finish().await {
            Ok(response) => Ok(ModelOutcome::Streamed(StreamedAnswer {
                usage: response.usage,
                identity: response.identity(),
                finish_reason: response.finish_reason(),
                raw: response.raw.clone(),
                turn: assembler.finish(&response),
            })),
            Err(error) => Ok(ModelOutcome::Failed(ErrorReport::from(&error))),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn backoff_doubles_up_to_the_maximum() {
        let policy = RetryPolicy {
            max_attempts: 10,
            base_delay_ms: 1_000,
            max_delay_ms: 5_000,
        };
        let waits: Vec<u64> = (1..=5).map(|failed| backoff(&policy, failed)).collect();
        assert_eq!(waits, [1_000, 2_000, 4_000, 5_000, 5_000]);
        assert_eq!(backoff(&policy, u32::MAX), 5_000);
        let default = RetryPolicy::default();
        assert_eq!(backoff(&default, 1), 1_000);
        assert_eq!(backoff(&default, 2), 2_000);
    }
}
