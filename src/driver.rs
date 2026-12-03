//! The driver of a run: it asks Rig's `AgentRun` for each step, records the step under
//! the commit rule, and feeds the machine what was committed (design note, sections 5
//! and 6).
//!
//! Every outcome the machine sees, and every request the model is sent, is read back
//! from the [`Log`] after its event was committed. [`Writer::commit`] decodes each event
//! from its encoded form before it appends anything, so a live take feeds the machine
//! exactly what a replay of the log would, and an event no build could read is never
//! written. A resumed take fills the same [`Log`] from storage, and the same steps then
//! find their recorded attempts (design note, section 6).

pub(crate) mod fork;
mod lease;
mod log;
mod model;
pub(crate) mod open;
pub(crate) mod poll;
mod tool;
mod unforce;
mod watch;

use futures::channel::mpsc::UnboundedSender;
use rig_agent::Agent;
use rig_agent::handlers::ModelHandle;
use rig_agent::run::{AgentRun, AgentRunStep, PendingToolCall, PromptError, PromptResponse};
use rig_core::tool::ToolContext;

use crate::agent::Progress;
use crate::clock::Clock;
use crate::error::{RunError, chain, failure, failure_of};
use crate::event::{
    Event, FailureKind, ModelCallInterrupted, RunFailure, RunFinished, RunStarted, RunSummary,
    RunSuspended,
};
use crate::id::{RunId, Seq};
use crate::storage::{Fence, Storage, StoredEvent};

pub(crate) use lease::{renewal_interval, renewed};
pub(crate) use log::{GivenUp, Log};
pub(crate) use poll::Pollers;
pub(crate) use watch::{Signal, Waited, Watch};

/// Why the steps stopped without an answer.
#[derive(Debug)]
pub(crate) enum Stop {
    /// The run ends: `finish` appends `RunFinished { Err }`, with the outcome that closes
    /// the open intent when the stop has one (a fatal tool dispatch error), else with
    /// the close of the open intent. Boxed: a stop is rare and the pair is large.
    Run(Box<(RunFailure, Option<Event>)>),
    /// `suspend` stopped the run before an effect, or dropped a model call or a wait:
    /// `finish` appends `RunSuspended`, after the close of the open model call when
    /// there is one, in one transaction (design note, section 14).
    Suspend(Option<ModelCallInterrupted>),
    /// A submitted call's work will not be done for `retry_after_ms`: `finish`
    /// appends `RunSuspended` and the take returns `RunError::Parked` (design note,
    /// section 31).
    Park {
        /// The wait before the next poll.
        retry_after_ms: u64,
    },
    /// An error about the host: nothing more is written and the run stays open.
    Host(RunError),
    /// A dry replay for a fork reached the model call of its fork point (design note,
    /// section 30).
    ForkPoint,
}

impl Stop {
    /// The run ends with the failure of a machine error.
    pub(crate) fn prompt(error: PromptError) -> Self {
        Stop::ends(failure_of(error), None)
    }

    /// The run ends with `kind` and `message`.
    pub(crate) fn run(kind: FailureKind, message: impl Into<String>) -> Self {
        Stop::ends(failure(kind, message), None)
    }

    /// The run ends with `failure`, and `close` closes the open intent.
    pub(crate) fn ends(failure: RunFailure, close: Option<Event>) -> Self {
        Stop::Run(Box::new((failure, close)))
    }

    /// A broken invariant.
    pub(crate) fn internal(message: impl Into<String>) -> Self {
        Stop::Host(RunError::Internal(message.into()))
    }
}

/// Why [`Writer::commit`] wrote nothing.
#[derive(Debug)]
pub(crate) enum CommitError {
    /// An event does not encode, or does not decode back from its encoding:
    /// [`RunError::Encode`] or [`RunError::Decode`].
    Unrecordable {
        /// The event's kind.
        kind: &'static str,
        /// Why.
        error: RunError,
    },
    /// The append failed; whether it committed is unknown.
    Host(RunError),
}

impl CommitError {
    /// The error, as a host sees it.
    pub(crate) fn into_error(self) -> RunError {
        match self {
            CommitError::Unrecordable { error, .. } | CommitError::Host(error) => error,
        }
    }

    /// The [`Stop`] of a step whose commit failed: an event that cannot be recorded
    /// ends the run, a failed append is the host's.
    fn stop(self) -> Stop {
        match self {
            CommitError::Unrecordable { kind, error } => {
                Stop::run(FailureKind::Other, unrecordable(kind, &error))
            }
            CommitError::Host(error) => Stop::Host(error),
        }
    }
}

/// The recorded message of an event that cannot be recorded, with the whole cause: a
/// `RunError` keeps it in its `source()`.
fn unrecordable(kind: &str, error: &RunError) -> String {
    format!("the `{kind}` event cannot be recorded: {}", chain(error))
}

/// Appends a take's events under its fence and keeps them, decoded, in its [`Log`].
pub(crate) struct Writer<'a, S> {
    pub(crate) storage: &'a S,
    pub(crate) clock: &'a dyn Clock,
    pub(crate) run: RunId,
    /// Fixed for the take. The lease, whose expiry renewal changes, stays with the
    /// caller, which renews it beside the whole take (design note, section 26).
    pub(crate) fence: Fence,
    pub(crate) log: Log,
    /// `Some` for a streamed run.
    pub(crate) progress: Option<UnboundedSender<Progress>>,
}

/// Appends `events` to `run` in one transaction after `after`, under `fence`. Each event
/// is encoded and decoded back before anything is written; on `Ok` the decoded events
/// were sent as [`Progress::Committed`] and are returned with their seqs.
pub(crate) async fn append<S: Storage>(
    storage: &S,
    clock: &dyn Clock,
    run: &RunId,
    fence: &Fence,
    after: Seq,
    events: Vec<Event>,
    progress: Option<&UnboundedSender<Progress>>,
) -> Result<Vec<(Seq, Event)>, CommitError> {
    let at_ms = clock.now_ms();
    let mut seq = after;
    let mut rows = Vec::with_capacity(events.len());
    let mut decoded = Vec::with_capacity(events.len());
    for event in &events {
        seq = seq.next();
        let kind = event.kind();
        let row = event
            .encode(at_ms)
            .map_err(|error| CommitError::Unrecordable {
                kind,
                error: RunError::Encode(error),
            })?;
        let back = StoredEvent::from_new(seq, &row).decode().map_err(|error| {
            CommitError::Unrecordable {
                kind,
                error: RunError::Decode(error),
            }
        })?;
        rows.push(row);
        decoded.push((seq, back));
    }
    let last = storage
        .append(run, fence, after, &rows)
        .await
        .map_err(|error| CommitError::Host(error.into()))?;
    if last != seq {
        return Err(CommitError::Host(RunError::Internal(format!(
            "the storage answered seq {last} to an append ending at {seq}"
        ))));
    }
    if let Some(progress) = progress {
        for (seq, event) in &decoded {
            // A closed receiver means the stream, and with it this future, is being
            // dropped.
            let _ = progress.unbounded_send(Progress::Committed {
                seq: *seq,
                event: Box::new(event.clone()),
            });
        }
    }
    Ok(decoded)
}

impl<S: Storage> Writer<'_, S> {
    /// Commits `events` in one transaction after the log's last seq. Each event is
    /// encoded and decoded back before anything is written; on `Ok` the decoded events
    /// are in the log and were sent as [`Progress::Committed`].
    ///
    /// Refuses with a divergence while the log holds a recorded event that no step has
    /// read: nothing is ever appended after events the machine did not reach. That also
    /// makes events left over after `Done` a divergence (design note, section 6).
    pub(crate) async fn commit(&mut self, events: Vec<Event>) -> Result<(), CommitError> {
        if let Some((seq, event)) = self.log.unread() {
            let kinds: Vec<&str> = events.iter().map(Event::kind).collect();
            return Err(CommitError::Host(log::divergence(
                *seq,
                format!("no more recorded steps before {}", kinds.join(" and ")),
                event,
            )));
        }
        let committed = append(
            self.storage,
            self.clock,
            &self.run,
            &self.fence,
            self.log.last(),
            events,
            self.progress.as_ref(),
        )
        .await?;
        for (seq, event) in committed {
            self.log.push(seq, event);
        }
        Ok(())
    }

    /// Sends `progress` on a streamed run.
    pub(crate) fn send(&self, progress: Progress) {
        if let Some(sender) = &self.progress {
            let _ = sender.unbounded_send(progress);
        }
    }
}

/// One take of a run: everything its steps read.
pub(crate) struct Take<'a, S> {
    pub(crate) writer: Writer<'a, S>,
    pub(crate) agent: &'a Agent,
    /// The agent's model, bound when the take began.
    pub(crate) model: ModelHandle,
    /// The run's `RunStarted`, as decoded from the log. Its spec, options and model
    /// steer every decision; the host's current options do not.
    pub(crate) started: RunStarted,
    /// The host's inbound tool context; each call gets a copy with its key.
    pub(crate) context: ToolContext,
    /// What the take's waits watch.
    pub(crate) watch: Watch,
    /// `Some(turn)` for the dry replay of a fork: the model step of `turn` stops with
    /// [`Stop::ForkPoint`], and any step that would act live, or commit, stops with
    /// [`RunError::ForkPoint`] (design note, section 30).
    pub(crate) fork_at: Option<u32>,
    /// The pollers of long tool calls, by tool name (design note, section 31).
    pub(crate) pollers: &'a Pollers,
    /// A wait between polls longer than this parks the run.
    pub(crate) park_after_ms: u64,
}

impl<S: Storage> Take<'_, S> {
    /// Commits `events`; a failure stops the steps. A dry replay commits nothing.
    async fn commit(&mut self, events: Vec<Event>) -> Result<(), Stop> {
        self.not_dry()?;
        self.writer.commit(events).await.map_err(CommitError::stop)
    }

    /// Stops a dry replay where it would act live: the fork point is not reached with
    /// every earlier call answered.
    fn not_dry(&self) -> Result<(), Stop> {
        match self.fork_at {
            Some(turn) => Err(Stop::Host(RunError::ForkPoint { turn })),
            None => Ok(()),
        }
    }

    /// Asks the machine for each step and runs it, until the run is done or stops.
    pub(crate) async fn steps(&mut self, run: &mut AgentRun) -> Result<PromptResponse, Stop> {
        loop {
            match run.next_step().map_err(Stop::prompt)? {
                AgentRunStep::Done(response) => return Ok(response),
                AgentRunStep::CallModel {
                    prompt,
                    history,
                    turn,
                } => self.model_step(run, turn, prompt, history).await?,
                AgentRunStep::CallTools { calls } => {
                    // Every call of the list is answered before next_step() runs again,
                    // so the index of a call names it (design note, section 3).
                    for (index, call) in calls.into_iter().enumerate() {
                        let index = small(index, "tool call index")?;
                        match call {
                            PendingToolCall::Execute(call) => {
                                let result = self.tool_step(run, index, &call).await?;
                                run.answer(call.answer(result)).map_err(Stop::prompt)?;
                            }
                            // Answered by the machine with its own feedback, as Rig's
                            // driver does without hooks. Nothing runs, so nothing is
                            // recorded: a replay answers it the same way.
                            PendingToolCall::Malformed(call) => {
                                run.answer(call.answer(None)).map_err(Stop::prompt)?;
                            }
                            _ => return Err(Stop::Host(RunError::UnknownRigStep)),
                        }
                    }
                }
            }
        }
    }

    /// Ends the take. An answer or a run failure is recorded as `RunFinished`, after the
    /// event that closes the open intent, in one transaction; the answer is returned
    /// only once that is durable. A suspend is recorded as `RunSuspended`, after the
    /// close of an open model call. A host error writes nothing.
    ///
    /// The response returned is the machine's, which keeps
    /// `PromptResponse::output_tool_calls`; the one in `RunFinished` reads back with 0,
    /// as that count is not serialised.
    pub(crate) async fn finish(
        &mut self,
        run: &AgentRun,
        outcome: Result<PromptResponse, Stop>,
    ) -> Result<PromptResponse, RunError> {
        let (result, close) = match outcome {
            Ok(response) => (Ok(response), None),
            Err(Stop::Host(error)) => return Err(error),
            Err(Stop::ForkPoint) => {
                return Err(RunError::Internal("a dry replay reached `finish`".into()));
            }
            Err(Stop::Park { retry_after_ms }) => {
                return match self
                    .writer
                    .commit(vec![Event::RunSuspended(RunSuspended {})])
                    .await
                {
                    Ok(()) => Err(RunError::Parked { retry_after_ms }),
                    Err(error) => Err(error.into_error()),
                };
            }
            Err(Stop::Suspend(close)) => {
                let events = close
                    .map(Event::ModelCallInterrupted)
                    .into_iter()
                    .chain([Event::RunSuspended(RunSuspended {})])
                    .collect();
                return match self.writer.commit(events).await {
                    Ok(()) => Err(RunError::Suspended),
                    Err(error) => Err(error.into_error()),
                };
            }
            Err(Stop::Run(stop)) => {
                let (failure, close) = *stop;
                (Err(failure), close)
            }
        };
        let (close, given_up) = match close {
            Some(close) => (Some(close), None),
            None => self.close_open(),
        };
        let finished = Event::RunFinished(RunFinished {
            summary: summary(&result, run),
            outcome: result.clone(),
        });
        let error = match self
            .writer
            .commit(close.into_iter().chain([finished]).collect())
            .await
        {
            Ok(()) => {
                // Only once the close is committed (design note, section 31).
                if let Some(given_up) = given_up {
                    self.give_up(&given_up).await;
                }
                return result.map_err(RunError::Failed);
            }
            Err(CommitError::Host(error)) => return Err(error),
            Err(CommitError::Unrecordable { kind, error }) => unrecordable(kind, &error),
        };
        // The answer, or the failure's history, cannot be recorded: the run ends as
        // `Other`, with a failure that holds no Rig type.
        let failure = failure(FailureKind::Other, error);
        let result = Err(failure.clone());
        let finished = Event::RunFinished(RunFinished {
            summary: summary(&result, run),
            outcome: result,
        });
        let (close, given_up) = self.close_open();
        match self
            .writer
            .commit(close.into_iter().chain([finished]).collect())
            .await
        {
            Ok(()) => {
                if let Some(given_up) = given_up {
                    self.give_up(&given_up).await;
                }
                Err(RunError::Failed(failure))
            }
            Err(CommitError::Host(error) | CommitError::Unrecordable { error, .. }) => Err(error),
        }
    }
}

impl<S> Take<'_, S> {
    /// The close of the open intent, and the submitted call it gives up, if any.
    fn close_open(&self) -> (Option<Event>, Option<GivenUp>) {
        match self.writer.log.close_open_intent() {
            Some((close, given_up)) => (Some(close), given_up),
            None => (None, None),
        }
    }
}

/// The summary of a finished run, without Rig types.
fn summary(result: &Result<PromptResponse, RunFailure>, run: &AgentRun) -> RunSummary {
    match result {
        Ok(response) => RunSummary {
            ok: true,
            text: response.output(),
            input_tokens: response.usage.input_tokens,
            output_tokens: response.usage.output_tokens,
        },
        Err(failure) => {
            let usage = run.usage();
            RunSummary {
                ok: false,
                text: failure.message.clone(),
                input_tokens: usage.input_tokens,
                output_tokens: usage.output_tokens,
            }
        }
    }
}

/// A turn or an index as the log stores it. Rig counts in `usize`; a value past `u32`
/// ends the run.
pub(crate) fn small(n: usize, what: &str) -> Result<u32, Stop> {
    u32::try_from(n).map_err(|_| {
        Stop::run(
            FailureKind::Other,
            format!("the {what} {n} does not fit in the log"),
        )
    })
}
