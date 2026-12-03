//! Long tool calls (design note, section 31): what a tool that published a
//! [`Submitted`] handle gets, the poll loop that waits for its work, live and on
//! resume, and the poller's `cancel` once a submitted call is given up.

use std::collections::BTreeMap;
use std::pin::pin;
use std::sync::Arc;

use futures::future::select;
use rig_core::tool::{
    ToolContext, ToolContextError, ToolErrorKind, ToolExecutionError, ToolResult,
};
use serde_json::Value;

use super::log::GivenUp;
use super::{CommitError, Stop, Take, Waited};
use crate::agent::Progress;
use crate::clock::Clock;
use crate::event::{
    Event, FailureKind, ToolCallFinished, ToolCallInterrupted, ToolCallSubmitted, ToolOutcome,
};
use crate::id::{FencingToken, IdempotencyKey, RunId};
use crate::long::{LongPoll, Polled, Submitted};
use crate::storage::Storage;

/// The pollers of a [`DurableAgent`](crate::DurableAgent), by tool name.
pub(crate) type Pollers = BTreeMap<String, Arc<dyn LongPoll>>;

/// A failed result the model sees: `what`, then `feedback`.
fn failed(what: &str, feedback: String) -> ToolResult {
    ToolResult::failed(
        ToolExecutionError::new(ToolErrorKind::Other, what).with_model_feedback(feedback),
    )
}

/// The answer to a submitted call the run stopped waiting for at its deadline.
pub(crate) fn gave_up(name: &str) -> ToolResult {
    failed(
        "deadline",
        format!(
            "`{name}` did not finish before its deadline and the run stopped waiting. It may \
             still take effect. Check before trying again."
        ),
    )
}

/// The answer to a call whose work was started but cannot be followed: `why`.
fn cannot_follow(name: &str, why: &str) -> ToolResult {
    failed(
        "cannot follow",
        format!(
            "`{name}` started its work, but {why}, so the run cannot wait for it. It may \
             still take effect. Check before trying again."
        ),
    )
}

/// A tool context with the host's inbound values, the call's key, and a token of
/// `epoch`: what a poll and a `cancel` get.
pub(crate) fn poll_context(
    context: &ToolContext,
    run: &RunId,
    start: &str,
    turn: u32,
    index: u32,
    epoch: u64,
) -> Result<ToolContext, ToolContextError> {
    let mut context = context.clone();
    context.insert(IdempotencyKey::new(run.clone(), start, turn, index))?;
    context.insert(FencingToken::new(run.clone(), start, epoch))?;
    Ok(context)
}

/// Calls the poller's `cancel` for `handle`, best effort: given up to `grace_ms` on
/// `clock`, then left.
pub(crate) async fn cancel(
    poller: &dyn LongPoll,
    handle: &Value,
    context: &ToolContext,
    clock: &dyn Clock,
    grace_ms: u64,
) {
    let cancel = pin!(poller.cancel(handle, context));
    let _ = select(cancel, clock.sleep(grace_ms)).await;
}

impl<S: Storage> Take<'_, S> {
    /// Cancels the work of a submitted call the run gave up, once the close of the
    /// call is committed. Nothing when no poller is registered for it now.
    pub(super) async fn give_up(&self, given_up: &GivenUp) {
        let Some(poller) = self.pollers.get(&given_up.name) else {
            return;
        };
        let Ok(context) = poll_context(
            &self.context,
            &self.writer.run,
            &self.started.start,
            given_up.turn,
            given_up.index,
            self.writer.fence.epoch,
        ) else {
            return;
        };
        cancel(
            poller.as_ref(),
            &given_up.handle,
            &context,
            &*self.watch.clock,
            self.watch.grace_ms,
        )
        .await;
    }

    /// Records a call whose tool published `published` beside `result` (design note,
    /// section 31.3), and, for a handle with a poller, waits for its work.
    pub(super) async fn submitted(
        &mut self,
        turn: u32,
        index: u32,
        attempt: u32,
        name: &str,
        result: ToolResult,
        published: Result<Submitted, ToolContextError>,
    ) -> Result<(), Stop> {
        let finished = |result| {
            vec![Event::ToolCallFinished(ToolCallFinished {
                turn,
                index,
                attempt,
                outcome: ToolOutcome::Returned(result),
            })]
        };
        let submitted = match published {
            Ok(submitted) => submitted,
            Err(error) => {
                let why = format!("its handle does not decode ({error})");
                return self.commit(finished(cannot_follow(name, &why))).await;
            }
        };
        let given_up = GivenUp {
            name: name.to_owned(),
            turn,
            index,
            handle: submitted.handle.clone(),
        };
        // A failed result is the tool's answer: its work is not waited for, and is
        // cancelled when a poller is registered for it.
        if result.is_error() {
            self.commit(finished(result)).await?;
            self.give_up(&given_up).await;
            return Ok(());
        }
        let Some(poller) = self.pollers.get(name).cloned() else {
            let why = format!("no poller is registered for `{name}`");
            return self.commit(finished(cannot_follow(name, &why))).await;
        };
        let event = ToolCallSubmitted {
            turn,
            index,
            attempt,
            handle: submitted.handle,
            deadline_ms: submitted.deadline_ms,
        };
        match self
            .writer
            .commit(vec![Event::ToolCallSubmitted(event.clone())])
            .await
        {
            Ok(()) => {}
            Err(CommitError::Unrecordable { .. }) => {
                let why = "its handle cannot be recorded";
                self.commit(finished(cannot_follow(name, why))).await?;
                self.give_up(&given_up).await;
                return Ok(());
            }
            Err(CommitError::Host(error)) => return Err(Stop::Host(error)),
        }
        // Suspended while the tool ran: parked at once, without a poll.
        if self.watch.suspending() {
            return Err(Stop::Suspend(None));
        }
        // The handle as committed, which a resume reads.
        let event = self
            .writer
            .log
            .tool_attempts(turn, index)
            .last()
            .and_then(|attempt| attempt.submitted.cloned())
            .ok_or_else(|| Stop::internal("a committed handle is not in the log"))?;
        self.wait_for(name, event, poller).await
    }

    /// Polls the work of a submitted call until it is done, its deadline passes, the
    /// run parks or is suspended (design note, section 31.4). Live after the handle is
    /// committed, and on resume for a call left with a handle and no close.
    pub(super) async fn wait_for(
        &mut self,
        name: &str,
        submitted: ToolCallSubmitted,
        poller: Arc<dyn LongPoll>,
    ) -> Result<(), Stop> {
        let ToolCallSubmitted {
            turn,
            index,
            attempt,
            handle,
            deadline_ms,
        } = submitted;
        let context = poll_context(
            &self.context,
            &self.writer.run,
            &self.started.start,
            turn,
            index,
            self.writer.fence.epoch,
        )
        .map_err(|error| {
            Stop::run(
                FailureKind::Other,
                format!(
                    "the idempotency key or the fencing token cannot be put in the tool \
                     context: {error}"
                ),
            )
        })?;
        let clock = self.watch.clock.clone();
        loop {
            if clock.now_ms() >= deadline_ms {
                self.commit(vec![Event::ToolCallInterrupted(ToolCallInterrupted {
                    turn,
                    index,
                    attempt,
                    answer: Some(gave_up(name)),
                })])
                .await?;
                self.give_up(&GivenUp {
                    name: name.to_owned(),
                    turn,
                    index,
                    handle,
                })
                .await;
                return Ok(());
            }
            if self.watch.suspending() {
                return Err(Stop::Suspend(None));
            }
            let polled = match self.watch.run(poller.poll(&handle, &context), false).await {
                Waited::Done(polled) => polled,
                Waited::Suspended => return Err(Stop::Suspend(None)),
            };
            match polled {
                Polled::Done(result) => {
                    return self
                        .commit(vec![Event::ToolCallFinished(ToolCallFinished {
                            turn,
                            index,
                            attempt,
                            outcome: ToolOutcome::Returned(result),
                        })])
                        .await;
                }
                Polled::Pending {
                    retry_after_ms,
                    status,
                } => {
                    self.writer.send(Progress::Polled {
                        turn,
                        index,
                        status,
                    });
                    let left = deadline_ms.saturating_sub(clock.now_ms());
                    let wait = retry_after_ms.max(1).min(left);
                    if wait > self.park_after_ms {
                        return Err(Stop::Park {
                            retry_after_ms: wait,
                        });
                    }
                    if wait > 0
                        && let Waited::Suspended = self.watch.run(clock.sleep(wait), false).await
                    {
                        return Err(Stop::Suspend(None));
                    }
                }
            }
        }
    }

    /// The answer to a submitted call whose poller is not registered now: its work
    /// cannot be read.
    pub(super) fn no_poller(name: &str) -> ToolResult {
        failed(
            "unavailable",
            format!(
                "`{name}` started work that the app can no longer follow: no poller is \
                 registered for it now. It may still take effect. Check before trying again."
            ),
        )
    }
}
