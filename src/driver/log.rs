//! The decoded events of one take of a run, and the questions a step asks of them.
//!
//! Every step reads its state from here: "read this step's attempts from the log; none
//! means live". D-05 builds every log from a new run; a resume (D-06) builds one from
//! storage, and the same steps then find recorded attempts.

use rig_agent::run::PreparedRequest;
use rig_core::tool::ToolResult;

use crate::event::{
    Event, ModelCallInterrupted, ModelOutcome, RunStarted, ToolCallInterrupted, ToolCallStarted,
    ToolOutcome,
};
use crate::id::Seq;

use super::tool::interrupted;

/// The decoded events of a run, in seq order.
#[derive(Debug, Default)]
pub(crate) struct Log {
    events: Vec<(Seq, Event)>,
}

/// One attempt of a model call.
#[derive(Debug)]
pub(crate) struct ModelAttempt<'a> {
    /// The attempt's number, from 1.
    pub(crate) attempt: u32,
    /// How the attempt ended; `None` while it is open.
    pub(crate) end: Option<ModelEnd<'a>>,
}

/// How a model call attempt ended.
#[derive(Debug)]
pub(crate) enum ModelEnd<'a> {
    /// `ModelCallFinished`.
    Finished(&'a ModelOutcome),
    /// `ModelCallInterrupted`.
    Interrupted,
}

impl ModelAttempt<'_> {
    /// Whether the attempt returned an error.
    pub(crate) fn failed(&self) -> bool {
        matches!(self.end, Some(ModelEnd::Finished(ModelOutcome::Failed(_))))
    }
}

/// One attempt of a tool call.
#[derive(Debug)]
pub(crate) struct ToolAttempt<'a> {
    /// The attempt's intent.
    pub(crate) started: &'a ToolCallStarted,
    /// How the attempt ended; `None` while it is open.
    pub(crate) end: Option<ToolEnd<'a>>,
}

/// How a tool call attempt ended.
#[derive(Debug)]
pub(crate) enum ToolEnd<'a> {
    /// `ToolCallFinished`.
    Finished(&'a ToolOutcome),
    /// `ToolCallInterrupted`, with its answer.
    Interrupted(Option<&'a ToolResult>),
}

impl Log {
    /// The last seq, or [`Seq::ZERO`] for an empty log.
    pub(crate) fn last(&self) -> Seq {
        self.events.last().map_or(Seq::ZERO, |(seq, _)| *seq)
    }

    /// Appends an event that was committed at `seq`.
    pub(crate) fn push(&mut self, seq: Seq, event: Event) {
        self.events.push((seq, event));
    }

    /// The run's `RunStarted`.
    pub(crate) fn run_started(&self) -> Option<&RunStarted> {
        self.events.iter().find_map(|(_, event)| match event {
            Event::RunStarted(started) => Some(started),
            _ => None,
        })
    }

    /// The recorded attempts of turn `turn`'s model call, in order.
    pub(crate) fn model_attempts(&self, turn: u32) -> Vec<ModelAttempt<'_>> {
        let mut attempts: Vec<ModelAttempt<'_>> = Vec::new();
        for (_, event) in &self.events {
            match event {
                Event::ModelCallStarted(started) if started.turn == turn => {
                    attempts.push(ModelAttempt {
                        attempt: started.attempt,
                        end: None,
                    });
                }
                Event::ModelCallFinished(finished) if finished.turn == turn => {
                    if let Some(attempt) =
                        attempts.iter_mut().find(|a| a.attempt == finished.attempt)
                    {
                        attempt.end = Some(ModelEnd::Finished(&finished.outcome));
                    }
                }
                Event::ModelCallInterrupted(closed) if closed.turn == turn => {
                    if let Some(attempt) = attempts.iter_mut().find(|a| a.attempt == closed.attempt)
                    {
                        attempt.end = Some(ModelEnd::Interrupted);
                    }
                }
                _ => {}
            }
        }
        attempts
    }

    /// The request of turn `turn`: attempt 1's, which every later attempt sends again.
    pub(crate) fn request(&self, turn: u32) -> Option<&PreparedRequest> {
        self.events.iter().find_map(|(_, event)| match event {
            Event::ModelCallStarted(started) if started.turn == turn && started.attempt == 1 => {
                started.request.as_ref()
            }
            _ => None,
        })
    }

    /// The recorded attempts of the tool call at `index` of turn `turn`, in order.
    pub(crate) fn tool_attempts(&self, turn: u32, index: u32) -> Vec<ToolAttempt<'_>> {
        let mut attempts: Vec<ToolAttempt<'_>> = Vec::new();
        for (_, event) in &self.events {
            match event {
                Event::ToolCallStarted(started)
                    if started.turn == turn && started.index == index =>
                {
                    attempts.push(ToolAttempt { started, end: None });
                }
                Event::ToolCallFinished(finished)
                    if finished.turn == turn && finished.index == index =>
                {
                    if let Some(attempt) = attempts
                        .iter_mut()
                        .find(|a| a.started.attempt == finished.attempt)
                    {
                        attempt.end = Some(ToolEnd::Finished(&finished.outcome));
                    }
                }
                Event::ToolCallInterrupted(closed)
                    if closed.turn == turn && closed.index == index =>
                {
                    if let Some(attempt) = attempts
                        .iter_mut()
                        .find(|a| a.started.attempt == closed.attempt)
                    {
                        attempt.end = Some(ToolEnd::Interrupted(closed.answer.as_ref()));
                    }
                }
                _ => {}
            }
        }
        attempts
    }

    /// The event that closes the intent left open at the end of the log, if one is:
    /// `ModelCallInterrupted` for a model call, `ToolCallInterrupted` with the
    /// interrupted result for a tool call (design note, sections 6 and 7).
    pub(crate) fn close_open_intent(&self) -> Option<Event> {
        for (_, event) in self.events.iter().rev() {
            match event {
                Event::ModelCallStarted(started) => {
                    return Some(Event::ModelCallInterrupted(ModelCallInterrupted {
                        turn: started.turn,
                        attempt: started.attempt,
                    }));
                }
                Event::ToolCallStarted(started) => {
                    return Some(Event::ToolCallInterrupted(ToolCallInterrupted {
                        turn: started.turn,
                        index: started.index,
                        attempt: started.attempt,
                        answer: Some(interrupted(&started.name)),
                    }));
                }
                Event::RunResumed(_) | Event::RunSuspended(_) => {}
                _ => return None,
            }
        }
        None
    }
}
