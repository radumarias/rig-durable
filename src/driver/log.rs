//! The decoded events of one take of a run, and the questions a step asks of them.
//!
//! Every step reads its state from here: "read this step's attempts from the log; none
//! means live". A new run's log starts empty. A resumed run's log is decoded from
//! storage and checked against the log's grammar (design note, section 4), and a read
//! cursor then walks it: each step claims its own recorded events, which must be the
//! next ones, and nothing is appended while recorded events are still unread (design
//! note, section 6).

use std::collections::BTreeMap;

use rig_agent::run::PreparedRequest;
use rig_core::json_utils::to_canonical_string;
use rig_core::tool::ToolResult;

use crate::error::RunError;
use crate::event::{
    Event, ModelCallInterrupted, ModelOutcome, RunStarted, ToolCallInterrupted, ToolCallStarted,
    ToolCallSubmitted, ToolOutcome,
};
use crate::id::Seq;

use super::tool::interrupted;

/// The decoded events of a run, in seq order, with a read cursor.
#[derive(Debug, Default)]
pub(crate) struct Log {
    events: Vec<(Seq, Event)>,
    /// The first event no step has read. Events before it, and the current step's,
    /// are read; a live take keeps it at the end.
    next: usize,
    /// Where the current step's events begin.
    step: usize,
    /// The position of each turn's attempt 1 `ModelCallStarted`, which holds the
    /// turn's request.
    requests: BTreeMap<u32, usize>,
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
    /// The handle of the work the attempt submitted, if it did.
    pub(crate) submitted: Option<&'a ToolCallSubmitted>,
    /// How the attempt ended; `None` while it is open.
    pub(crate) end: Option<ToolEnd<'a>>,
}

/// A submitted call that the close of an open intent gives up: its tool's name and its
/// handle, for the poller's `cancel` once the close is committed.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct GivenUp {
    /// The call's tool.
    pub(crate) name: String,
    /// The call's turn.
    pub(crate) turn: u32,
    /// The call's index.
    pub(crate) index: u32,
    /// The work's handle.
    pub(crate) handle: serde_json::Value,
}

/// How a tool call attempt ended.
#[derive(Debug)]
pub(crate) enum ToolEnd<'a> {
    /// `ToolCallFinished`.
    Finished(&'a ToolOutcome),
    /// `ToolCallInterrupted`, with its answer.
    Interrupted(Option<&'a ToolResult>),
}

/// `RunResumed` and `RunSuspended`, which come between steps and are skipped by replay.
fn between(event: &Event) -> bool {
    matches!(event, Event::RunResumed(_) | Event::RunSuspended(_))
}

/// A divergence at `seq`.
pub(crate) fn divergence(seq: Seq, expected: impl Into<String>, event: &Event) -> RunError {
    RunError::Divergence {
        seq,
        expected: expected.into(),
        found: describe(event),
    }
}

/// An event as a divergence names it.
pub(crate) fn describe(event: &Event) -> String {
    match event {
        Event::ModelCallStarted(e) => {
            format!("model_call_started turn {} attempt {}", e.turn, e.attempt)
        }
        Event::ModelCallFinished(e) => {
            format!("model_call_finished turn {} attempt {}", e.turn, e.attempt)
        }
        Event::ModelCallInterrupted(e) => {
            format!(
                "model_call_interrupted turn {} attempt {}",
                e.turn, e.attempt
            )
        }
        Event::ToolCallStarted(e) => format!(
            "tool_call_started turn {} index {} attempt {} of `{}` with {}",
            e.turn, e.index, e.attempt, e.name, e.args
        ),
        Event::ToolCallSubmitted(e) => format!(
            "tool_call_submitted turn {} index {} attempt {}",
            e.turn, e.index, e.attempt
        ),
        Event::ToolCallFinished(e) => format!(
            "tool_call_finished turn {} index {} attempt {}",
            e.turn, e.index, e.attempt
        ),
        Event::ToolCallInterrupted(e) => format!(
            "tool_call_interrupted turn {} index {} attempt {}",
            e.turn, e.index, e.attempt
        ),
        other => other.kind().to_owned(),
    }
}

/// JSON text in canonical form, or as it is when it does not parse.
pub(crate) fn canonical_json(text: &str) -> String {
    serde_json::from_str::<serde_json::Value>(text)
        .map_or_else(|_| text.to_owned(), |value| to_canonical_string(&value))
}

impl Log {
    /// The log of a resumed run: its decoded events, checked against the grammar, with
    /// the cursor after `RunStarted`.
    pub(crate) fn replay(events: Vec<(Seq, Event)>) -> Result<Self, RunError> {
        check_grammar(&events)?;
        let requests = events
            .iter()
            .enumerate()
            .filter_map(|(position, (_, event))| match event {
                Event::ModelCallStarted(started) if started.attempt == 1 => {
                    Some((started.turn, position))
                }
                _ => None,
            })
            .collect();
        Ok(Self {
            events,
            next: 1,
            step: 1,
            requests,
        })
    }

    /// The last seq, or [`Seq::ZERO`] for an empty log.
    pub(crate) fn last(&self) -> Seq {
        self.events.last().map_or(Seq::ZERO, |(seq, _)| *seq)
    }

    /// Appends an event that was committed at `seq`. Only a take that has read the
    /// whole log commits, so the cursor stays at the end.
    pub(crate) fn push(&mut self, seq: Seq, event: Event) {
        if let Event::ModelCallStarted(started) = &event
            && started.attempt == 1
        {
            self.requests.insert(started.turn, self.events.len());
        }
        self.events.push((seq, event));
        self.next = self.events.len();
    }

    /// The events read so far: every event before the cursor.
    pub(crate) fn read(&self) -> &[(Seq, Event)] {
        &self.events[..self.next]
    }

    /// The first recorded event no step has read, other than `RunResumed` and
    /// `RunSuspended`.
    pub(crate) fn unread(&self) -> Option<&(Seq, Event)> {
        self.events[self.next..]
            .iter()
            .find(|(_, event)| !between(event))
    }

    /// Starts a step: skips the events between steps and claims the step's own
    /// recorded events, those at the cursor that `ours` accepts, together with the
    /// `RunResumed` and `RunSuspended` among them. `first` checks the first of them.
    /// Returns whether the step has recorded events; none means live.
    fn enter(
        &mut self,
        first: impl FnOnce(Seq, &Event) -> Result<(), RunError>,
        ours: impl Fn(&Event) -> bool,
    ) -> Result<bool, RunError> {
        while self.next < self.events.len() && between(&self.events[self.next].1) {
            self.next += 1;
        }
        self.step = self.next;
        let Some((seq, event)) = self.events.get(self.next) else {
            return Ok(false);
        };
        first(*seq, event)?;
        while self.next < self.events.len()
            && (ours(&self.events[self.next].1) || between(&self.events[self.next].1))
        {
            self.next += 1;
        }
        Ok(true)
    }

    /// Starts the model step of `turn`. Its first recorded event, if any, must be the
    /// turn's attempt 1, else the log diverges.
    pub(crate) fn enter_model(&mut self, turn: u32) -> Result<bool, RunError> {
        self.enter(
            |seq, event| match event {
                Event::ModelCallStarted(started)
                    if started.turn == turn && started.attempt == 1 =>
                {
                    Ok(())
                }
                other => Err(divergence(
                    seq,
                    format!("model_call_started turn {turn} attempt 1"),
                    other,
                )),
            },
            // By kind and turn: the turn's tool calls carry the same turn.
            |event| match event {
                Event::ModelCallStarted(e) => e.turn == turn,
                Event::ModelCallFinished(e) => e.turn == turn,
                Event::ModelCallInterrupted(e) => e.turn == turn,
                _ => false,
            },
        )
    }

    /// Starts the tool step at `index` of `turn`, a call of `name` with `args`. Its
    /// first recorded event, if any, must be that call's attempt 1, with the same name
    /// and arguments equal as canonical JSON, else the log diverges.
    pub(crate) fn enter_tool(
        &mut self,
        turn: u32,
        index: u32,
        name: &str,
        args: &str,
    ) -> Result<bool, RunError> {
        self.enter(
            |seq, event| match event {
                Event::ToolCallStarted(started)
                    if started.turn == turn
                        && started.index == index
                        && started.attempt == 1
                        && started.name == name
                        && canonical_json(&started.args) == canonical_json(args) =>
                {
                    Ok(())
                }
                other => Err(divergence(
                    seq,
                    format!(
                        "tool_call_started turn {turn} index {index} attempt 1 of `{name}` with {args}"
                    ),
                    other,
                )),
            },
            |event| match event {
                Event::ToolCallStarted(e) => e.turn == turn && e.index == index,
                Event::ToolCallSubmitted(e) => e.turn == turn && e.index == index,
                Event::ToolCallFinished(e) => e.turn == turn && e.index == index,
                Event::ToolCallInterrupted(e) => e.turn == turn && e.index == index,
                _ => false,
            },
        )
    }

    /// The current step's events: its recorded ones, and those it appended since.
    fn current(&self) -> &[(Seq, Event)] {
        &self.events[self.step..self.next]
    }

    /// The run's `RunStarted`.
    pub(crate) fn run_started(&self) -> Option<&RunStarted> {
        match self.events.first() {
            Some((_, Event::RunStarted(started))) => Some(started),
            _ => None,
        }
    }

    /// The attempts of turn `turn`'s model call, in order: the current step's.
    pub(crate) fn model_attempts(&self, turn: u32) -> Vec<ModelAttempt<'_>> {
        let mut attempts: Vec<ModelAttempt<'_>> = Vec::new();
        for (_, event) in self.current() {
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
    pub(crate) fn request(&self, turn: u32) -> Option<(Seq, &PreparedRequest)> {
        let (seq, event) = self.events.get(*self.requests.get(&turn)?)?;
        match event {
            Event::ModelCallStarted(started) => started.request.as_ref().map(|r| (*seq, r)),
            _ => None,
        }
    }

    /// The attempts of the tool call at `index` of turn `turn`, in order: the current
    /// step's.
    pub(crate) fn tool_attempts(&self, turn: u32, index: u32) -> Vec<ToolAttempt<'_>> {
        let mut attempts: Vec<ToolAttempt<'_>> = Vec::new();
        for (_, event) in self.current() {
            match event {
                Event::ToolCallStarted(started)
                    if started.turn == turn && started.index == index =>
                {
                    attempts.push(ToolAttempt {
                        started,
                        submitted: None,
                        end: None,
                    });
                }
                Event::ToolCallSubmitted(submitted)
                    if submitted.turn == turn && submitted.index == index =>
                {
                    if let Some(attempt) = attempts
                        .iter_mut()
                        .find(|a| a.started.attempt == submitted.attempt)
                    {
                        attempt.submitted = Some(submitted);
                    }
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

    /// The event that closes the intent left open at the end of the events read, if one is:
    /// `ModelCallInterrupted` for a model call, `ToolCallInterrupted` with the
    /// interrupted result for a tool call (design note, sections 6 and 7). It looks
    /// back past `RunResumed`, and past `RunSuspended` and `ToolCallSubmitted` to a
    /// submitted call, which it returns too, for `cancel` (design note, section 31).
    pub(crate) fn close_open_intent(&self) -> Option<(Event, Option<GivenUp>)> {
        // Only what was read: an unread event is a divergence, which the commit of the
        // close reports.
        let mut suspended = false;
        let mut submitted: Option<&ToolCallSubmitted> = None;
        for (_, event) in self.events[..self.next].iter().rev() {
            match event {
                Event::RunResumed(_) if submitted.is_none() => {}
                Event::RunSuspended(_) if submitted.is_none() => suspended = true,
                Event::ToolCallSubmitted(e) if submitted.is_none() => submitted = Some(e),
                // A suspended run has no open call, unless it has a handle.
                Event::ModelCallStarted(started) if !suspended && submitted.is_none() => {
                    return Some((
                        Event::ModelCallInterrupted(ModelCallInterrupted {
                            turn: started.turn,
                            attempt: started.attempt,
                        }),
                        None,
                    ));
                }
                Event::ToolCallStarted(started) => {
                    let given_up = match submitted {
                        Some(e)
                            if (e.turn, e.index, e.attempt)
                                == (started.turn, started.index, started.attempt) =>
                        {
                            Some(GivenUp {
                                name: started.name.clone(),
                                turn: started.turn,
                                index: started.index,
                                handle: e.handle.clone(),
                            })
                        }
                        None if !suspended => None,
                        _ => return None,
                    };
                    return Some((
                        Event::ToolCallInterrupted(ToolCallInterrupted {
                            turn: started.turn,
                            index: started.index,
                            attempt: started.attempt,
                            answer: Some(interrupted(&started.name)),
                        }),
                        given_up,
                    ));
                }
                _ => return None,
            }
        }
        None
    }
}

/// The state of a model step, as the grammar tracks it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Ended {
    Open,
    Failed,
    Interrupted,
    Answered,
}

/// What the grammar has seen so far.
#[derive(Default)]
struct Grammar<'a> {
    started: Option<&'a RunStarted>,
    /// The last model step: its turn, last attempt and how that ended.
    model: Option<(u32, u32, Ended)>,
    /// The last tool step: its turn, index, last attempt, attempt 1, and whether the
    /// last attempt is open.
    tool: Option<(u32, u32, u32, &'a ToolCallStarted, bool)>,
    /// Whether the last tool attempt has a handle (design note, section 31).
    submitted: bool,
    /// After `ToolCallInterrupted { answer: None }`: the intent that must come next.
    rerun: Option<(u32, u32, u32)>,
    /// The intent the previous event was, if it was one: a handle follows it directly.
    just_started: Option<(u32, u32, u32)>,
}

/// Checks that the events of an open run follow the grammar the steps read them by
/// (design note, section 4). A broken rule is a divergence at the first event that
/// breaks it.
pub(crate) fn check_grammar(events: &[(Seq, Event)]) -> Result<(), RunError> {
    let mut grammar = Grammar::default();
    for (position, (seq, event)) in events.iter().enumerate() {
        if seq.get() != position as u64 + 1 {
            return Err(divergence(
                *seq,
                format!("log grammar: event {} next", position + 1),
                event,
            ));
        }
        grammar
            .next(event)
            .map_err(|rule| divergence(*seq, format!("log grammar: {rule}"), event))?;
    }
    match (grammar.rerun, events.last()) {
        (Some((turn, index, attempt)), Some((seq, event))) => Err(divergence(
            *seq,
            format!(
                "log grammar: tool_call_started turn {turn} index {index} attempt {attempt} \
                 after its interrupted attempt"
            ),
            event,
        )),
        _ => Ok(()),
    }
}

impl<'a> Grammar<'a> {
    fn open(&self) -> bool {
        matches!(self.model, Some((_, _, Ended::Open)))
            || matches!(self.tool, Some((_, _, _, _, true)))
    }

    /// Whether the open call is a tool call with a handle.
    fn pending(&self) -> bool {
        self.submitted && matches!(self.tool, Some((_, _, _, _, true)))
    }

    /// Takes one event, or says which rule it breaks.
    fn next(&mut self, event: &'a Event) -> Result<(), String> {
        let Some(started) = self.started else {
            return match event {
                Event::RunStarted(started) => {
                    self.started = Some(started);
                    Ok(())
                }
                _ => Err("run_started first".into()),
            };
        };
        let rerun = self.rerun.take();
        let just_started = self.just_started.take();
        if let Some((turn, index, attempt)) = rerun {
            match event {
                Event::ToolCallStarted(e)
                    if (e.turn, e.index, e.attempt) == (turn, index, attempt) => {}
                _ => {
                    return Err(format!(
                        "tool_call_started turn {turn} index {index} attempt {attempt} \
                         in the transaction of its interrupted attempt"
                    ));
                }
            }
        }
        match event {
            Event::RunStarted(_) => Err("run_started only first".into()),
            Event::RunFinished(_) => Err("no run_finished in an open run".into()),
            Event::RunResumed(_) => Ok(()),
            Event::RunSuspended(_) if self.open() && !self.pending() => {
                Err("run_suspended only while no call is open, or a submitted one".into())
            }
            Event::RunSuspended(_) => Ok(()),
            Event::ModelCallStarted(e) => {
                if self.open() {
                    return Err("only run_resumed while a call is open".into());
                }
                if e.model != started.model {
                    return Err(format!("every model call to `{}`", started.model));
                }
                match (e.attempt, self.model) {
                    (1, previous) => {
                        if e.request.is_none() {
                            return Err("attempt 1 of a model call with its request".into());
                        }
                        if let Some((turn, _, ended)) = previous
                            && (ended != Ended::Answered || turn >= e.turn)
                        {
                            return Err(format!(
                                "a model call of a later turn after turn {turn} answered"
                            ));
                        }
                    }
                    (attempt, Some((turn, last, ended)))
                        if turn == e.turn
                            && last + 1 == attempt
                            && matches!(ended, Ended::Failed | Ended::Interrupted)
                            && !self.tool.is_some_and(|tool| tool.0 == turn) =>
                    {
                        if e.request.is_some() {
                            return Err("no request on a later attempt of a model call".into());
                        }
                    }
                    _ => {
                        return Err(
                            "a later model attempt only after the failed or interrupted one".into(),
                        );
                    }
                }
                self.model = Some((e.turn, e.attempt, Ended::Open));
                Ok(())
            }
            Event::ModelCallFinished(e) => self.close_model(
                e.turn,
                e.attempt,
                match e.outcome {
                    ModelOutcome::Failed(_) => Ended::Failed,
                    _ => Ended::Answered,
                },
            ),
            Event::ModelCallInterrupted(e) => {
                self.close_model(e.turn, e.attempt, Ended::Interrupted)
            }
            Event::ToolCallStarted(e) => {
                if self.open() {
                    return Err("only run_resumed while a call is open".into());
                }
                if !matches!(self.model, Some((turn, _, Ended::Answered)) if turn == e.turn) {
                    return Err("a tool call of the turn whose model call answered".into());
                }
                if e.attempt == 1 {
                    if let Some((turn, index, ..)) = self.tool
                        && turn == e.turn
                        && index >= e.index
                    {
                        return Err(format!("a tool call after index {index} of its turn"));
                    }
                    self.tool = Some((e.turn, e.index, 1, e, true));
                    self.submitted = false;
                    self.just_started = Some((e.turn, e.index, 1));
                    return Ok(());
                }
                // A rerun, in the transaction of its interrupted attempt.
                match self.tool {
                    Some((turn, index, last, first, false))
                        if rerun == Some((e.turn, e.index, e.attempt))
                            && (turn, index, last + 1) == (e.turn, e.index, e.attempt)
                            && first.name == e.name
                            && first.args == e.args
                            && first.call_id == e.call_id
                            && first.replay == e.replay =>
                    {
                        self.tool = Some((turn, index, e.attempt, first, true));
                        self.submitted = false;
                        self.just_started = Some((turn, index, e.attempt));
                        Ok(())
                    }
                    _ => Err("a later tool attempt repeats attempt 1 after its close".into()),
                }
            }
            Event::ToolCallFinished(e) => {
                if matches!(e.outcome, ToolOutcome::Fatal(_)) {
                    return Err("no fatal tool outcome in an open run".into());
                }
                self.close_tool(e.turn, e.index, e.attempt)
            }
            Event::ToolCallSubmitted(e) => {
                if just_started != Some((e.turn, e.index, e.attempt)) {
                    return Err(format!(
                        "tool_call_submitted only directly after the intent of turn {} \
                         index {} attempt {}",
                        e.turn, e.index, e.attempt
                    ));
                }
                self.submitted = true;
                Ok(())
            }
            Event::ToolCallInterrupted(e) => {
                if e.answer.is_none() && self.pending() {
                    return Err("a submitted call is polled, never run again".into());
                }
                self.close_tool(e.turn, e.index, e.attempt)?;
                if e.answer.is_none() {
                    self.rerun = Some((e.turn, e.index, e.attempt + 1));
                }
                Ok(())
            }
        }
    }

    fn close_model(&mut self, turn: u32, attempt: u32, ended: Ended) -> Result<(), String> {
        match &mut self.model {
            Some((t, a, end @ Ended::Open)) if (*t, *a) == (turn, attempt) => {
                *end = ended;
                Ok(())
            }
            _ => Err(format!(
                "a close only of the open model call, not of turn {turn} attempt {attempt}"
            )),
        }
    }

    fn close_tool(&mut self, turn: u32, index: u32, attempt: u32) -> Result<(), String> {
        match &mut self.tool {
            Some((t, i, a, _, open @ true)) if (*t, *i, *a) == (turn, index, attempt) => {
                *open = false;
                Ok(())
            }
            _ => Err(format!(
                "a close only of the open tool call, not of turn {turn} index {index} \
                 attempt {attempt}"
            )),
        }
    }
}

#[cfg(test)]
mod tests;
