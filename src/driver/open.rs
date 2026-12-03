//! What a take reads from the stored events before it replays them (design note,
//! section 6): whether the run exists, is finished, and was given the same input; the
//! formats; the restarts in a row; and how to end a run without replaying it.
//!
//! Only `RunStarted` and `RunFinished` are decoded here, and the input, the versions
//! and the open intent are read from the raw JSON. So a run that this build can no
//! longer replay can still be matched, ended at its restart limit, or abandoned.

use futures::channel::mpsc::UnboundedSender;
use rig_agent::run::PromptResponse;
use rig_core::json_utils::to_canonical_string;
use serde::Deserialize;
use serde_json::Value;

use super::log::divergence;
use super::tool::interrupted;
use super::{CommitError, append};
use crate::agent::{Progress, RunInput};
use crate::clock::Clock;
use crate::error::RunError;
use crate::event::{
    DecodeError, Event, ModelCallInterrupted, RunFailure, RunFinished, RunStarted, RunSummary,
    ToolCallInterrupted, Versions, check_format, kind,
};
use crate::id::{RunId, Seq};
use crate::storage::{Fence, Storage, StoredEvent};

/// What a run's log holds.
#[derive(Debug)]
pub(crate) enum Found {
    /// No event: the id names no run.
    Empty,
    /// The run's recorded outcome. Boxed: it is large.
    Finished(Box<Result<PromptResponse, RunFailure>>),
    /// An open run, and its decoded `RunStarted`.
    Open(Box<RunStarted>),
}

/// Reads what a run's log holds. With `input`, the run's recorded prompt and history
/// must be it, else `RunIdReused`. Checks every event's format first: a newer one is
/// `LogTooNew`, and nothing is decoded.
pub(crate) fn classify(raw: &[StoredEvent], input: Option<&RunInput>) -> Result<Found, RunError> {
    let (Some(first), Some(last)) = (raw.first(), raw.last()) else {
        return Ok(Found::Empty);
    };
    check_formats(raw)?;
    let written_by = versions(first);
    if let Some(input) = input
        && !same_input(first, input)?
    {
        return Err(RunError::RunIdReused);
    }
    if last.kind == kind::RUN_FINISHED {
        return match last.decode() {
            Ok(Event::RunFinished(finished)) => Ok(Found::Finished(Box::new(finished.outcome))),
            Ok(other) => Err(RunError::Internal(format!(
                "a `run_finished` row decoded as `{}`",
                other.kind()
            ))),
            Err(error) => Err(RunError::Decode(error).written_by(written_by.as_ref())),
        };
    }
    match first.decode() {
        Ok(Event::RunStarted(started)) => Ok(Found::Open(Box::new(started))),
        Ok(other) => Err(divergence(
            first.seq,
            "log grammar: run_started first",
            &other,
        )),
        Err(error) => Err(RunError::Decode(error).written_by(written_by.as_ref())),
    }
}

/// The divergence of a log whose first event is not `RunStarted`.
pub(crate) fn grammar_first(seq: Seq, event: &Event) -> RunError {
    divergence(seq, "log grammar: run_started first", event)
}

/// Every event's format is one this build reads: a newer one is `LogTooNew`, format 0
/// a decode error. Nothing is decoded.
pub(crate) fn check_formats(raw: &[StoredEvent]) -> Result<(), RunError> {
    for event in raw {
        match check_format(event) {
            Ok(()) => {}
            Err(DecodeError::TooNew { seq, format }) => {
                return Err(RunError::LogTooNew { seq, format });
            }
            Err(error) => return Err(RunError::Decode(error)),
        }
    }
    Ok(())
}

fn json(event: &StoredEvent) -> Result<Value, RunError> {
    serde_json::from_str(&event.body).map_err(|source| {
        RunError::Decode(DecodeError::Json {
            seq: event.seq,
            source,
        })
    })
}

/// The versions in a `RunStarted`, read alone, so that they are known when the rest of
/// it does not decode.
pub(crate) fn versions(first: &StoredEvent) -> Option<Versions> {
    if first.kind != kind::RUN_STARTED {
        return None;
    }
    let mut body = json(first).ok()?;
    serde_json::from_value(body.get_mut("versions")?.take()).ok()
}

/// Whether the run was started with `input`: its prompt and history equal the recorded
/// ones as canonical JSON, read without Rig's types, so that a run written by another
/// Rig version still answers.
fn same_input(first: &StoredEvent, input: &RunInput) -> Result<bool, RunError> {
    if first.kind != kind::RUN_STARTED {
        let event = first.decode().map_err(RunError::Decode)?;
        return Err(divergence(
            first.seq,
            "log grammar: run_started first",
            &event,
        ));
    }
    let body = json(first)?;
    let canonical = |value: Result<Value, serde_json::Error>| {
        value.map(|value| to_canonical_string(&value)).ok()
    };
    let recorded = |field: &str| body.get(field).map(to_canonical_string);
    Ok(recorded("prompt").is_some()
        && recorded("prompt") == canonical(serde_json::to_value(&input.prompt))
        && recorded("history") == canonical(serde_json::to_value(&input.history)))
}

/// The restarts in a row (design note, section 6): the `RunResumed` events since the
/// last `RunStarted`, `ModelCallFinished` or `ToolCallFinished`, not counting one that
/// directly follows a `RunSuspended`.
pub(crate) fn restarts_in_a_row<'a>(kinds: impl IntoIterator<Item = &'a str>) -> u32 {
    let mut restarts = 0u32;
    let mut previous = "";
    for kind in kinds {
        match kind {
            kind::RUN_STARTED | kind::MODEL_CALL_FINISHED | kind::TOOL_CALL_FINISHED => {
                restarts = 0;
            }
            kind::RUN_RESUMED if previous != kind::RUN_SUSPENDED => {
                restarts = restarts.saturating_add(1);
            }
            _ => {}
        }
        previous = kind;
    }
    restarts
}

/// The fields of an intent that closing it needs. Unknown fields are ignored, so it
/// reads intents whose Rig types no longer decode.
#[derive(Deserialize)]
struct Head {
    turn: u32,
    #[serde(default)]
    index: u32,
    attempt: u32,
    #[serde(default)]
    name: String,
}

/// The event that closes the intent left open at the end of the stored log, read from
/// its head: `ModelCallInterrupted`, or `ToolCallInterrupted` with the interrupted
/// result. `None` when no intent is open, and also when the open intent's head does
/// not parse: the run then ends with `RunFinished` alone, so a corrupt row cannot keep
/// it from ending.
pub(crate) fn close_open(raw: &[StoredEvent]) -> Option<Event> {
    for event in raw.iter().rev() {
        let open = match event.kind.as_str() {
            kind::RUN_RESUMED => continue,
            kind::MODEL_CALL_STARTED | kind::TOOL_CALL_STARTED => event,
            _ => return None,
        };
        let head: Head = serde_json::from_str(&open.body).ok()?;
        return Some(if open.kind == kind::MODEL_CALL_STARTED {
            Event::ModelCallInterrupted(ModelCallInterrupted {
                turn: head.turn,
                attempt: head.attempt,
            })
        } else {
            Event::ToolCallInterrupted(ToolCallInterrupted {
                turn: head.turn,
                index: head.index,
                attempt: head.attempt,
                answer: Some(interrupted(&head.name)),
            })
        });
    }
    None
}

/// Decodes every stored event.
pub(crate) fn decode(raw: &[StoredEvent]) -> Result<Vec<(Seq, Event)>, RunError> {
    raw.iter()
        .map(|event| Ok((event.seq, event.decode().map_err(RunError::Decode)?)))
        .collect()
}

/// Ends a run without replaying it, at its restart limit or when it is abandoned:
/// `close`, then `RunFinished { Err(failure) }`, in one transaction after `after`. The
/// summary has no token counts, which only a replay could add up.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn end_unreplayed<S: Storage>(
    storage: &S,
    clock: &dyn Clock,
    run: &RunId,
    fence: &Fence,
    after: Seq,
    close: Option<Event>,
    failure: RunFailure,
    progress: Option<&UnboundedSender<Progress>>,
) -> Result<(), RunError> {
    let finished = Event::RunFinished(RunFinished {
        summary: RunSummary {
            ok: false,
            text: failure.message.clone(),
            input_tokens: None,
            output_tokens: None,
        },
        outcome: Err(failure),
    });
    append(
        storage,
        clock,
        run,
        fence,
        after,
        close.into_iter().chain([finished]).collect(),
        progress,
    )
    .await
    .map(drop)
    .map_err(CommitError::into_error)
}

#[cfg(test)]
mod tests {
    use rig_core::completion::Message;

    use super::*;
    use crate::event::{
        FailureKind, ModelCallStarted, RunOptions, RunResumed, RunSuspended, ToolCallStarted,
        ToolReplay,
    };

    fn stored(seq: u64, event: &Event) -> StoredEvent {
        StoredEvent::from_new(Seq::new(seq), &event.encode(0).unwrap())
    }

    fn started() -> Event {
        Event::RunStarted(RunStarted {
            prompt: Message::user("hi"),
            history: vec![Message::assistant("before")],
            spec: rig_agent::run::RunSpec::new(),
            options: RunOptions::default(),
            model: "default".into(),
            versions: Versions::current(),
            start: "0123456789abcdef0123456789abcdef".into(),
            fork: None,
        })
    }

    #[test]
    fn restarts_count_from_the_last_outcome_and_skip_a_resume_after_a_suspend() {
        use kind::*;
        assert_eq!(restarts_in_a_row([RUN_STARTED]), 0);
        assert_eq!(restarts_in_a_row([RUN_STARTED, RUN_RESUMED]), 1);
        assert_eq!(
            restarts_in_a_row([
                RUN_STARTED,
                RUN_RESUMED,
                MODEL_CALL_STARTED,
                RUN_RESUMED,
                MODEL_CALL_INTERRUPTED,
                MODEL_CALL_STARTED,
                RUN_RESUMED,
            ]),
            3
        );
        // An outcome starts the count over; an interrupted answer does not.
        assert_eq!(
            restarts_in_a_row([
                RUN_STARTED,
                RUN_RESUMED,
                MODEL_CALL_FINISHED,
                TOOL_CALL_STARTED,
                RUN_RESUMED,
                TOOL_CALL_INTERRUPTED,
                RUN_RESUMED,
            ]),
            2
        );
        assert_eq!(
            restarts_in_a_row([RUN_STARTED, RUN_RESUMED, TOOL_CALL_FINISHED, RUN_RESUMED]),
            1
        );
        // A resume after a suspend is not counted; a crash after it is.
        assert_eq!(
            restarts_in_a_row([RUN_STARTED, RUN_SUSPENDED, RUN_RESUMED]),
            0
        );
        assert_eq!(
            restarts_in_a_row([RUN_STARTED, RUN_SUSPENDED, RUN_RESUMED, RUN_RESUMED]),
            1
        );
    }

    #[test]
    fn classify_reads_input_formats_and_ends() {
        let input = RunInput::new("hi").with_history([Message::assistant("before")]);
        assert!(matches!(classify(&[], Some(&input)), Ok(Found::Empty)));
        let log = [stored(1, &started())];
        assert!(matches!(classify(&log, Some(&input)), Ok(Found::Open(_))));
        assert!(matches!(classify(&log, None), Ok(Found::Open(_))));
        assert!(matches!(
            classify(&log, Some(&RunInput::new("hi"))),
            Err(RunError::RunIdReused)
        ));
        assert!(matches!(
            classify(
                &log,
                Some(&RunInput::new("other").with_history([Message::assistant("before")]))
            ),
            Err(RunError::RunIdReused)
        ));

        // A newer format is refused before anything is decoded.
        let mut newer = log.to_vec();
        newer.push(StoredEvent {
            seq: Seq::new(2),
            format: crate::LOG_FORMAT + 1,
            kind: "from_the_future".into(),
            at_ms: 0,
            body: "not even json".into(),
        });
        assert!(matches!(
            classify(&newer, Some(&input)),
            Err(RunError::LogTooNew { seq, .. }) if seq == Seq::new(2)
        ));

        let failure = RunFailure {
            kind: FailureKind::Abandoned,
            message: "gone".into(),
            history: Vec::new(),
        };
        let finished = Event::RunFinished(RunFinished {
            summary: RunSummary {
                ok: false,
                text: "gone".into(),
                input_tokens: None,
                output_tokens: None,
            },
            outcome: Err(failure.clone()),
        });
        let done = [stored(1, &started()), stored(2, &finished)];
        assert!(matches!(
            classify(&done, Some(&input)),
            Ok(Found::Finished(outcome)) if outcome.as_ref().as_ref().err() == Some(&failure)
        ));
    }

    #[test]
    fn an_unreadable_run_started_of_another_version_is_incompatible() {
        let Event::RunStarted(mut run) = started() else {
            unreachable!()
        };
        run.versions.rig_agent = "0.46.0".into();
        let mut event = stored(1, &Event::RunStarted(run));
        // A field this build's `RunStarted` refuses: as if Rig's types had changed.
        event.body = event.body.replacen('{', "{\"from_a_later_rig\":1,", 1);
        assert!(matches!(
            classify(&[event.clone()], None),
            Err(RunError::Incompatible { written_by, cause })
                if written_by.rig_agent == "0.46.0" && matches!(*cause, RunError::Decode(_))
        ));
        // The input is still compared, from the raw JSON.
        let input = RunInput::new("hi").with_history([Message::assistant("before")]);
        assert!(matches!(
            classify(&[event], Some(&input)),
            Err(RunError::Incompatible { .. })
        ));
    }

    #[test]
    fn the_open_intent_is_closed_from_its_head() {
        let model = Event::ModelCallStarted(ModelCallStarted {
            turn: 2,
            attempt: 3,
            model: "default".into(),
            request: None,
        });
        let tool = Event::ToolCallStarted(ToolCallStarted {
            turn: 1,
            index: 1,
            attempt: 1,
            call_id: rig_core::message::CallId::from_wire("call-2"),
            name: "append_to_note".into(),
            args: "{}".into(),
            replay: ToolReplay::Unsafe,
        });
        let resumed = Event::RunResumed(RunResumed {
            owner: "w".into(),
            epoch: 2,
        });
        let mut log = vec![
            stored(1, &started()),
            stored(2, &model),
            stored(3, &resumed),
        ];
        // Unknown fields, as a later Rig's request would add, do not matter.
        log[1].body = log[1].body.replacen('{', "{\"unknown\":true,", 1);
        assert!(matches!(
            close_open(&log),
            Some(Event::ModelCallInterrupted(ModelCallInterrupted {
                turn: 2,
                attempt: 3
            }))
        ));
        let log = [stored(1, &started()), stored(2, &tool), stored(3, &resumed)];
        let Some(Event::ToolCallInterrupted(closed)) = close_open(&log) else {
            panic!("not closed")
        };
        assert_eq!((closed.turn, closed.index, closed.attempt), (1, 1, 1));
        assert!(
            serde_json::to_string(&closed.answer)
                .unwrap()
                .contains("`append_to_note` was running")
        );
        let suspended = Event::RunSuspended(RunSuspended {});
        assert!(close_open(&[stored(1, &started()), stored(2, &suspended)]).is_none());
        // A head that does not parse leaves the intent unclosed rather than failing.
        let mut log = [stored(1, &started()), stored(2, &tool)];
        log[1].body = "{\"turn\":".into();
        assert!(close_open(&log).is_none());
    }
}
