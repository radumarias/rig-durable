//! What a fork reads from its source (design note, section 30): where the prefix before
//! the fork point ends, the dry replay that finds the fork point, and the tool calls the
//! fork drops.
//!
//! The rows after the prefix are read only by their heads, this crate's own fields, so
//! a source whose later turns no longer decode in this build can still be forked before
//! them.

use rig_agent::run::{AgentRun, PromptResponse};
use serde::Deserialize;
use serde::de::DeserializeOwned;

use super::log::divergence;
use super::{Stop, Take};
use crate::agent::DroppedCall;
use crate::error::RunError;
use crate::event::{DecodeError, Event, ToolOutcome, ToolReplay, kind};
use crate::id::Seq;
use crate::storage::{Storage, StoredEvent};

/// A head of a row, read without Rig types: `Decode` when it does not parse.
fn head<T: DeserializeOwned>(row: &StoredEvent) -> Result<T, RunError> {
    serde_json::from_str(&row.body).map_err(|source| {
        RunError::Decode(DecodeError::Json {
            seq: row.seq,
            source,
        })
    })
}

#[derive(Deserialize)]
struct TurnHead {
    turn: u32,
}

#[derive(Deserialize)]
struct CallHead {
    turn: u32,
    index: u32,
    attempt: u32,
}

#[derive(Deserialize)]
struct IntentHead {
    turn: u32,
    index: u32,
    attempt: u32,
    name: String,
    replay: ToolReplay,
}

/// How many rows of `raw` are before the fork point `turn`: the rows before the first
/// `model_call_started` of a turn at or after `turn`, and never a `run_finished`.
pub(crate) fn prefix_len(raw: &[StoredEvent], turn: u32) -> Result<usize, RunError> {
    for (position, row) in raw.iter().enumerate() {
        match row.kind.as_str() {
            kind::RUN_FINISHED => return Ok(position),
            kind::MODEL_CALL_STARTED if head::<TurnHead>(row)?.turn >= turn => {
                return Ok(position);
            }
            _ => {}
        }
    }
    Ok(raw.len())
}

/// The tool calls of `raw` at and after `turn`, one per call, in log order, with the
/// replay class of their attempt 1 and whether their last attempt has no close. A row
/// whose head does not parse is `Decode`: the list is the host's warning of effects,
/// and is never silently short.
pub(crate) fn dropped(raw: &[StoredEvent], turn: u32) -> Result<Vec<DroppedCall>, RunError> {
    let mut calls: Vec<(DroppedCall, u32)> = Vec::new();
    for row in raw {
        match row.kind.as_str() {
            kind::TOOL_CALL_STARTED => {
                let intent: IntentHead = head(row)?;
                if intent.turn < turn {
                    continue;
                }
                match calls
                    .iter_mut()
                    .find(|(call, _)| (call.turn, call.index) == (intent.turn, intent.index))
                {
                    Some((call, last)) => {
                        *last = intent.attempt;
                        call.open = true;
                    }
                    None => calls.push((
                        DroppedCall {
                            turn: intent.turn,
                            index: intent.index,
                            name: intent.name,
                            replay: intent.replay,
                            open: true,
                        },
                        intent.attempt,
                    )),
                }
            }
            kind::TOOL_CALL_FINISHED | kind::TOOL_CALL_INTERRUPTED => {
                let close: CallHead = head(row)?;
                if let Some((call, _)) = calls.iter_mut().find(|(call, last)| {
                    (call.turn, call.index, *last) == (close.turn, close.index, close.attempt)
                }) {
                    call.open = false;
                }
            }
            _ => {}
        }
    }
    Ok(calls.into_iter().map(|(call, _)| call).collect())
}

/// Whether the decoded prefix holds a fatal tool outcome, which ends a run before any
/// later turn.
pub(crate) fn has_fatal(events: &[(Seq, Event)]) -> bool {
    events.iter().any(|(_, event)| {
        matches!(event, Event::ToolCallFinished(finished)
            if matches!(finished.outcome, ToolOutcome::Fatal(_)))
    })
}

/// Replays a take's log in a dry take (`fork_at: Some(turn)`) until the machine asks
/// for turn `turn`'s model call. Returns the seqs of the model and tool events read
/// before it, which the fork copies. `ForkPoint` when the run ends, or would act live,
/// before it; `Divergence` when recorded events are left unread there.
pub(crate) async fn dry_replay<S: Storage>(
    take: &mut Take<'_, S>,
    run: &mut AgentRun,
    turn: u32,
) -> Result<Vec<Seq>, RunError> {
    let outcome: Result<PromptResponse, Stop> = take.steps(run).await;
    match outcome {
        Err(Stop::ForkPoint) => {}
        Err(Stop::Host(error)) => return Err(error),
        Ok(_) | Err(Stop::Run(_) | Stop::Suspend(_) | Stop::Park { .. }) => {
            return Err(RunError::ForkPoint { turn });
        }
    }
    let log = &take.writer.log;
    if let Some((seq, event)) = log.unread() {
        return Err(divergence(
            *seq,
            format!("no more recorded steps before turn {turn}"),
            event,
        ));
    }
    Ok(log
        .read()
        .iter()
        .filter(|(_, event)| {
            !matches!(
                event,
                Event::RunStarted(_) | Event::RunResumed(_) | Event::RunSuspended(_)
            )
        })
        .map(|(seq, _)| *seq)
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(seq: u64, kind: &str, body: &str) -> StoredEvent {
        StoredEvent {
            seq: Seq::new(seq),
            format: 1,
            kind: kind.into(),
            at_ms: 0,
            body: body.into(),
        }
    }

    fn intent(
        seq: u64,
        turn: u32,
        index: u32,
        attempt: u32,
        name: &str,
        replay: &str,
    ) -> StoredEvent {
        row(
            seq,
            kind::TOOL_CALL_STARTED,
            &format!(
                r#"{{"type":"tool_call_started","turn":{turn},"index":{index},"attempt":{attempt},"name":"{name}","replay":"{replay}","later":{{"rig":"types"}}}}"#
            ),
        )
    }

    fn close(seq: u64, kind: &str, turn: u32, index: u32, attempt: u32) -> StoredEvent {
        row(
            seq,
            kind,
            &format!(r#"{{"type":"{kind}","turn":{turn},"index":{index},"attempt":{attempt}}}"#),
        )
    }

    fn model(seq: u64, turn: u32) -> StoredEvent {
        row(
            seq,
            kind::MODEL_CALL_STARTED,
            &format!(r#"{{"type":"model_call_started","turn":{turn},"attempt":1}}"#),
        )
    }

    #[test]
    fn the_prefix_ends_at_the_turns_model_call_or_before_run_finished() {
        let log = [
            row(1, kind::RUN_STARTED, "not read"),
            model(2, 1),
            row(3, kind::MODEL_CALL_FINISHED, "not read"),
            model(4, 2),
            row(5, kind::RUN_FINISHED, "not read"),
        ];
        assert_eq!(prefix_len(&log, 1).unwrap(), 1);
        assert_eq!(prefix_len(&log, 2).unwrap(), 3);
        assert_eq!(prefix_len(&log, 3).unwrap(), 4);
        assert_eq!(prefix_len(&log[..4], 3).unwrap(), 4);
        // A model row whose head does not parse is a decode error.
        let broken = [
            row(1, kind::RUN_STARTED, ""),
            row(2, kind::MODEL_CALL_STARTED, "{"),
        ];
        assert!(matches!(prefix_len(&broken, 2), Err(RunError::Decode(_))));
    }

    #[test]
    fn dropped_calls_are_read_from_heads_one_per_call() {
        let log = [
            intent(1, 1, 0, 1, "search_notes", "safe"),
            close(2, kind::TOOL_CALL_FINISHED, 1, 0, 1),
            intent(3, 2, 0, 1, "search_notes", "safe"),
            close(4, kind::TOOL_CALL_INTERRUPTED, 2, 0, 1),
            intent(5, 2, 0, 2, "search_notes", "safe"),
            close(6, kind::TOOL_CALL_FINISHED, 2, 0, 2),
            intent(7, 2, 1, 1, "append_to_note", "unsafe"),
        ];
        let dropped = dropped(&log, 2).unwrap();
        assert_eq!(
            dropped,
            vec![
                DroppedCall {
                    turn: 2,
                    index: 0,
                    name: "search_notes".into(),
                    replay: ToolReplay::Safe,
                    open: false,
                },
                DroppedCall {
                    turn: 2,
                    index: 1,
                    name: "append_to_note".into(),
                    replay: ToolReplay::Unsafe,
                    open: true,
                },
            ]
        );
        assert_eq!(super::dropped(&log, 1).unwrap().len(), 3);
        assert!(super::dropped(&log, 3).unwrap().is_empty());
        // The open attempt 2 of a rerun is open.
        assert!(super::dropped(&log[..5], 2).unwrap()[0].open);
        // Never silently short.
        let mut broken = log.to_vec();
        broken[6].body = r#"{"type":"tool_call_started","turn":2}"#.into();
        assert!(matches!(
            super::dropped(&broken, 2),
            Err(RunError::Decode(DecodeError::Json { seq, .. })) if seq == Seq::new(7)
        ));
    }
}
