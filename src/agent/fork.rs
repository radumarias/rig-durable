//! [`DurableAgent::fork`]: a new run made of the steps of another before a turn (design
//! note, section 30).

use std::sync::Arc;

use rig_agent::run::AgentRun;
use rig_core::tool::ToolContext;
use serde_json::Value;

use super::{DurableAgent, Watch};
use crate::driver::fork::{dropped, dry_replay, has_fatal, prefix_len};
use crate::driver::open::{check_formats, decode, versions};
use crate::driver::{Log, Take, Writer};
use crate::error::RunError;
use crate::event::{DecodeError, Event, ForkOrigin, LOG_FORMAT, RunSuspended, ToolReplay, kind};
use crate::id::{RunId, Seq};
use crate::storage::{Fence, NewEvent, Storage, StoredEvent};

/// What [`DurableAgent::fork`] made.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Forked {
    /// The tool calls of the source at and after the fork point, in its log order: they
    /// are in the source's log and not in the fork's, and their effects, if any, were
    /// not undone. The fork's model may make such a call again, under the fork's own
    /// key.
    pub dropped: Vec<DroppedCall>,
}

/// A tool call of the source that a fork does not hold.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct DroppedCall {
    /// The turn of the reply that made the call.
    pub turn: u32,
    /// Its position in that reply's calls.
    pub index: u32,
    /// The tool's name.
    pub name: String,
    /// Its replay class, fixed at its first attempt.
    pub replay: ToolReplay,
    /// Its last attempt has no close in the source's log: the call was running, or
    /// cut off, when the source was read. It may or may not have taken effect.
    pub open: bool,
}

/// The rows of a fork, and the calls it drops.
struct Plan {
    rows: Vec<NewEvent>,
    dropped: Vec<DroppedCall>,
}

impl<S: Storage> DurableAgent<S> {
    /// Makes run `to` from run `from`: the steps of `from` before turn `turn`, copied.
    /// `to` is then an open run, and [`resume`](Self::resume) of `to` goes on with turn
    /// `turn`'s model call: "answer again", without running the tools of the earlier
    /// turns again. Turns count from 1, as Rig counts them.
    ///
    /// The fork point is found by replaying `from` without writing, until its machine
    /// asks for turn `turn`'s model call with every call of the turn before answered.
    /// The events before it are copied as stored, into `to`'s log, after a new
    /// `RunStarted` that holds `from`'s prompt, history, spec, options, model and
    /// versions, a new start id and [`RunStarted::fork`](crate::RunStarted::fork), and
    /// before a `RunSuspended`. So the fork's first resume is not counted as a restart.
    /// `from` is only read, and may be running; the fork does not refer to it again.
    ///
    /// **Effects are not undone.** The tool calls of `from` at and after `turn` are
    /// dropped from the fork's log, not from the world, and are returned in
    /// [`Forked::dropped`], with whether each was left open. The fork's model may make
    /// such a call again, under the fork's own [`IdempotencyKey`](crate::IdempotencyKey)
    /// and [`FencingToken`](crate::FencingToken), which carry the fork's start id. Fork
    /// after the last effect you want kept, and warn about or refuse the dropped calls
    /// as the host sees fit.
    ///
    /// The fork keeps `from`'s model: this agent's model must be it.
    ///
    /// **Retry-safe**, as `start` is: when `to` already is this fork of `from` before
    /// `turn`, this returns `Ok` and writes nothing, with the dropped calls read again
    /// from `from`, which may hold more of them by then if it is still running; with an
    /// empty list when `from` was deleted meanwhile. A `to` that holds any other run is
    /// [`RunError::RunIdReused`], also when `from` was deleted and its id started again.
    ///
    /// Nothing is written to `from`, ever, and nothing to `to` on an error. The errors:
    /// [`RunError::NotFound`] for a `from` with no event; [`RunError::LogTooNew`] for a
    /// `from` with an event this build cannot read; [`RunError::ModelUnavailable`] and
    /// [`RunError::ModelChanged`]; [`RunError::Divergence`] or
    /// [`RunError::Incompatible`] when the events before the fork point do not replay;
    /// [`RunError::ForkPoint`] when the replay does not reach the fork point: `from`
    /// ends before it, has a call open before it, or `turn` is not a turn of it;
    /// [`RunError::RunIdReused`]; [`RunError::Busy`] while this value drives `to`; and,
    /// while it waits for `to`'s lease, [`RunError::Suspended`] when a
    /// [`suspend`](Self::suspend) of `to` ends the wait.
    pub async fn fork(&self, from: &RunId, turn: u32, to: RunId) -> Result<Forked, RunError> {
        let busy = self.runs.enter(&to)?;
        let watch = self.watch(&busy);
        let existing = self.storage.load(&to, Seq::ZERO).await?;
        if !existing.is_empty() {
            return self.forked_again(from, turn, &existing).await;
        }
        let source = self.storage.load(from, Seq::ZERO).await?;
        let plan = self.plan(from, turn, &source, watch.clone()).await?;
        let lease = self.acquire(&to, &watch).await?;
        let result = self
            .renewed(&lease, async {
                // Again under the lease: a retry may have made the fork meanwhile.
                let existing = self.storage.load(&to, Seq::ZERO).await?;
                if !existing.is_empty() {
                    return self.forked_again(from, turn, &existing).await;
                }
                let last = self
                    .storage
                    .append(&to, &lease.fence, Seq::ZERO, &plan.rows)
                    .await?;
                if last.get() != plan.rows.len() as u64 {
                    return Err(RunError::Internal(format!(
                        "the storage answered seq {last} to an append of {} events",
                        plan.rows.len()
                    )));
                }
                Ok(Forked {
                    dropped: plan.dropped,
                })
            })
            .await;
        // On every return path; a release that fails leaves the lease to expire.
        let _ = self.storage.release(&lease).await;
        drop(busy);
        result
    }

    /// The retry rule: `to` already has events. `Ok` when it is this fork.
    async fn forked_again(
        &self,
        from: &RunId,
        turn: u32,
        existing: &[StoredEvent],
    ) -> Result<Forked, RunError> {
        // A `to` written by a newer build is that build's to read.
        check_formats(existing)?;
        let Some(origin) = existing.first().and_then(fork_origin) else {
            return Err(RunError::RunIdReused);
        };
        if origin.run != *from || origin.turn != turn {
            return Err(RunError::RunIdReused);
        }
        let source = self.storage.load(from, Seq::ZERO).await?;
        let Some(first) = source.first() else {
            // The source was deleted: there is nothing to read the dropped calls from.
            return Ok(Forked {
                dropped: Vec::new(),
            });
        };
        check_formats(&source)?;
        if start_of(first) != Some(origin.start) {
            return Err(RunError::RunIdReused);
        }
        Ok(Forked {
            dropped: dropped(&source, turn)?,
        })
    }

    /// Finds the fork point by a dry replay of `source`, and builds the fork's rows.
    /// Writes nothing.
    async fn plan(
        &self,
        from: &RunId,
        turn: u32,
        source: &[StoredEvent],
        watch: Watch,
    ) -> Result<Plan, RunError> {
        let Some(first) = source.first() else {
            return Err(RunError::NotFound);
        };
        check_formats(source)?;
        let written_by = versions(first);
        let started = match first.decode() {
            Ok(Event::RunStarted(started)) => started,
            Ok(other) => {
                return Err(crate::driver::open::grammar_first(first.seq, &other));
            }
            Err(error) => return Err(RunError::Decode(error).written_by(written_by.as_ref())),
        };
        let model = self.model()?;
        let current = model.label();
        if current != started.model {
            return Err(RunError::ModelChanged {
                recorded: started.model.clone(),
                current,
            });
        }

        // Only the prefix before the fork point is decoded and replayed.
        let prefix = &source[..prefix_len(source, turn)?];
        let incompatible = |error: RunError| error.written_by(written_by.as_ref());
        let events = decode(prefix).map_err(incompatible)?;
        if has_fatal(&events) {
            return Err(RunError::ForkPoint { turn });
        }
        let log = Log::replay(events).map_err(incompatible)?;
        let writer = Writer {
            storage: &self.storage,
            clock: &*self.options.clock,
            run: from.clone(),
            // Never used: a dry take commits nothing, and refuses before it would.
            fence: Fence {
                owner: self.owner.clone(),
                epoch: 0,
            },
            log,
            progress: None,
        };
        let history = started.history.iter().cloned().map(Arc::new).collect();
        let mut run = AgentRun::from_spec(&started.spec, started.prompt.clone(), Some(history));
        let mut take = Take {
            writer,
            agent: &self.agent,
            model,
            started: started.clone(),
            context: ToolContext::new(),
            watch,
            fork_at: Some(turn),
            pollers: &self.pollers,
            park_after_ms: self.options.park_after_ms,
        };
        let copied = dry_replay(&mut take, &mut run, turn)
            .await
            .map_err(incompatible)?;

        let now = self.options.clock.now_ms();
        let mut rows = Vec::with_capacity(copied.len() + 2);
        let origin = ForkOrigin::new(from.clone(), started.start.clone(), turn);
        rows.push(fork_started(first, origin, now)?);
        for seq in copied {
            // The source's seqs run from 1 with no gap (the grammar checked the prefix).
            let row = usize::try_from(seq.get().saturating_sub(1))
                .ok()
                .and_then(|position| source.get(position))
                .filter(|row| row.seq == seq)
                .ok_or_else(|| {
                    RunError::Internal(format!("event {seq} was read but not loaded"))
                })?;
            let kind = kind::of(&row.kind).ok_or_else(|| {
                RunError::Internal(format!("event {seq} decoded with an unknown kind"))
            })?;
            rows.push(NewEvent {
                format: row.format,
                kind,
                at_ms: row.at_ms,
                body: row.body.clone(),
            });
        }
        rows.push(
            Event::RunSuspended(RunSuspended {})
                .encode(now)
                .map_err(RunError::Encode)?,
        );
        Ok(Plan {
            rows,
            dropped: dropped(source, turn)?,
        })
    }
}

/// The fork's `RunStarted`: the source's, as stored, with a new start id and `origin`.
/// The Rig values in it are not serialised again. A format 1 body is format 2's less
/// `fork`, so setting `fork` upcasts it; a later format that changes `RunStarted` must
/// upcast the body before this.
fn fork_started(first: &StoredEvent, origin: ForkOrigin, at_ms: u64) -> Result<NewEvent, RunError> {
    let json = |source| {
        RunError::Decode(DecodeError::Json {
            seq: first.seq,
            source,
        })
    };
    let mut body: Value = serde_json::from_str(&first.body).map_err(json)?;
    let Some(fields) = body.as_object_mut() else {
        return Err(RunError::Internal(
            "a `RunStarted` body is not an object".into(),
        ));
    };
    fields.insert(
        "start".into(),
        Value::String(uuid::Uuid::new_v4().simple().to_string()),
    );
    fields.insert(
        "fork".into(),
        serde_json::to_value(origin).map_err(RunError::Encode)?,
    );
    let row = NewEvent {
        format: LOG_FORMAT,
        kind: kind::RUN_STARTED,
        at_ms,
        body: serde_json::to_string(&body).map_err(RunError::Encode)?,
    };
    // As every event is, before it is written.
    StoredEvent::from_new(Seq::new(1), &row)
        .decode()
        .map_err(RunError::Decode)?;
    Ok(row)
}

/// The `fork` of a stored `RunStarted`, read as JSON: `None` when it is not a fork, or
/// not a `RunStarted`.
fn fork_origin(first: &StoredEvent) -> Option<ForkOrigin> {
    if first.kind != kind::RUN_STARTED {
        return None;
    }
    let mut body: Value = serde_json::from_str(&first.body).ok()?;
    serde_json::from_value(body.get_mut("fork")?.take()).ok()
}

/// The start id of a stored `RunStarted`, read as JSON.
fn start_of(first: &StoredEvent) -> Option<String> {
    if first.kind != kind::RUN_STARTED {
        return None;
    }
    let body: Value = serde_json::from_str(&first.body).ok()?;
    body.get("start")?.as_str().map(str::to_owned)
}
