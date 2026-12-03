//! Two workers on one run (design note, section 26).
//!
//! A [`Duel`] runs processes of a ticking world in rounds: each side the round names is
//! polled once, then the time moves one tick. A side that is not polled is frozen: its
//! take is kept, does nothing, and goes on from where it was when it is polled again.
//!
//! [`audit`] reads the world's journal, which every storage call and tool effect is
//! written to in order with its process, and checks the fencing invariants E1 to E5 of
//! the design note on it. [`Duel::check`] adds what each take returned and the oracle of
//! `common::world`.

use std::collections::{BTreeMap, BTreeSet};
use std::task::{Context, Poll};

use futures::future::LocalBoxFuture;
use futures::task::noop_waker;
use rig_durable::{Acquired, Event, Fence, RunError};

use super::world::{
    Answered, Cut, Did, Entry, Mode, Pending, Process, Ran, References, Take, Verdict, World,
    clone_result, ensure, json,
};

/// What a side does when it is polled with no take under way.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Act {
    /// A take of the run in this mode, by this entry.
    Take(Mode, Entry),
    /// `abandon` of the run.
    Abandon,
}

/// How one take of a duel ended.
#[derive(Debug)]
pub enum Ended {
    /// A take of the run.
    Run(Box<Take>),
    /// An `abandon`.
    Abandon(Result<(), RunError>),
}

impl Ended {
    /// It ended with `LeaseLost`.
    pub fn lease_lost(&self) -> bool {
        match self {
            Ended::Run(take) => matches!(take.ended, Some(Err(RunError::LeaseLost))),
            Ended::Abandon(result) => matches!(result, Err(RunError::LeaseLost)),
        }
    }
}

enum Current<'p> {
    Run(Pending<'p>, Mode, usize),
    Abandon(LocalBoxFuture<'p, Result<(), RunError>>),
}

/// One worker of a duel: a process and what it does.
pub struct Side<'p> {
    /// The process.
    pub process: &'p Process<'p>,
    /// What each of its takes does.
    pub act: Act,
    /// Takes the run again after a take that lost its lease, as a host would.
    pub retake: bool,
    /// A streamed take's host yields after each item (`Process::begin_with`).
    pub stepwise: bool,
    current: Option<Current<'p>>,
    /// Its polls so far, over all its takes.
    pub polls: usize,
    /// Its takes begun so far.
    pub begun: usize,
    lost: bool,
}

impl<'p> Side<'p> {
    /// A side that does `act` once.
    pub fn new(process: &'p Process<'p>, act: Act) -> Self {
        Self {
            process,
            act,
            retake: false,
            stepwise: false,
            current: None,
            polls: 0,
            begun: 0,
            lost: false,
        }
    }

    /// The same side, taking the run again after it lost its lease.
    pub fn retaking(mut self) -> Self {
        self.retake = true;
        self
    }

    /// The same side, whose streamed takes move on by one item a poll at most.
    pub fn stepwise(mut self) -> Self {
        self.stepwise = true;
        self
    }

    /// Whether it has nothing more to do.
    pub fn done(&self) -> bool {
        self.current.is_none() && self.begun > 0 && !(self.retake && self.lost)
    }

    /// Polls it once, beginning a take if none is under way; its end, if it ended.
    fn poll(&mut self) -> Option<Ended> {
        if self.done() {
            return None;
        }
        if self.current.is_none() {
            self.begun += 1;
            self.current = Some(match self.act {
                Act::Take(mode, entry) => {
                    let pending = self.process.begin_with(mode, entry, self.stepwise);
                    Current::Run(pending, mode, self.polls)
                }
                Act::Abandon => Current::Abandon(self.process.abandon()),
            });
        }
        self.polls += 1;
        let ended = match self.current.as_mut().unwrap() {
            Current::Run(pending, mode, from) => pending.poll_once().map(|result| {
                Ended::Run(Box::new(Take {
                    mode: *mode,
                    cut: Cut::None,
                    polls: self.polls - *from,
                    ended: Some(result),
                    suspended: None,
                    waited_for_lease: false,
                    progress: pending.progress(),
                }))
            }),
            Current::Abandon(future) => {
                let waker = noop_waker();
                match future.as_mut().poll(&mut Context::from_waker(&waker)) {
                    Poll::Ready(result) => Some(Ended::Abandon(result)),
                    Poll::Pending => None,
                }
            }
        };
        if let Some(ended) = &ended {
            self.current = None;
            self.lost = ended.lease_lost();
        }
        ended
    }
}

/// Sides polled in rounds on a ticking world.
pub struct Duel<'p> {
    /// The world.
    pub world: &'p World,
    /// The sides, polled in this order in a round, or the reverse.
    pub sides: Vec<Side<'p>>,
    /// Poll the sides in reverse order.
    pub reverse: bool,
    /// The rounds so far.
    pub rounds: usize,
    /// Each take that ended, in the order they ended: the side, the shared time, and
    /// how it ended.
    pub ended: Vec<(usize, u64, Ended)>,
}

impl<'p> Duel<'p> {
    /// A duel of `sides` on `world`, which must tick.
    pub fn new(world: &'p World, sides: Vec<Side<'p>>) -> Self {
        Self {
            world,
            sides,
            reverse: false,
            rounds: 0,
            ended: Vec::new(),
        }
    }

    /// One round: each side that `polled` names is polled once, then the time moves.
    pub fn round(&mut self, polled: &[bool]) {
        let count = self.sides.len();
        for k in 0..count {
            let i = if self.reverse { count - 1 - k } else { k };
            if polled.get(i).copied().unwrap_or(false)
                && let Some(ended) = self.sides[i].poll()
            {
                self.ended.push((i, self.world.now(), ended));
            }
        }
        self.world.tick();
        self.rounds += 1;
        assert!(self.rounds < 100_000, "the duel does not end");
    }

    /// Rounds polling the sides `polled` names, while `keep` holds and a side has
    /// something to do.
    pub fn run_while(&mut self, polled: &[bool], keep: impl Fn(&Self) -> bool) {
        while !self.done() && keep(self) {
            self.round(polled);
        }
    }

    /// Rounds polling every side until none has anything to do.
    pub fn finish(&mut self) {
        let all = vec![true; self.sides.len()];
        self.run_while(&all, |_| true);
    }

    /// Whether no side has anything more to do.
    pub fn done(&self) -> bool {
        self.sides.iter().all(Side::done)
    }

    /// The ends of side `i`'s takes.
    pub fn ends_of(&self, i: usize) -> impl Iterator<Item = &Ended> {
        self.ended
            .iter()
            .filter(move |(side, _, _)| *side == i)
            .map(|(_, _, ended)| ended)
    }

    /// When side `i`'s last take ended, on the shared clock.
    pub fn ended_at(&self, i: usize) -> Option<u64> {
        self.ended
            .iter()
            .rev()
            .find(|(side, _, _)| *side == i)
            .map(|(_, at, _)| *at)
    }

    /// Checks a duel that is done: the journal ([`audit`]); every take ended with the
    /// run's recorded outcome, `LeaseLost`, or one of `also`; every `abandon` with
    /// `Ok(())` or `LeaseLost`; and, when a take returned the run's end, the oracle of
    /// `World::check` against the `references` of the last take's mode. Moves the takes
    /// out.
    pub fn check<'r>(
        &mut self,
        references: impl Fn(Mode) -> &'r References,
        also: &[fn(&RunError) -> bool],
    ) -> Result<(Option<Verdict>, Audit), String> {
        ensure(self.done(), "the duel is not done".into())?;
        let audit = audit(self.world)?;
        let events = self.world.events();
        let recorded = match events.last() {
            Some(Event::RunFinished(finished)) => Some(finished.outcome.clone()),
            _ => None,
        };
        let mut result = None;
        let mut takes = Vec::new();
        for (side, _, ended) in std::mem::take(&mut self.ended) {
            match ended {
                Ended::Run(take) => {
                    match take.ended.as_ref().unwrap() {
                        Err(RunError::LeaseLost) => {}
                        Err(error) if also.iter().any(|allowed| allowed(error)) => {}
                        end @ (Ok(_) | Err(RunError::Failed(_))) => {
                            let same = match (&recorded, end) {
                                (Some(Ok(recorded)), Ok(end)) => json(recorded) == json(end),
                                (Some(Err(recorded)), Err(RunError::Failed(end))) => {
                                    recorded == end
                                }
                                _ => false,
                            };
                            ensure(
                                same,
                                format!("side {side} returned what the log does not hold"),
                            )?;
                            result.get_or_insert_with(|| clone_result(end));
                        }
                        Err(error) => return Err(format!("side {side} failed: {error}")),
                    }
                    takes.push(*take);
                }
                Ended::Abandon(Ok(()) | Err(RunError::LeaseLost)) => {}
                Ended::Abandon(Err(error)) => {
                    return Err(format!("side {side}'s abandon failed: {error}"));
                }
            }
        }
        let Some(result) = result else {
            return Ok((None, audit));
        };
        let last = takes.last().unwrap().mode;
        let mixed = takes.iter().any(|take| take.mode != last);
        let ran = Ran {
            takes,
            result,
            overlapping: true,
        };
        let verdict = self.world.check(&ran, references(last), mixed)?;
        Ok((Some(verdict), audit))
    }
}

/// What [`audit`] found in a journal.
#[derive(Clone, Debug, Default)]
pub struct Audit {
    /// Leases taken while not released: once expired, or reclaimed by the same owner.
    pub takeovers: usize,
    /// Of these, the ones reclaimed.
    pub reclaims: usize,
    /// For each takeover of an expired lease: the `now` its taker passed, less the
    /// expiry.
    pub lateness: Vec<u64>,
    /// Successful renewals.
    pub renewals: usize,
    /// Successful renewals of a lease that had expired, before anyone took it.
    pub renewed_after_expiry: usize,
    /// Renewals that found the lease taken.
    pub lost_by_renewal: usize,
    /// Appends refused as fenced.
    pub lost_by_append: usize,
    /// Effects of `append_to_note` started after the lease of their intent's take was
    /// taken over: a frozen worker's late call.
    pub late_unsafe: usize,
    /// The same for `search_notes`.
    pub late_safe: usize,
    /// Keys under which two processes ran a tool.
    pub shared_keys: usize,
    /// Each lease write, `acquire` taking it or `renew` extending it: the process and
    /// the `now` it passed.
    pub lease_writes: Vec<(usize, u64)>,
    /// Polls of long tools' work.
    pub polls: usize,
    /// Cancels of long tools' work.
    pub cancels: usize,
}

/// The lease row as the journal tells it.
struct Holder {
    fence: Fence,
    expires: u64,
    released: bool,
}

/// A tool call's intent, as one process's accepted append recorded it.
struct Intent {
    process: usize,
    turn: u32,
    index: u32,
    name: String,
    fence: Fence,
    used: bool,
}

/// Checks the world's journal against the design note's fencing invariants (section 26):
///
/// - every take of the lease is the next epoch (E1), and takes a lease only once it was
///   released, or at a `now` at or past its expiry, or by the same owner reclaiming it;
///   every lease taken or renewed expires a TTL after the `now` its writer passed, and
///   every `Held` answer names the holder and its expiry;
/// - an append is accepted only under the fence that holds the row (E2, E3), and a
///   fenced append or a renewal answered `None` comes from a fence that does not;
/// - a renewal succeeds only for the fence that holds the row, and never after its
///   release (E4); a take told by a renewal or an append that it lost the lease
///   appends nothing more and starts no effect;
/// - each tool effect follows an accepted append of the same take that recorded the
///   call's intent, with the call's key, and no intent is run twice (E5); an intent
///   left unrun when its take released the lease is not run later;
/// - `append_to_note`, the tool not safe to repeat, runs at most once under a key.
pub fn audit(world: &World) -> Result<Audit, String> {
    let ttl = world.options.lease_ttl_ms;
    let mut audit = Audit::default();
    let mut holder: Option<Holder> = None;
    let mut intents: Vec<Intent> = Vec::new();
    // The fences of takes that learned they lost the lease.
    let mut stopped: Vec<Fence> = Vec::new();
    let mut keys: BTreeMap<String, BTreeSet<usize>> = BTreeMap::new();
    let mut unsafe_keys: BTreeSet<String> = BTreeSet::new();
    // The calls each take closed, by its epoch, turn and index.
    let mut closed: BTreeSet<(u64, u32, u32)> = BTreeSet::new();
    for (i, record) in world.journal.records().iter().enumerate() {
        let at = |what: &str| format!("journal {i}: {what}: {record:?}");
        let process = record.process;
        match &record.did {
            Did::Acquire {
                owner,
                now,
                reclaim,
                answer: Acquired::Taken(lease),
            } => {
                let process = process.ok_or_else(|| at("no process"))?;
                ensure(
                    lease.expires_at_ms == now + ttl,
                    at("a lease that does not expire a TTL after its take"),
                )?;
                let previous = holder.as_ref().map_or(0, |held| held.fence.epoch);
                ensure(
                    lease.fence.epoch == previous + 1,
                    at("a take that is not the next epoch"),
                )?;
                if let Some(held) = &holder
                    && !held.released
                {
                    let lapsed = *now >= held.expires;
                    let reclaimed = *reclaim && *owner == held.fence.owner;
                    ensure(lapsed || reclaimed, at("a lease taken before it lapsed"))?;
                    audit.takeovers += 1;
                    if lapsed {
                        audit.lateness.push(now - held.expires);
                    } else {
                        audit.reclaims += 1;
                    }
                }
                audit.lease_writes.push((process, *now));
                holder = Some(Holder {
                    fence: lease.fence.clone(),
                    expires: lease.expires_at_ms,
                    released: false,
                });
            }
            Did::Acquire {
                owner,
                now,
                reclaim,
                answer:
                    Acquired::Held {
                        owner: holding,
                        expires_at_ms,
                    },
            } => {
                let held = holder.as_ref().ok_or_else(|| at("held, with no lease"))?;
                ensure(
                    !held.released
                        && *now < held.expires
                        && !(*reclaim && *owner == held.fence.owner),
                    at("held, though the lease could be taken"),
                )?;
                ensure(
                    *holding == held.fence.owner && *expires_at_ms == held.expires,
                    at("held, by another holder or until another time"),
                )?;
            }
            Did::Renew {
                fence,
                now,
                answer: Some(expires),
            } => {
                let held = holder
                    .as_mut()
                    .ok_or_else(|| at("renewed, with no lease"))?;
                ensure(
                    *fence == held.fence,
                    at("a take that lost the lease renewed it"),
                )?;
                ensure(!held.released, at("renewed after its release"))?;
                ensure(
                    *expires == now + ttl,
                    at("a renewal that does not extend the lease by a TTL"),
                )?;
                audit.renewals += 1;
                audit.renewed_after_expiry += usize::from(*now >= held.expires);
                audit.lease_writes.push((process.unwrap(), *now));
                held.expires = *expires;
            }
            Did::Renew {
                fence,
                answer: None,
                ..
            } => {
                ensure(
                    holder.as_ref().is_some_and(|held| held.fence != *fence),
                    at("a renewal refused to the fence that holds the row"),
                )?;
                audit.lost_by_renewal += 1;
                stopped.push(fence.clone());
            }
            Did::Release { fence } => {
                if let Some(held) = holder.as_mut()
                    && held.fence == *fence
                {
                    held.released = true;
                }
                // The take has ended: an intent it did not run is never run.
                intents.retain(|intent| intent.used || intent.fence != *fence);
            }
            Did::Append {
                fence,
                events,
                answer,
            } => {
                ensure(
                    !stopped.contains(fence),
                    at("an append of a take that learned it lost the lease"),
                )?;
                let holds = holder.as_ref().is_some_and(|held| held.fence == *fence);
                match answer {
                    Answered::Accepted => {
                        ensure(holds, at("an append of a fence that lost the row"))?;
                        for event in events {
                            match event {
                                Event::ToolCallFinished(e) => {
                                    closed.insert((fence.epoch, e.turn, e.index));
                                }
                                Event::ToolCallInterrupted(e) => {
                                    closed.insert((fence.epoch, e.turn, e.index));
                                }
                                _ => {}
                            }
                        }
                        for event in events {
                            if let Event::ToolCallStarted(started) = event {
                                intents.push(Intent {
                                    process: process.unwrap(),
                                    turn: started.turn,
                                    index: started.index,
                                    name: started.name.clone(),
                                    fence: fence.clone(),
                                    used: false,
                                });
                            }
                        }
                    }
                    Answered::Fenced => {
                        ensure(!holds, at("an append fenced under the row's fence"))?;
                        audit.lost_by_append += 1;
                        stopped.push(fence.clone());
                    }
                    Answered::Failed(_) => {}
                }
            }
            Did::Ran { tool, key, token } => {
                let process = process.ok_or_else(|| at("a tool ran with no process"))?;
                let key = key.as_ref().ok_or_else(|| at("a tool ran with no key"))?;
                ensure(key.run == world.id, at("a key of another run"))?;
                let token = token
                    .as_ref()
                    .ok_or_else(|| at("a tool ran with no token"))?;
                ensure(
                    (&token.run, &token.start) == (&key.run, &key.start),
                    at("a token of another run than its key"),
                )?;
                // A take dropped before its tool ran leaves its intent unused: the
                // intent of a later take of the same process is matched by its epoch.
                let mine = |intent: &Intent| {
                    !intent.used
                        && intent.process == process
                        && (intent.turn, intent.index) == (key.turn, key.index)
                        && intent.name == *tool
                };
                ensure(
                    intents.iter().any(mine),
                    at("a tool ran with no intent of its own process"),
                )?;
                let intent = intents
                    .iter_mut()
                    .find(|intent| mine(intent) && intent.fence.epoch == token.epoch)
                    .ok_or_else(|| at("a token whose epoch is not its intent's take"))?;
                intent.used = true;
                ensure(
                    !stopped.contains(&intent.fence),
                    at("an effect of a take that learned it lost the lease"),
                )?;
                // The token is the epoch of the take that committed the intent.
                ensure(
                    token.epoch == intent.fence.epoch,
                    at("a token whose epoch is not its intent's take"),
                )?;
                if *tool == "append_to_note" {
                    ensure(
                        unsafe_keys.insert(key.to_string()),
                        at("`append_to_note` ran twice under one key"),
                    )?;
                }
                let late = holder
                    .as_ref()
                    .is_none_or(|held| held.fence != intent.fence);
                if late {
                    // A later take holds or held the run: the late effect's token is
                    // lower, so a system that saw the later take refuses it.
                    ensure(
                        holder
                            .as_ref()
                            .is_none_or(|held| token.epoch < held.fence.epoch),
                        at("a late effect whose token is not below the holder's"),
                    )?;
                    match *tool {
                        "append_to_note" => audit.late_unsafe += 1,
                        _ => audit.late_safe += 1,
                    }
                }
                keys.entry(key.to_string()).or_default().insert(process);
            }
            Did::Polled { key, token, .. } => {
                let token = token.as_ref().ok_or_else(|| at("a poll with no token"))?;
                ensure(key.is_some(), at("a poll with no key"))?;
                ensure(
                    !stopped.iter().any(|fence| fence.epoch == token.epoch),
                    at("a poll of a take that learned it lost the lease"),
                )?;
                audit.polls += 1;
            }
            Did::Cancelled { key, token, .. } => {
                let key = key.as_ref().ok_or_else(|| at("a cancel with no key"))?;
                let token = token.as_ref().ok_or_else(|| at("a cancel with no token"))?;
                ensure(
                    !stopped.iter().any(|fence| fence.epoch == token.epoch),
                    at("a cancel by a take that learned it lost the lease"),
                )?;
                ensure(
                    closed.contains(&(token.epoch, key.turn, key.index)),
                    at("a cancel before its take committed the call's close"),
                )?;
                audit.cancels += 1;
            }
        }
    }
    audit.shared_keys = keys.values().filter(|runs| runs.len() > 1).count();
    Ok(audit)
}
