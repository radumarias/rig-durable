//! The kill tests of row D-07 (design note, section 26): a second worker takes a run
//! over, also from a worker frozen between a tool call's intent and its effect. No tool
//! not safe to repeat runs twice, and a safe one runs again only under the same
//! idempotency key; a second worker cannot take a run whose lease is being renewed, and
//! takes it over only once the lease has lapsed.
//!
//! The duels, the journal and its audit are in `common::duel`; the world and the oracle
//! in `common::world`.

mod common;

use std::sync::Arc;
use std::task::{Context, Poll};

use common::duel::*;
use common::world::*;
use futures::FutureExt;
use futures::future::LocalBoxFuture;
use futures::task::noop_waker;
use rig_durable::{Acquired, DurableOptions, Event, FailureKind, RunError};

const MODES: [Mode; 2] = [Mode::Unary, Mode::Streamed];

/// A world's model and the unbroken runs it is compared with.
struct Script {
    shape: Shape,
    flaky: bool,
    restart_limit: u32,
    long: Option<LongSpec>,
    unary: References,
    streamed: References,
}

impl Script {
    fn new(shape: Shape, flaky: bool, restart_limit: u32) -> Self {
        Self {
            shape,
            flaky,
            restart_limit,
            long: None,
            unary: References::with(shape, flaky, Mode::Unary, restart_limit, true),
            streamed: References::with(shape, flaky, Mode::Streamed, restart_limit, true),
        }
    }

    /// Section 8's two calls, made long (design note, section 31).
    fn long(spec: LongSpec) -> Self {
        let of = |mode| References::long(Shape::Section8, false, mode, 5, true, spec);
        Self {
            shape: Shape::Section8,
            flaky: false,
            restart_limit: 5,
            long: Some(spec),
            unary: of(Mode::Unary),
            streamed: of(Mode::Streamed),
        }
    }

    /// Section 8's two calls in one reply.
    fn section8() -> Self {
        Self::new(Shape::Section8, false, 5)
    }

    /// One call a turn.
    fn one_call_a_turn() -> Self {
        Self::new(Shape::ThreeTurns, false, 5)
    }

    /// One call a turn, each request failing once, with a backoff longer than the lease.
    fn three_turns() -> Self {
        Self::new(Shape::ThreeTurns, true, 5)
    }

    fn references(&self, mode: Mode) -> &References {
        match mode {
            Mode::Unary => &self.unary,
            Mode::Streamed => &self.streamed,
        }
    }

    fn world(&self, slow: bool) -> World {
        let mut world = World::ticking(self.shape, self.flaky, self.restart_limit, slow);
        world.long = self.long;
        world
    }

    /// The polls of an unbroken take in `mode`, on a ticking world: one a round.
    fn polls(&self, mode: Mode, slow: bool) -> usize {
        let world = self.world(slow);
        let a = world.process();
        let mut duel = Duel::new(&world, vec![Side::new(&a, Act::Take(mode, Entry::Auto))]);
        duel.finish();
        let polls = duel.sides[0].polls;
        let (verdict, audit) = checked(&mut duel, self, &[], &"an unbroken take");
        assert!(!verdict.unwrap().told);
        assert_eq!(audit.takeovers, 0);
        polls
    }
}

/// [`Duel::check`] against `script`'s references, which panics with the log and the
/// journal when the check fails.
fn checked(
    duel: &mut Duel<'_>,
    script: &Script,
    also: &[fn(&RunError) -> bool],
    what: &dyn std::fmt::Debug,
) -> (Option<Verdict>, Audit) {
    let world = duel.world;
    duel.check(|mode| script.references(mode), also)
        .unwrap_or_else(|error| {
            panic!(
                "{error}\n{what:?}\nkinds {:?}\njournal {:#?}",
                world.events().iter().map(Event::kind).collect::<Vec<_>>(),
                world.journal.records()
            )
        })
}

/// The index of the journal's first record that `wanted` holds for.
fn first(world: &World, wanted: impl Fn(&Record) -> bool) -> Option<usize> {
    world.journal.records().iter().position(wanted)
}

/// Process `p` took the lease.
fn took(p: usize) -> impl Fn(&Record) -> bool {
    move |record| {
        record.process == Some(p)
            && matches!(
                record.did,
                Did::Acquire {
                    answer: Acquired::Taken(_),
                    ..
                }
            )
    }
}

/// Process `p` released its lease.
fn released(p: usize) -> impl Fn(&Record) -> bool {
    move |record| record.process == Some(p) && matches!(record.did, Did::Release { .. })
}

/// Process `p` ran `tool`.
fn ran(p: usize, tool: &'static str) -> impl Fn(&Record) -> bool {
    move |record| {
        record.process == Some(p)
            && matches!(record.did, Did::Ran { tool: name, .. } if name == tool)
    }
}

/// An append of process `p` that the storage accepted holds an event `wanted` holds
/// for.
fn committed(p: usize, wanted: impl Fn(&Event) -> bool) -> impl Fn(&Record) -> bool {
    move |record| {
        record.process == Some(p)
            && matches!(&record.did, Did::Append { events, answer: Answered::Accepted, .. }
                if events.iter().any(&wanted))
    }
}

/// The intent of a call to `tool`.
fn intent_of(tool: &'static str) -> impl Fn(&Event) -> bool {
    move |event| matches!(event, Event::ToolCallStarted(started) if started.name == tool)
}

fn run_started(event: &Event) -> bool {
    matches!(event, Event::RunStarted(_))
}

fn any_event(_: &Event) -> bool {
    true
}

fn kinds(world: &World) -> Vec<&'static str> {
    world.events().iter().map(Event::kind).collect()
}

fn resumed(world: &World) -> bool {
    world
        .events()
        .iter()
        .any(|event| matches!(event, Event::RunResumed(_)))
}

fn suspended(error: &RunError) -> bool {
    matches!(error, RunError::Suspended)
}

/// Polls `future` once.
fn poll_once<T>(future: &mut LocalBoxFuture<'_, T>) -> Option<T> {
    let waker = noop_waker();
    match future.as_mut().poll(&mut Context::from_waker(&waker)) {
        Poll::Ready(value) => Some(value),
        Poll::Pending => None,
    }
}

/// The `now` of each of process `p`'s lease writes, taking or renewing.
fn writes_of(audit: &Audit, p: usize) -> Vec<u64> {
    audit
        .lease_writes
        .iter()
        .filter(|(process, _)| *process == p)
        .map(|(_, now)| *now)
        .collect()
}

/// The lease is written again at most a third of its TTL, and a tick or two, after the
/// last write: the renewal's sleep, then the yield after each renewal.
fn assert_renewed_in_time(writes: &[u64]) {
    for pair in writes.windows(2) {
        assert!(
            pair[1] - pair[0] <= TTL / 3 + 2,
            "lease writes at {writes:?}"
        );
    }
}

/// T1: a worker that arrives while a run is driven, by `start`, `resume` or `abandon`,
/// waits while every step lasts longer than the lease, and takes the lease only once
/// the first released it; it then returns the first's outcome, or abandons nothing.
#[test]
fn a_lease_being_renewed_is_not_taken_over() {
    let script = Script::section8();
    for mode in MODES {
        let rounds = script.polls(mode, true);
        for act in [
            Act::Take(mode, Entry::Start),
            Act::Take(mode, Entry::Auto),
            Act::Abandon,
        ] {
            for later in (0..rounds).step_by(7) {
                let world = script.world(true);
                let (a, b) = (world.process(), world.process());
                let mut duel = Duel::new(
                    &world,
                    vec![
                        Side::new(&a, Act::Take(mode, Entry::Auto)),
                        Side::new(&b, act),
                    ],
                );
                // A alone until its `RunStarted` is stored, and `later` rounds more.
                duel.run_while(&[true, false], |duel| {
                    first(duel.world, committed(0, run_started)).is_none()
                });
                let arrives = duel.rounds + later;
                duel.run_while(&[true, false], |duel| duel.rounds < arrives);
                duel.finish();
                let what = (mode, act, later);
                assert!(!duel.ends_of(0).any(Ended::lease_lost), "{what:?}");
                let lasted = duel.ended_at(0).unwrap() - 1_000;
                let (verdict, audit) = checked(&mut duel, &script, &[], &what);
                let verdict = verdict.unwrap();
                assert!(lasted > 2 * TTL, "{what:?}: the take lasted {lasted}");
                assert_eq!(audit.takeovers, 0, "{what:?}: {audit:#?}");
                assert_eq!(audit.renewed_after_expiry, 0, "{what:?}: {audit:#?}");
                assert_renewed_in_time(&writes_of(&audit, 0));
                let release = first(&world, released(0)).unwrap();
                assert!(
                    first(&world, took(1)).is_none_or(|taken| taken > release),
                    "{what:?}"
                );
                assert!(
                    first(&world, committed(1, any_event)).is_none(),
                    "{what:?}: B wrote to the log"
                );
                assert!(!resumed(&world), "{what:?}");
                assert_eq!(
                    (verdict.told, verdict.counted, verdict.appends),
                    (false, 0, 1)
                );
            }
        }
    }
}

/// Section 26, blocking point 2 of the review: a suspend grace longer than the lease.
/// A is suspended while a tool call lasting twice the lease runs; B, polled every round,
/// is told the lease is held through the whole grace and takes it only after A's
/// release. B's resume of the suspended run is not a restart, so a limit of one
/// restart is not reached.
#[test]
fn a_suspend_grace_longer_than_the_lease_keeps_the_lease() {
    let script = Script::new(Shape::Section8, false, 1);
    for mode in MODES {
        let world = script.world(true);
        let (a, b) = (world.process(), world.process());
        let mut duel = Duel::new(
            &world,
            vec![
                Side::new(&a, Act::Take(mode, Entry::Auto)),
                Side::new(&b, Act::Take(mode, Entry::Auto)),
            ],
        );
        duel.run_while(&[true, false], |duel| {
            first(duel.world, ran(0, "search_notes")).is_none()
        });
        let signalled = world.now();
        let mut suspend = a.agent.suspend(&world.id).boxed_local();
        assert!(poll_once(&mut suspend).is_none(), "the signal is raised");
        let mut stopped = None;
        while !duel.done() {
            duel.round(&[true, true]);
            if stopped.is_none() {
                stopped = poll_once(&mut suspend);
            }
        }
        assert!(matches!(stopped, Some(Ok(()))), "{stopped:?}");
        assert!(
            duel.ends_of(0).all(|ended| matches!(
                ended,
                Ended::Run(take) if matches!(take.ended, Some(Err(RunError::Suspended)))
            )),
            "{mode:?}"
        );
        let grace = duel.ended_at(0).unwrap() - signalled;
        let (verdict, audit) = checked(&mut duel, &script, &[suspended], &mode);
        let verdict = verdict.unwrap();
        assert!(
            grace > TTL && grace <= GRACE,
            "{mode:?}: the grace lasted {grace}"
        );
        assert_eq!(audit.takeovers, 0, "{mode:?}: {audit:#?}");
        assert_renewed_in_time(&writes_of(&audit, 0));
        // B asked after the lease would have lapsed unrenewed, and was told it is held.
        let records = world.journal.records();
        assert!(
            records.iter().any(|record| record.process == Some(1)
                && matches!(record.did, Did::Acquire { now, answer: Acquired::Held { .. }, .. }
                    if now > signalled + TTL)),
            "{mode:?}"
        );
        assert!(first(&world, took(1)).unwrap() > first(&world, released(0)).unwrap());
        assert_eq!(
            (verdict.suspends, verdict.counted, verdict.restart_limit),
            (1, 0, false),
            "{mode:?}: {verdict:?}"
        );
        assert_eq!((verdict.searches, verdict.appends), (1, 1), "{mode:?}");
    }
}

/// What a matrix of duels saw, counted in duels.
#[derive(Debug, Default)]
struct Coverage {
    duels: usize,
    takeovers: usize,
    late_unsafe: usize,
    shared_keys: usize,
    lost_by_renewal: usize,
    lost_by_append: usize,
    renewed_after_expiry: usize,
    told: usize,
}

impl Coverage {
    fn add(&mut self, verdict: Option<Verdict>, audit: &Audit) {
        self.duels += 1;
        self.takeovers += usize::from(audit.takeovers > 0);
        self.late_unsafe += usize::from(audit.late_unsafe > 0);
        self.shared_keys += usize::from(audit.shared_keys > 0);
        self.lost_by_renewal += usize::from(audit.lost_by_renewal > 0);
        self.lost_by_append += usize::from(audit.lost_by_append > 0);
        self.renewed_after_expiry += usize::from(audit.renewed_after_expiry > 0);
        self.told += usize::from(verdict.is_some_and(|verdict| verdict.told));
    }

    fn merge(&mut self, other: Coverage) {
        self.duels += other.duels;
        self.takeovers += other.takeovers;
        self.late_unsafe += other.late_unsafe;
        self.shared_keys += other.shared_keys;
        self.lost_by_renewal += other.lost_by_renewal;
        self.lost_by_append += other.lost_by_append;
        self.renewed_after_expiry += other.renewed_after_expiry;
        self.told += other.told;
    }

    /// Every class of two-worker schedule was seen at least once.
    fn assert_complete(&self) {
        assert!(
            self.takeovers > 0
                && self.late_unsafe > 0
                && self.shared_keys > 0
                && self.lost_by_renewal > 0
                && self.lost_by_append > 0
                && self.renewed_after_expiry > 0
                && self.told > 0
                && self.told < self.duels,
            "{self:#?}"
        );
    }
}

/// A frozen after its poll `n`; B, by `resume` or `start`, polled alone until its poll
/// `m` (to its end when `None`); then both until done. Returns the audit and B's polls.
fn frozen(
    script: &Script,
    mode: Mode,
    n: usize,
    m: Option<usize>,
) -> (Option<Verdict>, Audit, usize) {
    let world = script.world(false);
    let (a, b) = (world.process(), world.process());
    let mut duel = Duel::new(
        &world,
        vec![
            Side::new(&a, Act::Take(mode, Entry::Auto)),
            Side::new(&b, Act::Take(mode, Entry::Auto)),
        ],
    );
    duel.run_while(&[true, false], |duel| {
        duel.sides[0].polls < n && !duel.sides[0].done()
    });
    duel.run_while(&[false, true], |duel| {
        m.is_none_or(|m| duel.sides[1].polls < m) && !duel.sides[1].done()
    });
    duel.finish();
    let b_polls = duel.sides[1].polls;
    let what = format!("{mode:?}, A frozen after poll {n}, thawed at B's poll {m:?}");
    let (verdict, audit) = checked(&mut duel, script, &[], &what);
    // A take returned the run's end, so the oracle ran.
    assert!(verdict.is_some(), "{what}");
    // B took the lease within two ticks of its lapse, and at most once.
    assert!(audit.takeovers <= 1, "{what}: {audit:#?}");
    assert!(
        audit.lateness.iter().all(|late| *late <= 2),
        "{what}: {audit:#?}"
    );
    (verdict, audit, b_polls)
}

/// T2: A frozen after each `step`-th poll of an unbroken take, thawed after B's end and
/// at every `2 * step`-th poll of B before it.
fn freeze_matrix(script: &Script, mode: Mode, step: usize) -> Coverage {
    let polls = script.polls(mode, false);
    let mut coverage = Coverage::default();
    for n in (1..=polls).step_by(step) {
        let (verdict, audit, b_polls) = frozen(script, mode, n, None);
        coverage.add(verdict, &audit);
        for m in (1..b_polls).step_by(2 * step) {
            let (verdict, audit, _) = frozen(script, mode, n, Some(m));
            coverage.add(verdict, &audit);
        }
    }
    eprintln!("{:?} {mode:?}: {polls} polls, {coverage:?}", script.shape);
    assert!(coverage.takeovers > 0 && coverage.told > 0, "{coverage:?}");
    coverage
}

#[test]
fn a_frozen_worker_is_taken_over_once_its_lease_lapsed() {
    // A streamed take moves past several await points in one poll while its items
    // flow, so it has fewer places to freeze: the classes are counted over both modes.
    let script = Script::section8();
    let mut all = Coverage::default();
    for mode in MODES {
        let coverage = freeze_matrix(&script, mode, 1);
        assert!(coverage.late_unsafe > 0, "{mode:?}: {coverage:?}");
        all.merge(coverage);
    }
    all.assert_complete();
}

#[test]
fn a_frozen_worker_is_taken_over_through_backoffs_longer_than_the_lease_unary() {
    let coverage = freeze_matrix(&Script::three_turns(), Mode::Unary, 4);
    assert!(coverage.shared_keys > 0, "{coverage:?}");
}

#[test]
fn a_frozen_worker_is_taken_over_through_backoffs_longer_than_the_lease_streamed() {
    let coverage = freeze_matrix(&Script::three_turns(), Mode::Streamed, 3);
    assert!(coverage.shared_keys > 0, "{coverage:?}");
}

/// T2 by `abandon`: A frozen after each poll once its run exists; B abandons the run
/// alone, then A is thawed. The run ends abandoned with no `RunResumed`, or as A
/// finished it; a call whose intent A had recorded runs at most once, late.
#[test]
fn a_frozen_worker_is_abandoned_once_its_lease_lapsed() {
    let script = Script::section8();
    let (mut abandoned, mut late) = (0, 0);
    for mode in MODES {
        for n in 1..=script.polls(mode, false) {
            let world = script.world(false);
            let (a, b) = (world.process(), world.process());
            let mut duel = Duel::new(
                &world,
                vec![
                    Side::new(&a, Act::Take(mode, Entry::Auto)),
                    Side::new(&b, Act::Abandon),
                ],
            );
            duel.run_while(&[true, false], |duel| duel.sides[0].polls < n);
            if first(&world, committed(0, run_started)).is_none() {
                continue;
            }
            duel.run_while(&[false, true], |duel| !duel.sides[1].done());
            duel.finish();
            let what = format!("{mode:?}, A frozen after poll {n}");
            let a_lost = duel.ends_of(0).all(Ended::lease_lost);
            let (verdict, audit) = checked(&mut duel, &script, &[], &what);
            let events = world.events();
            grammar(&world.stored(), &events).unwrap_or_else(|error| panic!("{what}: {error}"));
            assert!(!resumed(&world), "{what}");
            // The audit checked that `append_to_note` ran at most once under its key.
            if verdict.is_none() {
                let Some(Event::RunFinished(finished)) = events.last() else {
                    panic!("{what}: not finished");
                };
                assert!(
                    matches!(&finished.outcome, Err(failure) if failure.kind == FailureKind::Abandoned),
                    "{what}"
                );
                assert!(a_lost, "{what}");
                abandoned += 1;
                late += usize::from(audit.late_unsafe > 0);
            }
        }
    }
    eprintln!("{abandoned} abandoned, {late} with a late call to append_to_note");
    assert!(abandoned > 0 && late > 0);
}

/// T3: B's clock is ahead by twice the lease, so B takes A's lease while A renews it:
/// the exclusion rests on the clocks, the safety does not (E6). A loses its lease at
/// its next renewal or append; nothing unsafe runs twice. Both orders in a round.
#[test]
fn a_worker_whose_clock_is_ahead_takes_over_without_harm() {
    let script = Script::section8();
    for mode in MODES {
        let polls = script.polls(mode, false);
        let mut lost = 0;
        for reverse in [false, true] {
            for n in 1..=polls {
                let world = script.world(false);
                let a = world.process();
                let ahead = world.ticks.as_ref().unwrap().ahead_by(2 * TTL);
                let b = world.process_with(|options| options.clock = Arc::new(ahead));
                let mut duel = Duel::new(
                    &world,
                    vec![
                        Side::new(&a, Act::Take(mode, Entry::Auto)),
                        Side::new(&b, Act::Take(mode, Entry::Auto)),
                    ],
                );
                duel.reverse = reverse;
                duel.run_while(&[true, false], |duel| duel.sides[0].polls < n);
                duel.finish();
                let what = format!("{mode:?}, B joins after A's poll {n}, reverse {reverse}");
                let a_lost = duel.ends_of(0).any(Ended::lease_lost);
                let (verdict, audit) = checked(&mut duel, &script, &[], &what);
                assert!(verdict.is_some(), "{what}");
                if a_lost {
                    assert!(audit.takeovers >= 1, "{what}: {audit:#?}");
                    lost += 1;
                }
            }
        }
        assert!(lost > 0, "{mode:?}");
    }
}

/// T4: two workers under one stable owner id. Without `reclaim_own_leases` the second
/// waits for the lease like any other worker; with it, it takes the lease at once, and
/// the first loses it at its next renewal or append.
#[test]
fn workers_under_one_owner_id() {
    let script = Script::section8();
    for mode in MODES {
        let polls = script.polls(mode, false);
        for reclaim in [false, true] {
            let mut reclaims = 0;
            for n in 1..=polls {
                let world = script.world(false);
                let host = |options: &mut DurableOptions| {
                    options.owner = Some("host".into());
                    options.reclaim_own_leases = reclaim;
                };
                let (a, b) = (world.process_with(host), world.process_with(host));
                let mut duel = Duel::new(
                    &world,
                    vec![
                        Side::new(&a, Act::Take(mode, Entry::Auto)),
                        Side::new(&b, Act::Take(mode, Entry::Auto)),
                    ],
                );
                duel.run_while(&[true, false], |duel| duel.sides[0].polls < n);
                duel.finish();
                let what = format!("{mode:?}, B joins after A's poll {n}, reclaim {reclaim}");
                let a_lost = duel.ends_of(0).any(Ended::lease_lost);
                let (verdict, audit) = checked(&mut duel, &script, &[], &what);
                assert!(verdict.is_some(), "{what}");
                if reclaim {
                    // B may reclaim the lease after A's last append, before its release.
                    assert!(!a_lost || audit.reclaims > 0, "{what}: {audit:#?}");
                    reclaims += usize::from(a_lost);
                } else {
                    assert_eq!(audit.takeovers, 0, "{what}: {audit:#?}");
                    assert!(!a_lost, "{what}");
                }
            }
            assert!(!reclaim || reclaims > 0, "{mode:?}");
        }
    }
}

/// A run with one call a turn: A alone until its intent of `tool` is stored, which
/// leaves it frozen before the call's effect; then B alone, by `act`, to its end; then
/// A thawed to its end. A streamed A's host takes one item a poll, so that the poll
/// that stores the intent does not also start the call.
fn frozen_at_intent<'w>(
    world: &'w World,
    a: &'w Process<'w>,
    b: &'w Process<'w>,
    mode: Mode,
    tool: &'static str,
    act: Act,
) -> Duel<'w> {
    let mut duel = Duel::new(
        world,
        vec![
            Side::new(a, Act::Take(mode, Entry::Auto)).stepwise(),
            Side::new(b, act),
        ],
    );
    duel.run_while(&[true, false], |duel| {
        first(duel.world, committed(0, intent_of(tool))).is_none()
    });
    assert!(first(world, ran(0, tool)).is_none(), "{mode:?}");
    duel.run_while(&[false, true], |duel| !duel.sides[1].done());
    assert!(first(world, ran(0, tool)).is_none(), "{mode:?}");
    duel.finish();
    duel
}

/// Whether a call frozen between its intent and its effect starts once its worker
/// thaws, after the takeover. It depends on what the worker's renewal was doing when it
/// froze. The unary take had just renewed: on thaw its call starts, and its next
/// renewal finds the lease taken. The streamed take froze with a renewal under way,
/// which finds the lease taken before the call starts. Both are pinned here; the freeze
/// matrix reaches late calls in streamed takes too.
fn starts_late(mode: Mode) -> usize {
    usize::from(mode == Mode::Unary)
}

/// T5: A frozen after the intent of `append_to_note`; B resumes once the lease lapsed,
/// finds the call cut off and tells the model; A thawed makes its call at most once,
/// late, and loses the lease at its renewal.
#[test]
fn a_worker_frozen_after_an_unsafe_intent_is_taken_over() {
    let script = Script::one_call_a_turn();
    for mode in MODES {
        let world = script.world(false);
        let (a, b) = (world.process(), world.process());
        let act = Act::Take(mode, Entry::Auto);
        let mut duel = frozen_at_intent(&world, &a, &b, mode, "append_to_note", act);
        assert!(duel.ends_of(0).all(Ended::lease_lost), "{mode:?}");
        let (verdict, audit) = checked(&mut duel, &script, &[], &mode);
        let verdict = verdict.unwrap();
        assert_eq!(
            kinds(&world),
            [
                "run_started",
                "model_call_started",
                "model_call_finished",
                "tool_call_started",
                "tool_call_finished",
                "model_call_started",
                "model_call_finished",
                "tool_call_started",
                "run_resumed",
                "tool_call_interrupted",
                "model_call_started",
                "model_call_finished",
                "run_finished",
            ],
            "{mode:?}"
        );
        let late = starts_late(mode);
        assert_eq!((verdict.told, verdict.appends), (true, late), "{mode:?}");
        assert_eq!(
            (audit.takeovers, audit.late_unsafe, audit.lost_by_renewal),
            (1, late, 1),
            "{mode:?}"
        );
        assert!(first(&world, ran(1, "append_to_note")).is_none());
        assert!(
            first(&world, ran(0, "append_to_note"))
                .is_none_or(|i| i > first(&world, took(1)).unwrap())
        );
    }
}

/// T5 by `abandon`: the same freeze; B abandons the run, closing the open call without
/// `RunResumed`; A thawed makes its call at most once, late, and loses the lease.
#[test]
fn a_worker_frozen_after_an_unsafe_intent_is_abandoned() {
    let script = Script::one_call_a_turn();
    for mode in MODES {
        let world = script.world(false);
        let (a, b) = (world.process(), world.process());
        let mut duel = frozen_at_intent(&world, &a, &b, mode, "append_to_note", Act::Abandon);
        assert!(duel.ends_of(0).all(Ended::lease_lost), "{mode:?}");
        assert!(
            duel.ends_of(1)
                .all(|ended| matches!(ended, Ended::Abandon(Ok(())))),
            "{mode:?}"
        );
        let (verdict, audit) = checked(&mut duel, &script, &[], &mode);
        assert!(verdict.is_none());
        assert_eq!(
            kinds(&world),
            [
                "run_started",
                "model_call_started",
                "model_call_finished",
                "tool_call_started",
                "tool_call_finished",
                "model_call_started",
                "model_call_finished",
                "tool_call_started",
                "tool_call_interrupted",
                "run_finished",
            ],
            "{mode:?}"
        );
        let events = world.events();
        grammar(&world.stored(), &events).unwrap();
        let Some(Event::RunFinished(finished)) = events.last() else {
            panic!("{mode:?}: not finished");
        };
        assert!(
            matches!(&finished.outcome, Err(failure) if failure.kind == FailureKind::Abandoned)
        );
        assert_eq!(
            (audit.takeovers, audit.late_unsafe, audit.lost_by_renewal),
            (1, starts_late(mode), 1),
            "{mode:?}"
        );
        assert!(
            first(&world, ran(0, "append_to_note"))
                .is_none_or(|i| i > first(&world, took(1)).unwrap())
        );
    }
}

/// T5 with a safe call: A frozen after the intent of `search_notes`; B runs the call
/// again under the same key and ends the run; A thawed makes its call at most once,
/// late, under that key, and loses the lease.
#[test]
fn a_worker_frozen_after_a_safe_intent_repeats_it_only_under_its_key() {
    let script = Script::one_call_a_turn();
    for mode in MODES {
        let world = script.world(false);
        let (a, b) = (world.process(), world.process());
        let act = Act::Take(mode, Entry::Auto);
        let mut duel = frozen_at_intent(&world, &a, &b, mode, "search_notes", act);
        assert!(duel.ends_of(0).all(Ended::lease_lost), "{mode:?}");
        let (verdict, audit) = checked(&mut duel, &script, &[], &mode);
        let verdict = verdict.unwrap();
        assert_eq!(
            kinds(&world),
            [
                "run_started",
                "model_call_started",
                "model_call_finished",
                "tool_call_started",
                "run_resumed",
                "tool_call_interrupted",
                "tool_call_started",
                "tool_call_finished",
                "model_call_started",
                "model_call_finished",
                "tool_call_started",
                "tool_call_finished",
                "model_call_started",
                "model_call_finished",
                "run_finished",
            ],
            "{mode:?}"
        );
        let late = starts_late(mode);
        assert!(!verdict.told, "{mode:?}");
        assert_eq!(
            (verdict.searches, verdict.appends),
            (1 + late, 1),
            "{mode:?}"
        );
        assert_eq!(
            (audit.takeovers, audit.late_safe, audit.shared_keys),
            (1, late, late),
            "{mode:?}"
        );
        // Its renewal or the append of its call's outcome finds the lease taken.
        assert_eq!(audit.lost_by_renewal + audit.lost_by_append, 1, "{mode:?}");
        let keys: Vec<String> = world
            .journal
            .records()
            .iter()
            .filter_map(|record| match &record.did {
                Did::Ran {
                    tool: "search_notes",
                    key,
                    ..
                } => key.as_ref().map(ToString::to_string),
                _ => None,
            })
            .collect();
        let Some(Event::RunStarted(started)) = world.events().into_iter().next() else {
            panic!("the log does not begin with RunStarted")
        };
        let key = format!("kill/{}/1/0", started.start);
        assert_eq!(keys, vec![key; 1 + late], "{mode:?}");
    }
}

/// SplitMix64.
struct Rng(u64);

impl Rng {
    fn below(&mut self, n: u64) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        (z ^ (z >> 31)) % n
    }

    fn one_in(&mut self, n: u64) -> bool {
        self.below(n) == 0
    }
}

/// T6: seeded random duels. Both workers take the run again after losing it, each in
/// its own mode and by `start` or `resume`; each is frozen at random for up to three
/// leases at a time; B arrives at a random round, and in a quarter of the duels its
/// clock is ahead by up to two leases; a quarter of the worlds are slow. A takeover
/// counts as a restart, so the limit is high. Every class of schedule of T2 is reached.
#[test]
fn random_duels() {
    let scripts = [
        Script::new(Shape::Section8, false, 10),
        Script::new(Shape::ThreeTurns, true, 10),
    ];
    let mut coverage = Coverage::default();
    let (mut takeovers, mut late) = (Vec::new(), Vec::new());
    for seed in 0..300 {
        let mut rng = Rng(seed);
        let script = &scripts[rng.below(2) as usize];
        let world = script.world(rng.one_in(4));
        let skew = if rng.one_in(4) {
            rng.below(2 * TTL + 1)
        } else {
            0
        };
        let ahead = world.ticks.as_ref().unwrap().ahead_by(skew);
        let a = world.process();
        let b = world.process_with(|options| options.clock = Arc::new(ahead));
        let mut side = |process| {
            let mode = MODES[rng.below(2) as usize];
            let entry = if rng.one_in(2) {
                Entry::Auto
            } else {
                Entry::Start
            };
            Side::new(process, Act::Take(mode, entry)).retaking()
        };
        let sides = vec![side(&a), side(&b)];
        let mut duel = Duel::new(&world, sides);
        duel.reverse = rng.one_in(2);
        let arrives = rng.below(200) as usize;
        let mut thawed_at = [0; 2];
        while !duel.done() {
            let mut polled = [false; 2];
            for (i, polled) in polled.iter_mut().enumerate() {
                if duel.rounds >= thawed_at[i] && rng.one_in(30) {
                    thawed_at[i] = duel.rounds + 1 + rng.below(3 * TTL) as usize;
                }
                *polled = duel.rounds >= thawed_at[i] && (i == 0 || duel.rounds >= arrives);
            }
            duel.round(&polled);
        }
        let what = format!("seed {seed}");
        let (verdict, audit) = checked(&mut duel, script, &[], &what);
        assert!(verdict.is_some(), "{what}");
        coverage.add(verdict, &audit);
        if audit.takeovers > 0 {
            takeovers.push(seed);
        }
        if audit.late_unsafe + audit.late_safe > 0 {
            late.push(seed);
        }
    }
    eprintln!(
        "{} of 300 seeds with a takeover, {} with a late call by a thawed worker: {late:?}\n{coverage:?}",
        takeovers.len(),
        late.len()
    );
    coverage.assert_complete();
}

/// The polls of process `p` so far.
fn polls_of(world: &World, p: usize) -> usize {
    world
        .journal
        .records()
        .iter()
        .filter(|record| record.process == Some(p) && matches!(record.did, Did::Polled { .. }))
        .count()
}

/// The processes that ran `tool`, in order.
fn runs_of(world: &World, tool: &str) -> Vec<Option<usize>> {
    world
        .journal
        .records()
        .iter()
        .filter(|record| matches!(record.did, Did::Ran { tool: name, .. } if name == tool))
        .map(|record| record.process)
        .collect()
}

/// The processes that cancelled work, in order.
fn cancels(world: &World) -> Vec<Option<usize>> {
    world
        .journal
        .records()
        .iter()
        .filter(|record| matches!(record.did, Did::Cancelled { .. }))
        .map(|record| record.process)
        .collect()
}

/// Row D-16 (design note, section 31.10): A frozen in a poll, or in the wait between
/// two polls, of its first call; B takes over once the lease lapsed and polls the same
/// handle to the answer; A thawed stops with `LeaseLost`. The tool ran once, by A, and
/// nobody cancels.
#[test]
fn a_worker_frozen_while_polling_is_taken_over() {
    let script = Script::long(LongSpec::new(20, 3));
    for mode in MODES {
        for frozen_after in 1..=3 {
            // A few more of A's own polls: in a poll, or in a wait.
            for extra in 0..4 {
                let world = script.world(false);
                let (a, b) = (world.process(), world.process());
                let mut duel = Duel::new(
                    &world,
                    vec![
                        Side::new(&a, Act::Take(mode, Entry::Auto)),
                        Side::new(&b, Act::Take(mode, Entry::Auto)),
                    ],
                );
                duel.run_while(&[true, false], |_| polls_of(&world, a.index) < frozen_after);
                for _ in 0..extra {
                    duel.round(&[true, false]);
                }
                duel.run_while(&[false, true], |duel| !duel.sides[1].done());
                duel.finish();
                let what = format!("{mode:?}, A frozen after poll {frozen_after} and {extra}");
                assert!(duel.ends_of(0).all(Ended::lease_lost), "{what}");
                let (verdict, audit) = checked(&mut duel, &script, &[], &what);
                let verdict = verdict.unwrap_or_else(|| panic!("{what}: no answer"));
                assert!(!verdict.told, "{what}");
                assert_eq!(runs_of(&world, "search_notes"), [Some(a.index)], "{what}");
                assert_eq!(runs_of(&world, "append_to_note"), [Some(b.index)], "{what}");
                assert!(polls_of(&world, b.index) > 0, "{what}");
                assert!(audit.polls > 0 && audit.takeovers > 0, "{what}");
                assert!(cancels(&world).is_empty(), "{what}");
            }
        }
    }
}

/// A frozen in a wait past its call's deadline and thawed after B took over: B gives
/// the call up and cancels it; A's close is fenced and A cancels nothing.
#[test]
fn a_worker_frozen_past_the_deadline_does_not_cancel() {
    let spec = LongSpec {
        deadline_after_ms: 100,
        ..LongSpec::new(u32::MAX, 3)
    };
    let script = Script::long(spec);
    for mode in MODES {
        let world = script.world(false);
        let (a, b) = (world.process(), world.process());
        let mut duel = Duel::new(
            &world,
            vec![
                Side::new(&a, Act::Take(mode, Entry::Auto)),
                Side::new(&b, Act::Take(mode, Entry::Auto)),
            ],
        );
        duel.run_while(&[true, false], |_| polls_of(&world, a.index) < 1);
        duel.run_while(&[false, true], |duel| !duel.sides[1].done());
        duel.finish();
        assert!(duel.ends_of(0).all(Ended::lease_lost), "{mode:?}");
        grammar(&world.stored(), &world.events()).unwrap();
        let audit = audit(&world).unwrap_or_else(|error| panic!("{mode:?}: {error}"));
        assert_eq!(audit.cancels, 2);
        assert_eq!(cancels(&world), [Some(b.index), Some(b.index)], "{mode:?}");
        let Some(Event::RunFinished(finished)) = world.events().last().cloned() else {
            panic!("{mode:?}: not finished");
        };
        assert!(finished.outcome.is_ok());
    }
}
