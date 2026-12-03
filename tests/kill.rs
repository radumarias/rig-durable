//! The kill tests of row D-06 (design note, section 15): a run cut at any step
//! boundary, by a crash at an append, a dropped future or a suspend, once or twice, is
//! resumed and ends with the same result as an unbroken run, except where a call to a
//! tool not safe to repeat was cut off, which the model is told.
//!
//! The world, the schedules and the oracle are in `common::world`. Every schedule here
//! runs one worker at a time: a second worker taking a run over while the first still
//! drives it is in `tests/takeover.rs` (row D-07).

mod common;

use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};

use common::world::*;
use rig_durable::{AppendFault, Event, Progress, RunError};

const FAULTS: [AppendFault; 2] = [AppendFault::BeforeCommit, AppendFault::AfterCommit];
const MODES: [Mode; 2] = [Mode::Unary, Mode::Streamed];

/// A world's model and the unbroken runs of its schedules.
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
            unary: References::of(shape, flaky, Mode::Unary, restart_limit),
            streamed: References::of(shape, flaky, Mode::Streamed, restart_limit),
        }
    }

    /// The same model, with long tools (design note, section 31).
    fn long(shape: Shape, flaky: bool, restart_limit: u32, spec: LongSpec) -> Self {
        let of = |mode| References::long(shape, flaky, mode, restart_limit, false, spec);
        Self {
            shape,
            flaky,
            restart_limit,
            long: Some(spec),
            unary: of(Mode::Unary),
            streamed: of(Mode::Streamed),
        }
    }

    /// Section 8's two calls in one reply.
    fn section8() -> Self {
        Self::new(Shape::Section8, false, 5)
    }

    /// One call a turn, each request failing once with a retryable error.
    fn three_turns() -> Self {
        Self::new(Shape::ThreeTurns, true, 5)
    }

    /// The unbroken runs of a schedule's first mode, whose polls and appends a matrix
    /// counts.
    fn first(&self, schedule: &Schedule) -> &References {
        match schedule.first {
            Mode::Unary => &self.unary,
            Mode::Streamed => &self.streamed,
        }
    }

    /// Runs `schedule` with `faults` in a new world and checks it against the unbroken
    /// runs of its last mode.
    fn check(&self, schedule: &Schedule, faults: &[(u64, AppendFault)]) -> Verdict {
        self.run(schedule, faults).0
    }

    /// [`check`](Self::check), with the takes.
    fn run(&self, schedule: &Schedule, faults: &[(u64, AppendFault)]) -> (Verdict, Ran) {
        let mut world = World::new(self.shape, self.flaky, self.restart_limit);
        world.long = self.long;
        for &(n, fault) in faults {
            world.storage.fail_append(n, fault);
        }
        let ran = world.run(schedule);
        let last = ran.takes.last().unwrap().mode;
        let references = match last {
            Mode::Unary => &self.unary,
            Mode::Streamed => &self.streamed,
        };
        let mixed = ran.takes.iter().any(|take| take.mode != last);
        let checked = world.check(&ran, references, mixed).and_then(|verdict| {
            // A long world: the audit's checks of polls and cancels, and one submit of
            // `append_to_note`.
            if self.long.is_some() {
                common::duel::audit(&world)?;
            }
            Ok(verdict)
        });
        match checked {
            Ok(verdict) => (verdict, ran),
            Err(error) => panic!(
                "{error}\nschedule {schedule:?}, faults {faults:?}\nkinds {:?}\ntakes {:#?}",
                world.events().iter().map(Event::kind).collect::<Vec<_>>(),
                ran.takes
            ),
        }
    }
}

/// What a matrix saw.
#[derive(Debug, Default)]
struct Tally {
    runs: usize,
    told: usize,
    restart_limit: usize,
}

impl Tally {
    fn add(&mut self, verdict: Verdict) {
        self.runs += 1;
        self.told += usize::from(verdict.told);
        self.restart_limit += usize::from(verdict.restart_limit);
    }
}

fn faults_once(script: &Script, schedule: &Schedule) -> Tally {
    let mut tally = Tally::default();
    for n in 1..=script.first(schedule).appends {
        for fault in FAULTS {
            tally.add(script.check(schedule, &[(n, fault)]));
        }
    }
    tally
}

/// The second take of `ran`, if the first was cut, ended uncut: a matrix's last second
/// cut is past every poll of the second take.
fn second_take_uncut(ran: &Ran, schedule: &Schedule) {
    if let Some(take) = ran.takes.get(1) {
        assert!(
            take.ended.is_some() && take.suspended.is_none(),
            "the second take was cut at its last poll: {schedule:?}\n{take:#?}"
        );
    }
}

/// Two faults: the first at any append, the second at any of the `span` appends after
/// it.
fn faults_twice(script: &Script, schedule: &Schedule, span: u64) -> Tally {
    let mut tally = Tally::default();
    for first in 1..=script.first(schedule).appends {
        for second in first + 1..=first + span {
            for a in FAULTS {
                for b in FAULTS {
                    tally.add(script.check(schedule, &[(first, a), (second, b)]));
                }
            }
        }
    }
    tally
}

#[test]
fn a_crash_at_any_append() {
    for script in [Script::section8(), Script::three_turns()] {
        for mode in MODES {
            let tally = faults_once(&script, &Schedule::new(mode));
            assert!(
                tally.told > 0 && tally.told < tally.runs,
                "{mode:?}: {tally:?}"
            );
        }
    }
}

#[test]
fn two_crashes_at_any_appends() {
    let script = Script::section8();
    for mode in MODES {
        // The second fault anywhere in the takes the first one leaves: a resumed run
        // appends `RunResumed` and the closes of what was open.
        let span = script.first(&Schedule::new(mode)).appends + 4;
        let tally = faults_twice(&script, &Schedule::new(mode), span);
        assert!(tally.told > 0 && tally.told < tally.runs, "{tally:?}");
        assert_eq!(tally.restart_limit, 0);
    }
}

#[test]
fn a_retried_start_finds_its_run_after_a_crash() {
    let script = Script::section8();
    for mode in MODES {
        let schedule = Schedule {
            entry: Entry::Start,
            ..Schedule::new(mode)
        };
        faults_once(&script, &schedule);
    }
}

#[test]
fn a_run_cut_in_one_mode_goes_on_in_the_other() {
    for script in [Script::section8(), Script::three_turns()] {
        for (first, then) in [(Mode::Unary, Mode::Streamed), (Mode::Streamed, Mode::Unary)] {
            let schedule = Schedule {
                first,
                then,
                ..Schedule::new(first)
            };
            let tally = faults_once(&script, &schedule);
            assert!(tally.told > 0, "{tally:?}");
            for n in 1..=script.first(&schedule).polls {
                script.check(&schedule.clone().cut([Cut::Drop(n)]), &[]);
            }
        }
    }
}

#[test]
fn a_drop_at_any_poll() {
    for script in [Script::section8(), Script::three_turns()] {
        for mode in MODES {
            for same_value in [false, true] {
                let schedule = Schedule {
                    same_value,
                    ..Schedule::new(mode)
                };
                let mut tally = Tally::default();
                for n in 1..=script.first(&schedule).polls {
                    tally.add(script.check(&schedule.clone().cut([Cut::Drop(n)]), &[]));
                }
                assert!(tally.told > 0, "{tally:?}");
            }
        }
    }
}

#[test]
fn two_drops_at_any_polls() {
    let script = Script::section8();
    for (mode, same_value) in [(Mode::Unary, false), (Mode::Streamed, true)] {
        let schedule = Schedule {
            same_value,
            ..Schedule::new(mode)
        };
        let polls = script.first(&schedule).polls;
        // Every first drop; the second take, which polls more than the first as it
        // reads and replays the log, at every third poll, the last one past its end.
        let seconds: Vec<usize> = (1..=polls + 20).step_by(3).collect();
        for first in 1..=polls {
            for &second in &seconds {
                let schedule = schedule.clone().cut([Cut::Drop(first), Cut::Drop(second)]);
                let (_, ran) = script.run(&schedule, &[]);
                if Some(&second) == seconds.last() {
                    second_take_uncut(&ran, &schedule);
                }
            }
        }
    }
}

#[test]
fn a_suspend_at_any_poll_changes_nothing() {
    // A limit of 1: a resume after a suspend that were counted as a restart would end
    // the run with `RestartLimit`.
    for script in [
        Script::new(Shape::Section8, false, 1),
        Script::new(Shape::ThreeTurns, true, 1),
    ] {
        for mode in MODES {
            for same_value in [false, true] {
                let schedule = Schedule {
                    same_value,
                    ..Schedule::new(mode)
                };
                let mut suspended = 0;
                for n in 0..=script.first(&schedule).polls {
                    let schedule = schedule.clone().cut([Cut::Suspend(n)]);
                    let verdict = script.check(&schedule, &[]);
                    // Exactly the unbroken run: the tools ran once each, the model was
                    // told nothing, and no restart was counted.
                    assert!(!verdict.told && !verdict.restart_limit, "{schedule:?}");
                    assert_eq!(verdict.counted, 0, "{schedule:?}");
                    assert_eq!((verdict.appends, verdict.searches), (1, 1), "{schedule:?}");
                    suspended += usize::from(verdict.suspends > 0);
                }
                assert!(suspended > 0);
            }
        }
    }
}

#[test]
fn two_suspends_change_nothing() {
    // A limit of 1, as above.
    let script = Script::new(Shape::Section8, false, 1);
    for mode in MODES {
        let schedule = Schedule {
            same_value: true,
            ..Schedule::new(mode)
        };
        let polls = script.first(&schedule).polls;
        let seconds: Vec<usize> = (1..=polls + 20).step_by(4).collect();
        for first in (1..=polls).step_by(2) {
            for &second in &seconds {
                let schedule = schedule
                    .clone()
                    .cut([Cut::Suspend(first), Cut::Suspend(second)]);
                let (verdict, ran) = script.run(&schedule, &[]);
                assert!(
                    !verdict.told && !verdict.restart_limit && verdict.counted == 0,
                    "{schedule:?}"
                );
                assert_eq!((verdict.appends, verdict.searches), (1, 1), "{schedule:?}");
                if Some(&second) == seconds.last() {
                    second_take_uncut(&ran, &schedule);
                }
            }
        }
    }
}

#[test]
fn a_suspend_ends_a_wait_for_the_lease() {
    // A dropped take's lease is not released: the next process waits for it to expire,
    // and is suspended at any poll, also during that wait, which writes nothing.
    let script = Script::section8();
    for mode in MODES {
        let schedule = Schedule::new(mode);
        let polls = script.first(&schedule).polls;
        let mut waits = 0;
        for first in (1..=polls).step_by(2) {
            for second in 0..=12 {
                let schedule = schedule
                    .clone()
                    .cut([Cut::Drop(first), Cut::Suspend(second)]);
                let (_, ran) = script.run(&schedule, &[]);
                waits += ran
                    .takes
                    .iter()
                    .filter(|take| {
                        take.waited_for_lease
                            && matches!(take.ended, Some(Err(RunError::Suspended)))
                    })
                    .count();
            }
        }
        assert!(waits > 0, "{mode:?}: no suspend ended a wait for the lease");
    }
}

#[test]
fn a_crash_while_suspending() {
    // The next append after the signal fails: the take's own commit, or its
    // `RunSuspended`, which then does not excuse the next `RunResumed`.
    let script = Script::section8();
    for mode in MODES {
        let schedule = Schedule::new(mode);
        let mut tally = Tally::default();
        for n in 1..=script.first(&schedule).polls {
            for fault in FAULTS {
                tally.add(script.check(
                    &schedule.clone().cut([Cut::SuspendThenFault(n, fault)]),
                    &[],
                ));
            }
        }
        assert!(tally.told > 0, "{tally:?}");
    }
}

#[test]
fn the_restart_limit_ends_a_run_that_makes_no_progress() {
    // A limit of 2: one retry. The oracle checks that the run ends with `RestartLimit`
    // exactly when the log counts two restarts in a row.
    let script = Script::new(Shape::Section8, false, 2);
    for mode in MODES {
        // A restart is counted only up to the next outcome: the second fault near the
        // first.
        let tally = faults_twice(&script, &Schedule::new(mode), 4);
        assert!(
            tally.restart_limit > 0 && tally.restart_limit < tally.runs,
            "{tally:?}"
        );
    }
}

/// xorshift64*, for schedules that are the same on every machine.
struct Rng(u64);

impl Rng {
    fn below(&mut self, n: u64) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_f491_4f6c_dd1d) % n.max(1)
    }

    fn mode(&mut self) -> Mode {
        MODES[self.below(2) as usize]
    }

    fn fault(&mut self) -> AppendFault {
        FAULTS[self.below(2) as usize]
    }
}

#[test]
fn seeded_random_schedules() {
    // Crashes, drops and suspends mixed, over the three-turn script whose model fails
    // each request once. At most `restart_limit - 1` cuts that can count as a restart,
    // so every run ends with its answer.
    const SEEDS: u64 = 300;
    let script = Script::three_turns();
    for seed in 1..=SEEDS {
        let mut rng = Rng(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15));
        let (first, then) = (rng.mode(), rng.mode());
        let references = match first {
            Mode::Unary => &script.unary,
            Mode::Streamed => &script.streamed,
        };
        let (polls, appends) = (references.polls as u64, references.appends);
        let mut crashes = 0;
        let mut cuts = Vec::new();
        for _ in 0..rng.below(7) {
            let poll = 1 + rng.below(polls + 10) as usize;
            let cut = match rng.below(5) {
                0 => Cut::Suspend(poll),
                _ if crashes == script.restart_limit - 1 => Cut::None,
                1 => Cut::Drop(poll),
                2 => Cut::Fault(1 + rng.below(appends), rng.fault()),
                3 => Cut::SuspendThenFault(poll, rng.fault()),
                _ => Cut::None,
            };
            crashes += u32::from(!matches!(cut, Cut::Suspend(_) | Cut::None));
            cuts.push(cut);
        }
        let schedule = Schedule {
            first,
            then,
            entry: if rng.below(2) == 0 {
                Entry::Auto
            } else {
                Entry::Start
            },
            cuts,
            same_value: rng.below(2) == 0,
        };
        let checked = catch_unwind(AssertUnwindSafe(|| script.check(&schedule, &[])));
        match checked {
            Ok(verdict) => assert!(!verdict.restart_limit, "seed {seed}"),
            Err(panic) => {
                eprintln!("seeded_random_schedules failed with seed {seed}");
                resume_unwind(panic)
            }
        }
    }
}

/// The kill tests on a fork (row D-15, design note, section 30): a run forked from an
/// unbroken source before one of its turns, then cut and resumed. It must end as the
/// unbroken run does, sending only the requests of the turns from the fork point on
/// and running only their tools, under keys that carry the fork's start id.
struct Forks {
    shape: Shape,
    flaky: bool,
    restart_limit: u32,
    turns: u32,
    unary: References,
    streamed: References,
}

impl Forks {
    fn new(shape: Shape, flaky: bool, restart_limit: u32, turns: u32) -> Self {
        Self {
            shape,
            flaky,
            restart_limit,
            turns,
            unary: References::of(shape, flaky, Mode::Unary, restart_limit),
            streamed: References::of(shape, flaky, Mode::Streamed, restart_limit),
        }
    }

    /// Section 8's run, forked before turn 1 or 2.
    fn section8(restart_limit: u32) -> Self {
        Self::new(Shape::Section8, false, restart_limit, 2)
    }

    /// The flaky three-turn run, forked before turn 1, 2 or 3.
    fn three_turns(restart_limit: u32) -> Self {
        Self::new(Shape::ThreeTurns, true, restart_limit, 3)
    }

    fn world(&self, mode: Mode, turn: u32) -> World {
        World::forked(self.shape, self.flaky, self.restart_limit, mode, turn).0
    }

    /// The appends and polls of the fork's unbroken take.
    fn unbroken(&self, mode: Mode, turn: u32) -> (u64, usize) {
        let world = self.world(mode, turn);
        let before = world.storage.appends();
        let take = world.process().take(mode, Entry::Auto, Cut::None);
        assert!(matches!(take.ended, Some(Ok(_))), "{take:#?}");
        (world.storage.appends() - before, take.polls)
    }

    /// Runs `schedule` on a new fork before `turn` and checks it.
    fn check(&self, turn: u32, schedule: &Schedule) -> Verdict {
        let world = self.world(schedule.first, turn);
        let ran = world.run(schedule);
        let references = match ran.takes.last().unwrap().mode {
            Mode::Unary => &self.unary,
            Mode::Streamed => &self.streamed,
        };
        match world.check(&ran, references, false) {
            Ok(verdict) => verdict,
            Err(error) => panic!(
                "{error}\nfork before turn {turn}, schedule {schedule:?}\nkinds {:?}\ntakes {:#?}",
                world.events().iter().map(Event::kind).collect::<Vec<_>>(),
                ran.takes
            ),
        }
    }
}

#[test]
fn a_fork_crashed_at_any_append() {
    for forks in [Forks::section8(5), Forks::three_turns(5)] {
        for mode in MODES {
            let mut told = 0;
            for turn in 1..=forks.turns {
                let (appends, _) = forks.unbroken(mode, turn);
                for n in 1..=appends {
                    for fault in FAULTS {
                        let schedule = Schedule::new(mode).cut([Cut::Fault(n, fault)]);
                        told += usize::from(forks.check(turn, &schedule).told);
                    }
                }
            }
            // A fork before `append_to_note`'s turn has it cut off at some append.
            assert!(told > 0, "{mode:?}");
        }
    }
}

#[test]
fn a_fork_dropped_at_any_poll() {
    for forks in [Forks::section8(5), Forks::three_turns(5)] {
        for mode in MODES {
            for turn in 1..=forks.turns {
                let (_, polls) = forks.unbroken(mode, turn);
                for n in 1..=polls {
                    forks.check(turn, &Schedule::new(mode).cut([Cut::Drop(n)]));
                }
            }
        }
    }
}

#[test]
fn a_fork_suspended_at_any_poll_changes_nothing() {
    // A limit of 1: the fork's first resume, after its `RunSuspended`, and a resume
    // after a suspend are not restarts, or the run would end with `RestartLimit`.
    for forks in [Forks::section8(1), Forks::three_turns(1)] {
        for mode in MODES {
            for turn in 1..=forks.turns {
                let (_, polls) = forks.unbroken(mode, turn);
                let mut suspended = 0;
                for n in 0..=polls {
                    let schedule = Schedule::new(mode).cut([Cut::Suspend(n)]);
                    let verdict = forks.check(turn, &schedule);
                    assert!(!verdict.told && !verdict.restart_limit, "{schedule:?}");
                    assert_eq!(verdict.counted, 0, "{schedule:?}");
                    suspended += usize::from(verdict.suspends > 1);
                }
                // The fork's own `RunSuspended`, and one more from a cut.
                assert!(suspended > 0, "{mode:?} before turn {turn}");
            }
        }
    }
}

/// The kill tests on long tool calls (row D-16, design note, section 31): both tools
/// submit their work and are polled, twice `Pending` with a short wait, then `Done`.
/// The cuts fall after a tool returned and before its handle commits, after the handle,
/// during a poll, in a wait, and between `Done` and its commit.
fn long_scripts(restart_limit: u32) -> [Script; 2] {
    let spec = LongSpec::new(2, 10);
    [
        Script::long(Shape::Section8, false, restart_limit, spec),
        Script::long(Shape::ThreeTurns, true, restart_limit, spec),
    ]
}

#[test]
fn a_long_call_crashed_at_any_append() {
    for script in long_scripts(5) {
        for mode in MODES {
            let tally = faults_once(&script, &Schedule::new(mode));
            assert!(
                tally.told > 0 && tally.told < tally.runs,
                "{mode:?}: {tally:?}"
            );
            assert_eq!(tally.restart_limit, 0, "{mode:?}");
        }
    }
}

#[test]
fn a_long_call_dropped_at_any_poll() {
    for script in long_scripts(5) {
        for mode in MODES {
            for same_value in [false, true] {
                let schedule = Schedule {
                    same_value,
                    ..Schedule::new(mode)
                };
                let mut tally = Tally::default();
                for n in 1..=script.first(&schedule).polls {
                    tally.add(script.check(&schedule.clone().cut([Cut::Drop(n)]), &[]));
                }
                assert!(tally.told > 0, "{tally:?}");
            }
        }
    }
}

#[test]
fn a_long_call_suspended_at_any_poll_changes_nothing() {
    // A limit of 1: a counted resume would end the run with `RestartLimit`.
    for script in long_scripts(1) {
        for mode in MODES {
            let schedule = Schedule::new(mode);
            let mut suspended = 0;
            for n in 0..=script.first(&schedule).polls {
                let schedule = schedule.clone().cut([Cut::Suspend(n)]);
                let verdict = script.check(&schedule, &[]);
                assert!(!verdict.told && !verdict.restart_limit, "{schedule:?}");
                assert_eq!(verdict.counted, 0, "{schedule:?}");
                assert_eq!((verdict.appends, verdict.searches), (1, 1), "{schedule:?}");
                suspended += usize::from(verdict.suspends > 0);
            }
            assert!(suspended > 0);
        }
    }
}

#[test]
fn a_long_call_crashed_while_suspending() {
    for script in long_scripts(5) {
        for mode in MODES {
            let schedule = Schedule::new(mode);
            for n in 1..=script.first(&schedule).polls {
                for fault in FAULTS {
                    script.check(
                        &schedule.clone().cut([Cut::SuspendThenFault(n, fault)]),
                        &[],
                    );
                }
            }
        }
    }
}

#[test]
fn a_parking_long_call_dropped_at_any_poll() {
    // Each wait is longer than `park_after_ms`: every take that reaches a poll parks,
    // and the schedule takes again until the run ends.
    let spec = LongSpec::new(2, 120_000);
    let script = Script::long(Shape::Section8, false, 5, spec);
    for mode in MODES {
        let schedule = Schedule::new(mode);
        let polls = script.first(&schedule).polls;
        for n in 1..=polls {
            let (verdict, ran) = script.run(&schedule.clone().cut([Cut::Drop(n)]), &[]);
            assert!(!verdict.restart_limit, "{n}");
            assert!(
                ran.takes
                    .iter()
                    .any(|take| matches!(take.ended, Some(Err(RunError::Parked { .. })))),
                "no take parked: {n}"
            );
            // A streamed take that parks shows its last poll before it ends.
            for take in &ran.takes {
                if take.mode == Mode::Streamed
                    && matches!(take.ended, Some(Err(RunError::Parked { .. })))
                {
                    let polled = take
                        .progress
                        .iter()
                        .rposition(|item| matches!(item, Progress::Polled { .. }));
                    let committed = take.progress.len().checked_sub(1);
                    assert!(polled.is_some() && polled < committed, "{n}: {take:#?}");
                }
            }
        }
    }
}
