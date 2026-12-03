//! Long tool calls (design note, section 31).

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Poll};

use rig_agent::AgentBuilder;
use rig_agent::test_utils::{MockCompletionModel, MockTurn};
use rig_core::effect::{EffectId, EffectKind};
use rig_core::serve::{BeforeServe, Intercept};
use rig_core::tool::{ContextValue, Tool, ToolContext, ToolExecutionError};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use common::ANSWER;
use common::duel::audit;
use common::world::{
    Answered, Cut, Did, Entry, KillClock, LongSpec, Mode, Process, Publish, Ran, References,
    SOURCE, Schedule, Shape, Take, World, grammar,
};
use futures::FutureExt;
use futures::task::noop_waker;
use rig_durable::{AppendFault, Event, FailureKind, Progress, RunError, RunId, ToolCallSubmitted};

/// A value a tool publishes in its result context.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct Published(u32);

impl ContextValue for Published {
    const KEY: &'static str = "test.published";
}

/// A tool that counts its runs and publishes [`Published`].
#[derive(Clone, Default)]
struct Publishing(Arc<AtomicUsize>);

impl Tool for Publishing {
    const NAME: &'static str = "publishing";
    type Args = Value;
    type Output = String;
    type Error = ToolExecutionError;

    fn description(&self) -> String {
        "Publishes a value".into()
    }

    fn parameters(&self) -> Value {
        json!({"type": "object"})
    }

    async fn call(
        &self,
        context: &mut ToolContext,
        _args: Value,
    ) -> Result<String, ToolExecutionError> {
        self.0.fetch_add(1, Ordering::SeqCst);
        context
            .insert_result(Published(7))
            .map_err(|error| ToolExecutionError::provider(error.to_string()))?;
        Ok("placeholder".into())
    }
}

/// A layer that proceeds or denies every dispatch.
struct Gate {
    deny: bool,
    seen: Arc<AtomicUsize>,
}

impl Intercept for Gate {
    fn name(&self) -> String {
        "test.gate".into()
    }

    async fn before(&self, _id: EffectId, _kind: &EffectKind) -> BeforeServe {
        self.seen.fetch_add(1, Ordering::SeqCst);
        if self.deny {
            BeforeServe::deny("not approved")
        } else {
            BeforeServe::Proceed
        }
    }
}

/// Wraps the handler-table entry of the tool `name` of `agent` in a [`Gate`], through
/// Rig's public API: the registration's handler, `layered`, and `register_erased`
/// under the same key. The count of calls the gate saw.
fn gate(agent: &rig_agent::Agent, name: &str, deny: bool) -> Arc<AtomicUsize> {
    let seen = Arc::new(AtomicUsize::new(0));
    let catalog = agent.tool_server_handle().snapshot();
    let tool = catalog.get(name).expect("registered");
    let layered = tool.handler().clone().layered(Gate {
        deny,
        seen: seen.clone(),
    });
    agent
        .handlers()
        .register_erased(tool.key().clone(), layered)
        .expect("registered again");
    seen
}

/// An agent with [`Publishing`], whose handler-table entry is wrapped in a [`Gate`].
fn gated(deny: bool) -> (rig_agent::Agent, Arc<AtomicUsize>, Arc<AtomicUsize>) {
    let runs = Arc::new(AtomicUsize::new(0));
    let agent = AgentBuilder::new(MockCompletionModel::from_turns([MockTurn::text("hi")]))
        .tool(Publishing(runs.clone()))
        .build();
    let seen = gate(&agent, Publishing::NAME, deny);
    (agent, runs, seen)
}

/// The handler-table entry of [`Publishing`], called as the driver calls it.
async fn dispatch(
    agent: &rig_agent::Agent,
) -> Result<rig_agent::handlers::ToolAnswer, Box<rig_core::error::ErrorReport>> {
    let catalog = agent.tool_server_handle().snapshot();
    let key = catalog
        .get(Publishing::NAME)
        .expect("registered")
        .key()
        .clone();
    let handle = agent.handlers().bind(&key).expect("bound");
    handle
        .call(Publishing::NAME, "{}", ToolContext::new())
        .await
        .map_err(Box::new)
}

#[test]
fn a_proceeding_layer_passes_the_published_context_on() {
    let (agent, runs, seen) = gated(false);
    let answer = futures::executor::block_on(dispatch(&agent)).expect("answered");
    assert_eq!(seen.load(Ordering::SeqCst), 1, "the layer saw the call");
    assert_eq!(runs.load(Ordering::SeqCst), 1, "the tool ran");
    assert_eq!(
        answer.context.result::<Published>().unwrap(),
        Some(Published(7))
    );
}

#[test]
fn a_denying_layer_stops_the_tool() {
    let (agent, runs, seen) = gated(true);
    let report = futures::executor::block_on(dispatch(&agent)).expect_err("denied");
    assert_eq!(report.kind, rig_core::error::ErrorKind::Denied);
    assert_eq!(seen.load(Ordering::SeqCst), 1, "the layer saw the call");
    assert_eq!(runs.load(Ordering::SeqCst), 0, "the tool did not run");
}

// The durable runs: section 8's model over the long tools of `common::world`.

const MODES: [Mode; 2] = [Mode::Unary, Mode::Streamed];
const FAULTS: [AppendFault; 2] = [AppendFault::BeforeCommit, AppendFault::AfterCommit];

/// Twice `Pending` with a short wait, then `Done`.
fn quick() -> LongSpec {
    LongSpec::new(2, 10)
}

/// `pending` polls `Pending`, each asking for a wait longer than `park_after_ms`.
fn parking(pending: u32) -> LongSpec {
    LongSpec::new(pending, 120_000)
}

/// Never done, its wait short.
fn endless(deadline_after_ms: u64) -> LongSpec {
    LongSpec {
        deadline_after_ms,
        ..LongSpec::new(u32::MAX, 10)
    }
}

fn long_world(restart_limit: u32, spec: LongSpec) -> World {
    World::new(Shape::Section8, false, restart_limit).made_long(spec)
}

fn references(mode: Mode, restart_limit: u32, spec: LongSpec) -> References {
    References::long(Shape::Section8, false, mode, restart_limit, false, spec)
}

fn kinds(world: &World) -> Vec<&'static str> {
    world.events().iter().map(Event::kind).collect()
}

/// The event as JSON text, to look for a wording in.
fn text(event: &Event) -> String {
    serde_json::to_string(event).unwrap()
}

/// The `ToolCallSubmitted` events of the tool `name`.
fn submits(world: &World, name: &str) -> Vec<ToolCallSubmitted> {
    let events = world.events();
    let calls: Vec<(u32, u32)> = events
        .iter()
        .filter_map(|event| match event {
            Event::ToolCallStarted(started) if started.name == name => {
                Some((started.turn, started.index))
            }
            _ => None,
        })
        .collect();
    events
        .into_iter()
        .filter_map(|event| match event {
            Event::ToolCallSubmitted(e) if calls.contains(&(e.turn, e.index)) => Some(e),
            _ => None,
        })
        .collect()
}

/// The journal's records that `wanted` holds for, by position.
fn records(world: &World, wanted: impl Fn(&Did) -> bool) -> Vec<usize> {
    world
        .journal
        .records()
        .iter()
        .enumerate()
        .filter(|(_, record)| wanted(&record.did))
        .map(|(i, _)| i)
        .collect()
}

/// The number, from 1, of the unbroken run's append that holds the `ToolCallSubmitted`
/// of the tool `name`.
fn submit_append(mode: Mode, name: &str) -> u64 {
    let world = long_world(5, quick());
    world.run(&Schedule::new(mode)).result.unwrap();
    let handle = submits(&world, name)[0].clone();
    let appends: Vec<Vec<Event>> = world
        .journal
        .records()
        .into_iter()
        .filter_map(|record| match record.did {
            Did::Append { events, .. } => Some(events),
            _ => None,
        })
        .collect();
    let n = appends
        .iter()
        .position(|events| {
            events
                .iter()
                .any(|event| matches!(event, Event::ToolCallSubmitted(e) if *e == handle))
        })
        .unwrap();
    n as u64 + 1
}

/// Runs a take of `process` until the server has one more poll than before, then
/// drops it; or to its end, if it ends first.
fn drop_after_a_poll(world: &World, process: &Process<'_>, mode: Mode) -> Take {
    let before = world.server.polls();
    let mut pending = process.begin(mode, Entry::Auto);
    let mut polls = 0;
    let ended = loop {
        polls += 1;
        if let Some(result) = pending.poll_once() {
            break Some(result);
        }
        if world.server.polls() > before {
            break None;
        }
        assert!(polls < 100_000, "the take does not end");
    };
    Take {
        mode,
        cut: Cut::Drop(polls),
        polls,
        ended,
        suspended: None,
        waited_for_lease: false,
        progress: pending.progress(),
    }
}

/// Checks a long world's run against `references`, with the journal's audit.
fn check(world: &World, ran: &Ran, references: &References, what: &str) -> common::world::Verdict {
    let verdict = world
        .check(ran, references, false)
        .and_then(|verdict| audit(world).map(|_| verdict));
    match verdict {
        Ok(verdict) => verdict,
        Err(error) => panic!(
            "{what}: {error}\nkinds {:?}\ntakes {:#?}",
            kinds(world),
            ran.takes
        ),
    }
}

#[test]
fn an_unbroken_long_run_answers_as_a_short_one() {
    for mode in MODES {
        let references = references(mode, 5, quick());
        let world = long_world(5, quick());
        let ran = world.run(&Schedule::new(mode));
        let verdict = check(&world, &ran, &references, "unbroken");
        assert_eq!((verdict.appends, verdict.searches), (1, 1));
        assert_eq!(ran.result.unwrap().output(), ANSWER);
        // Each work polled three times: twice pending, then done.
        assert_eq!(world.server.polls(), 6);
        assert_eq!(submits(&world, "append_to_note").len(), 1);
        assert!(world.server.cancelled().is_empty());
        if mode == Mode::Streamed {
            let polled = ran.takes[0]
                .progress
                .iter()
                .filter(|item| matches!(item, Progress::Polled { .. }))
                .count();
            assert_eq!(polled, 4);
        }
    }
}

#[test]
fn an_unsafe_call_killed_after_its_handle_is_polled_after_resume() {
    let mut hits = 0;
    for mode in MODES {
        let references = references(mode, 5, quick());
        // A crash at the append of the handle, once it committed, and at the next one.
        let n = submit_append(mode, "append_to_note");
        let mut schedules: Vec<(Schedule, Vec<(u64, AppendFault)>)> = vec![
            (Schedule::new(mode), vec![(n, AppendFault::AfterCommit)]),
            (
                Schedule::new(mode),
                vec![(n + 1, AppendFault::BeforeCommit)],
            ),
            (Schedule::new(mode), vec![(n + 1, AppendFault::AfterCommit)]),
        ];
        // A drop at any poll of the take.
        for k in 1..=references.polls {
            schedules.push((Schedule::new(mode).cut([Cut::Drop(k)]), vec![]));
        }
        for (schedule, faults) in schedules {
            let world = long_world(5, quick());
            for &(n, fault) in &faults {
                world.storage.fail_append(n, fault);
            }
            let ran = world.run(&schedule);
            let what = format!("{schedule:?} {faults:?}");
            let verdict = check(&world, &ran, &references, &what);
            // Killed after the handle: a `RunResumed` between it and the call's close.
            let events = world.events();
            let Some(submitted) = submits(&world, "append_to_note").first().cloned() else {
                continue;
            };
            let at = events
                .iter()
                .position(|event| matches!(event, Event::ToolCallSubmitted(e) if *e == submitted))
                .unwrap();
            let resumed = events[at..]
                .iter()
                .take_while(|event| !matches!(event, Event::ToolCallFinished(_)))
                .any(|event| matches!(event, Event::RunResumed(_)));
            if !resumed {
                continue;
            }
            hits += 1;
            assert!(!verdict.told, "{what}");
            assert_eq!(verdict.appends, 1, "{what}");
            assert_eq!(ran.result.unwrap().output(), ANSWER, "{what}");
            assert_eq!(submits(&world, "append_to_note").len(), 1, "{what}");
        }
    }
    assert!(hits >= 6, "{hits}");
}

#[test]
fn a_safe_call_killed_before_its_handle_runs_again_with_its_key() {
    for mode in MODES {
        let references = references(mode, 5, quick());
        let n = submit_append(mode, "search_notes");
        let world = long_world(5, quick());
        world.storage.fail_append(n, AppendFault::BeforeCommit);
        let ran = world.run(&Schedule::new(mode));
        let verdict = check(&world, &ran, &references, "safe");
        assert!(!verdict.told);
        let searches: Vec<_> = world
            .probe
            .seen()
            .into_iter()
            .filter(|seen| seen.tool == "search_notes")
            .collect();
        assert_eq!(searches.len(), 2);
        assert_eq!(searches[0].key, searches[1].key);
        let submitted = submits(&world, "search_notes");
        assert_eq!(submitted.len(), 1);
        assert_eq!(submitted[0].attempt, 2);
        let key = searches[0].key.as_ref().unwrap();
        assert_eq!(submitted[0].handle, json!(key.to_string()));

        // The `Unsafe` twin is answered "interrupted", and submits nothing.
        let references = References::long(Shape::Section8, false, mode, 5, false, quick());
        let n = submit_append(mode, "append_to_note");
        let world = long_world(5, quick());
        world.storage.fail_append(n, AppendFault::BeforeCommit);
        let ran = world.run(&Schedule::new(mode));
        let verdict = check(&world, &ran, &references, "unsafe");
        assert!(verdict.told);
        assert_eq!(verdict.appends, 1);
        assert!(submits(&world, "append_to_note").is_empty());
    }
}

#[test]
fn kills_while_pending_are_not_restarts() {
    // A limit of 2, and six takes dropped in a row while the first call is pending.
    let spec = LongSpec::new(10, 10);
    for mode in MODES {
        let references = references(mode, 2, spec);
        let world = long_world(2, spec);
        let mut takes = Vec::new();
        for _ in 0..6 {
            let take = drop_after_a_poll(&world, &world.process(), mode);
            assert!(take.ended.is_none(), "{take:#?}");
            takes.push(take);
        }
        let last = world.process().take(mode, Entry::Auto, Cut::None);
        let result = common::world::clone_result(last.ended.as_ref().unwrap());
        takes.push(last);
        let ran = Ran {
            takes,
            result,
            overlapping: false,
        };
        let verdict = check(&world, &ran, &references, "pending");
        assert!(!verdict.restart_limit && !verdict.told);
        assert_eq!(verdict.counted, 0);
        let resumes = kinds(&world)
            .iter()
            .filter(|kind| **kind == "run_resumed")
            .count();
        assert_eq!(resumes, 6);
    }
}

#[test]
fn the_pending_restart_limit_ends_a_poll_that_drops_the_take_every_time() {
    for mode in MODES {
        let world = long_world(2, endless(1 << 50));
        let mut ended = None;
        for take in 0..10 {
            let process = world.process_with(|options| options.pending_restart_limit = 3);
            let take_ = drop_after_a_poll(&world, &process, mode);
            if let Some(result) = take_.ended {
                ended = Some((take, result));
                break;
            }
        }
        // Started, then resumed three times while pending: the third resume ends it.
        let (take, result) = ended.expect("the run did not end");
        assert_eq!(take, 3);
        match result {
            Err(RunError::Failed(failure)) => assert_eq!(failure.kind, FailureKind::RestartLimit),
            other => panic!("{other:?}"),
        }
        let events = world.events();
        grammar(&world.stored(), &events).unwrap();
        let tail: Vec<_> = kinds(&world).into_iter().rev().take(2).collect();
        assert_eq!(tail, ["run_finished", "tool_call_interrupted"]);
        assert_eq!(world.server.cancelled().len(), 1);
        let audit = audit(&world).unwrap();
        assert_eq!(audit.cancels, 1);
    }
}

/// Polls `future` to its end with no waker: it must not wait on anything that
/// another poll would not move on.
fn block<T>(future: futures::future::LocalBoxFuture<'_, T>) -> T {
    let mut future = future;
    let waker = noop_waker();
    let mut cx = Context::from_waker(&waker);
    for _ in 0..100_000 {
        if let Poll::Ready(value) = future.as_mut().poll(&mut cx) {
            return value;
        }
    }
    panic!("the future does not end")
}

/// A world whose run parked at its first call.
fn parked(mode: Mode) -> World {
    let world = long_world(5, parking(5));
    let take = world.process().take(mode, Entry::Auto, Cut::None);
    assert!(
        matches!(take.ended, Some(Err(RunError::Parked { .. }))),
        "{take:#?}"
    );
    world
}

#[test]
fn abandon_closes_a_submitted_call_and_then_cancels() {
    for mode in MODES {
        let world = parked(mode);
        block(world.process().abandon()).unwrap();
        let tail: Vec<_> = kinds(&world).into_iter().rev().take(2).collect();
        assert_eq!(tail, ["run_finished", "tool_call_interrupted"]);
        // One append holds the close and `RunFinished`, then the cancel.
        let closes = records(&world, |did| {
            matches!(did, Did::Append { events, answer: Answered::Accepted, .. }
                if matches!(events.as_slice(), [Event::ToolCallInterrupted(_), Event::RunFinished(_)]))
        });
        let cancels = records(&world, |did| matches!(did, Did::Cancelled { .. }));
        assert_eq!(closes.len(), 1);
        assert_eq!(cancels.len(), 1);
        assert!(closes[0] < cancels[0]);
        assert_eq!(world.server.cancelled().len(), 1);
        audit(&world).unwrap();

        // A fault at that append cancels nothing; a retried abandon, once the close
        // committed, does nothing.
        for fault in FAULTS {
            let world = parked(mode);
            world
                .storage
                .fail_append(world.storage.appends() + 1, fault);
            assert!(block(world.process().abandon()).is_err());
            assert!(world.server.cancelled().is_empty(), "{fault:?}");
            block(world.process().abandon()).unwrap();
            let cancelled = world.server.cancelled().len();
            match fault {
                AppendFault::BeforeCommit => assert_eq!(cancelled, 1),
                AppendFault::AfterCommit => assert_eq!(cancelled, 0),
            }
            audit(&world).unwrap();
        }
    }
}

/// The calls the run gave up at their deadline.
fn gave_up(world: &World) -> usize {
    world
        .events()
        .iter()
        .filter(|event| {
            matches!(event, Event::ToolCallInterrupted(e) if e.answer.is_some())
                && text(event).contains("did not finish before its deadline")
        })
        .count()
}

#[test]
fn the_deadline_closes_a_submitted_call_and_then_cancels() {
    for mode in MODES {
        // Live: polled until the deadline, then closed and cancelled.
        let world = long_world(5, endless(1_000));
        let ran = world.run(&Schedule::new(mode));
        assert_eq!(ran.result.unwrap().output(), ANSWER);
        assert_eq!(gave_up(&world), 2);
        assert_eq!(world.server.cancelled().len(), 2);
        grammar(&world.stored(), &world.events()).unwrap();
        assert_eq!(audit(&world).unwrap().cancels, 2);
        assert!(submits(&world, "append_to_note").len() == 1);

        // On resume: a parked run taken again after its deadline.
        let spec = LongSpec {
            deadline_after_ms: 1_000_000,
            ..LongSpec::new(u32::MAX, 120_000)
        };
        let world = long_world(5, spec);
        let mut result = None;
        for take in 0..10u64 {
            let process = world.process_with(|options| {
                options.clock = Arc::new(KillClock::at(take * 10_000_000));
            });
            match process.take(mode, Entry::Auto, Cut::None).ended.unwrap() {
                Err(RunError::Parked { .. }) => {}
                other => {
                    result = Some(other);
                    break;
                }
            }
        }
        assert_eq!(result.unwrap().unwrap().output(), ANSWER);
        assert_eq!(gave_up(&world), 2);
        assert_eq!(world.server.cancelled().len(), 2);
        grammar(&world.stored(), &world.events()).unwrap();
        audit(&world).unwrap();
    }
}

#[test]
fn the_restart_limit_at_zero_closes_a_submitted_call() {
    for mode in MODES {
        let world = World::new(Shape::Section8, false, 0).made_long(parking(5));
        let take = world.process().take(mode, Entry::Auto, Cut::None);
        assert!(matches!(take.ended, Some(Err(RunError::Parked { .. }))));
        let take = world.process().take(mode, Entry::Auto, Cut::None);
        match take.ended.unwrap() {
            Err(RunError::Failed(failure)) => assert_eq!(failure.kind, FailureKind::RestartLimit),
            other => panic!("{other:?}"),
        }
        let tail: Vec<_> = kinds(&world).into_iter().rev().take(2).collect();
        assert_eq!(tail, ["run_finished", "tool_call_interrupted"]);
        assert_eq!(world.server.cancelled().len(), 1);
        audit(&world).unwrap();
    }
}

#[test]
fn a_proceeding_layer_lets_a_long_tool_submit() {
    for mode in MODES {
        let references = references(mode, 5, quick());
        let world = long_world(5, quick());
        let process = world.process();
        let seen = gate(process.agent.agent(), "append_to_note", false);
        let take = process.take(mode, Entry::Auto, Cut::None);
        let result = common::world::clone_result(take.ended.as_ref().unwrap());
        let ran = Ran {
            takes: vec![take],
            result,
            overlapping: false,
        };
        check(&world, &ran, &references, "proceeding");
        assert_eq!(seen.load(Ordering::SeqCst), 1);
        assert_eq!(submits(&world, "append_to_note").len(), 1);
        let done = world.events().iter().any(|event| {
            matches!(event, Event::ToolCallFinished(_))
                && text(event).contains("append_to_note is done")
        });
        assert!(done, "{:?}", kinds(&world));
    }
}

#[test]
fn a_refusing_layer_stops_a_long_tool() {
    for mode in MODES {
        let world = long_world(5, quick());
        let process = world.process();
        let seen = gate(process.agent.agent(), "append_to_note", true);
        let take = process.take(mode, Entry::Auto, Cut::None);
        assert!(matches!(take.ended, Some(Ok(_))), "{take:#?}");
        assert_eq!(seen.load(Ordering::SeqCst), 1);
        assert!(
            world
                .probe
                .seen()
                .iter()
                .all(|seen| seen.tool != "append_to_note")
        );
        assert!(submits(&world, "append_to_note").is_empty());
        let polled = records(&world, |did| {
            matches!(
                did,
                Did::Polled {
                    tool: "append_to_note",
                    ..
                }
            )
        });
        assert!(polled.is_empty());
        grammar(&world.stored(), &world.events()).unwrap();
    }
}

#[test]
fn a_parked_run_resumed_early_parks_again() {
    for mode in MODES {
        let spec = parking(3);
        let references = references(mode, 5, spec);
        let world = long_world(5, spec);
        let mut takes = Vec::new();
        let result = loop {
            assert!(takes.len() < 20, "the run does not end");
            let before = world.events().len();
            let (seen, polls) = (world.probe.seen().len(), world.server.polls());
            let take = world.process().take(mode, Entry::Auto, Cut::None);
            assert!(!take.waited_for_lease, "a parked run's lease is free");
            match take.ended.as_ref().unwrap() {
                Err(RunError::Parked { retry_after_ms }) => {
                    assert_eq!(*retry_after_ms, 120_000);
                    let events = world.events();
                    assert!(matches!(events.last(), Some(Event::RunSuspended(_))));
                    let open = block(world.process().agent.open_runs().boxed_local()).unwrap();
                    assert_eq!(open, std::slice::from_ref(&world.id));
                    // Resumed early: one poll, and nothing else but the resume and
                    // the park.
                    if !takes.is_empty()
                        && world.server.polls() == polls + 1
                        && events.len() == before + 2
                    {
                        assert_eq!(world.probe.seen().len(), seen);
                    }
                    if mode == Mode::Streamed {
                        let progress = &take.progress;
                        assert!(matches!(
                            progress.last(),
                            Some(Progress::Committed { event, .. })
                                if matches!(**event, Event::RunSuspended(_))
                        ));
                        assert!(matches!(
                            progress[progress.len() - 2],
                            Progress::Polled { .. }
                        ));
                    }
                }
                Ok(_) => {
                    let result = common::world::clone_result(take.ended.as_ref().unwrap());
                    takes.push(take);
                    break result;
                }
                Err(error) => panic!("{error}"),
            }
            takes.push(take);
        };
        // Each call: one take to submit and poll, three more to poll it to `Done`.
        assert_eq!(takes.len(), 7, "{takes:#?}");
        let ran = Ran {
            takes,
            result,
            overlapping: false,
        };
        let verdict = check(&world, &ran, &references, "parked");
        assert_eq!(verdict.counted, 0);
        assert_eq!(verdict.suspends, 6);
        let early = kinds(&world)
            .windows(2)
            .filter(|pair| pair == &["run_resumed", "run_suspended"])
            .count();
        assert_eq!(early, 4);
    }
}

#[test]
fn a_suspend_while_submitting_polling_or_waiting() {
    // A limit of 1: a resume after any of these suspends counted would end the run.
    // A streamed take moves past several await points in one poll: the suspend in the
    // tool is counted over both modes.
    let spec = quick();
    let mut in_tool = 0;
    for mode in MODES {
        let references = references(mode, 1, spec);
        let mut in_loop = 0;
        for n in 0..=references.polls {
            let world = long_world(1, spec);
            let take = world.process().take(mode, Entry::Auto, Cut::Suspend(n));
            let tail: Vec<_> = kinds(&world).into_iter().rev().take(2).collect();
            if matches!(take.ended, Some(Err(RunError::Suspended)))
                && tail == ["run_suspended", "tool_call_submitted"]
            {
                // The tool submitted within the grace: parked without a poll.
                if world.server.polls() == 0 {
                    in_tool += 1;
                } else {
                    in_loop += 1;
                }
            }
            let mut ran = world.run(&Schedule::new(mode));
            ran.takes.insert(0, take);
            let verdict = check(&world, &ran, &references, &format!("suspend at {n}"));
            assert!(!verdict.told && !verdict.restart_limit && verdict.counted == 0);
        }
        assert!(in_loop > 0, "{mode:?}");
    }
    assert!(in_tool > 0);
}

#[test]
fn no_poller_live_or_at_resume() {
    for mode in MODES {
        // Live: a failed result at once, and the run goes on.
        let world = long_world(
            5,
            LongSpec {
                poller: false,
                ..quick()
            },
        );
        let ran = world.run(&Schedule::new(mode));
        assert!(ran.result.is_ok());
        assert!(submits(&world, "search_notes").is_empty());
        let answers = world
            .events()
            .iter()
            .filter(|event| {
                matches!(event, Event::ToolCallFinished(_))
                    && text(event).contains("no poller is registered")
                    && text(event).contains("started its work")
            })
            .count();
        assert_eq!(answers, 2);
        assert_eq!(world.server.polls(), 0);

        // At resume: the parked call is answered "unavailable", nothing is cancelled.
        let mut world = parked(mode);
        world.long = Some(LongSpec {
            poller: false,
            ..parking(5)
        });
        let take = world.process().take(mode, Entry::Auto, Cut::None);
        assert!(matches!(take.ended, Some(Ok(_))), "{take:#?}");
        let unavailable = world.events().iter().any(|event| {
            matches!(event, Event::ToolCallInterrupted(e) if e.answer.is_some())
                && text(event).contains("can no longer follow")
        });
        assert!(unavailable, "{:?}", kinds(&world));
        assert!(world.server.cancelled().is_empty());
        grammar(&world.stored(), &world.events()).unwrap();
    }
}

#[test]
fn a_failed_result_with_a_handle_is_recorded_and_cancelled() {
    for mode in MODES {
        let world = long_world(
            5,
            LongSpec {
                publish: Publish::Failed,
                ..quick()
            },
        );
        let ran = world.run(&Schedule::new(mode));
        assert!(ran.result.is_ok());
        assert!(submits(&world, "search_notes").is_empty());
        assert_eq!(world.server.polls(), 0);
        assert_eq!(world.server.cancelled().len(), 2);
        assert_eq!(audit(&world).unwrap().cancels, 2);

        // With no poller: the tool's own failure, not "cannot follow", and no cancel.
        let world = long_world(
            5,
            LongSpec {
                publish: Publish::Failed,
                poller: false,
                ..quick()
            },
        );
        assert!(world.run(&Schedule::new(mode)).result.is_ok());
        let own = world
            .events()
            .iter()
            .filter(|event| {
                matches!(event, Event::ToolCallFinished(_))
                    && text(event).contains("refused")
                    && !text(event).contains("cannot wait")
            })
            .count();
        assert_eq!(own, 2);
        assert!(world.server.cancelled().is_empty());
    }
}

#[test]
fn a_pending_restart_limit_of_zero_ends_no_run_without_a_handle() {
    for mode in MODES {
        // A crash before any submit, then a resume at `pending_restart_limit: 0`.
        let world = long_world(5, quick());
        let take =
            world
                .process()
                .take(mode, Entry::Auto, Cut::Fault(2, AppendFault::BeforeCommit));
        assert!(take.ended.is_some_and(|ended| ended.is_err()));
        let process = world.process_with(|options| options.pending_restart_limit = 0);
        let take = process.take(mode, Entry::Auto, Cut::None);
        assert_eq!(take.ended.unwrap().unwrap().output(), ANSWER);
    }
}

#[test]
fn a_handle_that_does_not_decode_is_a_failed_result() {
    for mode in MODES {
        let world = long_world(
            5,
            LongSpec {
                publish: Publish::Undecodable,
                ..quick()
            },
        );
        let ran = world.run(&Schedule::new(mode));
        assert!(ran.result.is_ok());
        let answers = world
            .events()
            .iter()
            .filter(|event| {
                matches!(event, Event::ToolCallFinished(_))
                    && text(event).contains("does not decode")
            })
            .count();
        assert_eq!(answers, 2);
        assert!(world.server.cancelled().is_empty());
        assert_eq!(world.server.polls(), 0);
    }
}

/// A world whose run [`SOURCE`] parked at its first call, and the fork's id.
fn parked_source(mode: Mode) -> (World, RunId) {
    let mut world = long_world(5, parking(5));
    let fork = world.id.clone();
    world.id = RunId::new(SOURCE).unwrap();
    let take = world.process().take(mode, Entry::Auto, Cut::None);
    assert!(matches!(take.ended, Some(Err(RunError::Parked { .. }))));
    (world, fork)
}

#[test]
fn a_fork_at_a_submitted_open_call_is_refused_without_a_poll() {
    for mode in MODES {
        let (world, fork) = parked_source(mode);
        let polls = world.server.polls();
        let forked = block(world.process().agent.fork(&world.id, 2, fork).boxed_local());
        assert!(
            matches!(forked, Err(RunError::ForkPoint { turn: 2 })),
            "{forked:?}"
        );
        assert_eq!(world.server.polls(), polls);
    }
}

#[test]
fn a_fork_lists_a_pending_submitted_call_as_open() {
    for mode in MODES {
        let (world, fork) = parked_source(mode);
        let forked = block(world.process().agent.fork(&world.id, 1, fork).boxed_local()).unwrap();
        let open: Vec<_> = forked
            .dropped
            .iter()
            .map(|call| (call.name.as_str(), call.open))
            .collect();
        assert_eq!(open, [("search_notes", true)]);
    }
}

#[test]
fn a_fork_that_copies_a_closed_submitted_call_resumes_with_no_poller() {
    for mode in MODES {
        let references = references(mode, 5, quick());
        let (mut world, _) = World::forked_with(Shape::Section8, false, 5, mode, 2, Some(quick()));
        // The copied rows hold the handles.
        assert_eq!(submits(&world, "append_to_note").len(), 1);
        world.long = Some(LongSpec {
            poller: false,
            ..quick()
        });
        let ran = world.run(&Schedule::new(mode));
        // The journal starts at the fork, so the audit does not apply.
        world.check(&ran, &references, false).unwrap();
        assert_eq!(world.server.polls(), 6, "the source's polls only");
    }
}
