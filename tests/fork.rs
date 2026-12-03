//! Forking a run, row D-15 (design note, section 30): `DurableAgent::fork` copies the
//! steps of a run before a turn into a new open run, which then goes on from there.
//!
//! The runs are those of the kill world (`common::world`): section 8's two calls in one
//! reply, or one call a turn over three turns. The kill tests on a fork are in
//! `tests/kill.rs`; the fork of a log written by 0.1.0 is in `tests/fixtures.rs`.

mod common;

use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};

use common::world::*;
use common::{ANSWER, AppendToNote, SearchNotes};
use futures::executor::block_on;
use futures::task::noop_waker;
use rig_agent::AgentBuilder;
use rig_agent::test_utils::{MockCompletionModel, MockTurn};
use rig_core::error::{ErrorKind, ErrorReport};
use rig_durable::{
    Acquired, AppendFault, DroppedCall, DurableAgent, Event, ForkOrigin, Forked, LOG_FORMAT,
    MemoryStorage, NewEvent, RunError, RunId, RunStarted, Seq, Storage, StoredEvent, ToolReplay,
    kind,
};
use serde_json::{Value, json};

const MODES: [Mode; 2] = [Mode::Unary, Mode::Streamed];

fn id(name: &str) -> RunId {
    RunId::new(name).unwrap()
}

fn source() -> RunId {
    id(SOURCE)
}

/// The run the forks are made into.
fn fork_id() -> RunId {
    id("fork")
}

/// A world whose run [`SOURCE`] is driven to its end in `mode`.
fn finished(shape: Shape, mode: Mode) -> World {
    let mut world = World::new(shape, false, 5);
    world.id = source();
    let ran = world.run(&Schedule::new(mode));
    assert!(ran.result.is_ok(), "{:?}", ran.result);
    world
}

/// A world whose run [`SOURCE`] was killed by a fault at its append `n`, left open.
fn killed(shape: Shape, mode: Mode, n: u64) -> World {
    let mut world = World::new(shape, false, 5);
    world.id = source();
    let take = world
        .process()
        .take(mode, Entry::Auto, Cut::Fault(n, AppendFault::BeforeCommit));
    assert!(!matches!(take.ended, Some(Ok(_))), "{take:#?}");
    world
}

fn rows(world: &World, run: &RunId) -> Vec<StoredEvent> {
    block_on(world.storage.load(run, Seq::ZERO)).unwrap()
}

fn started(row: &StoredEvent) -> RunStarted {
    match row.decode().unwrap() {
        Event::RunStarted(started) => started,
        other => panic!("{other:?}"),
    }
}

/// `fork` by a new process of `world`.
fn fork(world: &World, from: &RunId, turn: u32, to: RunId) -> Result<Forked, RunError> {
    block_on(world.process().agent.fork(from, turn, to))
}

/// Takes the world's run `run` in `mode` until it ends, by new processes.
fn drive(world: &mut World, run: RunId, mode: Mode) -> String {
    world.id = run;
    let ran = world.run(&Schedule::new(mode));
    ran.result.expect("the run answers").output()
}

/// Writes `rows` as the log of `run`, as stored.
fn write(storage: &MemoryStorage, run: &RunId, rows: &[StoredEvent]) {
    block_on(async {
        let Acquired::Taken(lease) = storage.acquire(run, "forger", 1, 0, true).await.unwrap()
        else {
            panic!("leased")
        };
        let rows: Vec<NewEvent> = rows
            .iter()
            .map(|row| NewEvent {
                format: row.format,
                kind: Box::leak(row.kind.clone().into_boxed_str()),
                at_ms: row.at_ms,
                body: row.body.clone(),
            })
            .collect();
        storage
            .append(run, &lease.fence, Seq::ZERO, &rows)
            .await
            .unwrap();
        storage.release(&lease).await.unwrap();
    });
}

fn edit(row: &mut StoredEvent, change: impl FnOnce(&mut Value)) {
    let mut body: Value = serde_json::from_str(&row.body).unwrap();
    change(&mut body);
    row.body = body.to_string();
}

/// The fields a backend stores, without the seq.
fn as_stored(row: &StoredEvent) -> (u16, &str, u64, &str) {
    (row.format, row.kind.as_str(), row.at_ms, row.body.as_str())
}

/// Whether `run` has no event and no lease row: the next take of it is epoch 1.
fn untouched(world: &World, run: &RunId) -> bool {
    rows(world, run).is_empty()
        && matches!(
            block_on(world.storage.acquire(run, "checker", 1, u64::MAX / 2, false)),
            Ok(Acquired::Taken(lease)) if lease.fence.epoch == 1
        )
}

#[test]
fn a_fork_before_the_last_turn_answers_again_and_runs_no_tool() {
    for mode in MODES {
        let mut world = finished(Shape::Section8, mode);
        let before = rows(&world, &source());
        let requests = world.responder.requests();
        let tools = world.probe.seen().len();
        assert_eq!(tools, 2);

        let forked = fork(&world, &source(), 2, fork_id()).unwrap();
        // Turn 2 made no tool call.
        assert!(forked.dropped.is_empty());
        assert_eq!(
            rows(&world, &source()),
            before,
            "the fork wrote to the source"
        );

        // The fork's log: its own `RunStarted`, the source's turn 1 as stored, and
        // `RunSuspended`.
        let log = rows(&world, &fork_id());
        assert_eq!(log.len(), 8);
        let (theirs, ours) = (started(&before[0]), started(&log[0]));
        assert_eq!(log[0].format, LOG_FORMAT);
        assert_eq!(
            ours.fork,
            Some(ForkOrigin::new(source(), theirs.start.clone(), 2))
        );
        assert_ne!(ours.start, theirs.start);
        assert_eq!(ours.versions, theirs.versions);
        assert_eq!(
            serde_json::to_value(&ours.prompt).unwrap(),
            serde_json::to_value(&theirs.prompt).unwrap()
        );
        for (copied, original) in log[1..7].iter().zip(&before[1..7]) {
            assert_eq!(as_stored(copied), as_stored(original));
        }
        assert_eq!(log[7].kind, kind::RUN_SUSPENDED);

        // Resumed, it sends turn 2's request again, gets a new answer, and runs no tool.
        let answer = drive(&mut world, fork_id(), mode);
        assert_eq!(answer, ANSWER);
        assert_eq!(world.probe.seen().len(), tools, "a tool ran again");
        let sent = world.responder.requests();
        assert_eq!(sent.len(), requests.len() + 1);
        assert_eq!(sent.last(), requests.last());
        let kinds: Vec<String> = rows(&world, &fork_id())[7..]
            .iter()
            .map(|row| row.kind.clone())
            .collect();
        assert_eq!(
            kinds,
            [
                kind::RUN_SUSPENDED,
                kind::RUN_RESUMED,
                kind::MODEL_CALL_STARTED,
                kind::MODEL_CALL_FINISHED,
                kind::RUN_FINISHED
            ]
        );
        assert_eq!(rows(&world, &source()), before, "the source changed");
    }
}

#[test]
fn a_fork_returns_the_calls_it_drops() {
    let world = finished(Shape::Section8, Mode::Unary);
    let forked = fork(&world, &source(), 1, fork_id()).unwrap();
    assert_eq!(
        calls(&forked),
        [
            (1, 0, "search_notes", ToolReplay::Safe, false),
            (1, 1, "append_to_note", ToolReplay::Unsafe, false),
        ]
    );

    // A source killed after `append_to_note` ran in turn 2, before its result was
    // recorded: the call is open, and a fork before turn 2 drops it.
    let mut world = killed(Shape::ThreeTurns, Mode::Unary, 9);
    assert_eq!(world.probe.seen().len(), 2);
    let before = rows(&world, &source());
    let forked = fork(&world, &source(), 2, fork_id()).unwrap();
    assert_eq!(
        calls(&forked),
        [(2, 0, "append_to_note", ToolReplay::Unsafe, true)]
    );
    // Effects are not undone: the fork's model calls it again, under the fork's key.
    assert_eq!(drive(&mut world, fork_id(), Mode::Unary), ANSWER);
    let seen = world.probe.seen();
    let appends: Vec<_> = seen
        .iter()
        .filter(|seen| seen.tool == "append_to_note")
        .map(|seen| seen.key.clone().unwrap())
        .collect();
    assert_eq!(appends.len(), 2);
    assert_ne!(appends[0].start, appends[1].start);
    assert_eq!(appends[1].run, fork_id());
    // The source is untouched by the fork and goes on by itself.
    assert_eq!(rows(&world, &source()), before);
    assert_eq!(drive(&mut world, source(), Mode::Unary), NOT_CONFIRMED);
    assert_eq!(rows(&world, &source())[..before.len()], before[..]);
}

/// The dropped calls as `(turn, index, name, replay, open)`.
fn calls(forked: &Forked) -> Vec<(u32, u32, &str, ToolReplay, bool)> {
    forked
        .dropped
        .iter()
        .map(|call: &DroppedCall| {
            (
                call.turn,
                call.index,
                call.name.as_str(),
                call.replay,
                call.open,
            )
        })
        .collect()
}

#[test]
fn a_fork_at_an_open_intent_is_refused_and_does_nothing() {
    // Section 8's run killed with `search_notes` (`Safe`) open, or `append_to_note`
    // (`Unsafe`) open: both in turn 1, before the fork point 2.
    for n in [5, 7] {
        for mode in MODES {
            let world = killed(Shape::Section8, mode, n);
            let (before, tools, sends) = (
                rows(&world, &source()),
                world.probe.seen().len(),
                world.responder.requests().len(),
            );
            let forked = fork(&world, &source(), 2, fork_id());
            assert!(
                matches!(forked, Err(RunError::ForkPoint { turn: 2 })),
                "{forked:?}"
            );
            // The dry replay ran nothing, sent nothing and wrote nothing.
            assert_eq!(world.probe.seen().len(), tools);
            assert_eq!(world.responder.requests().len(), sends);
            assert_eq!(rows(&world, &source()), before);
            assert!(untouched(&world, &fork_id()));
            // Before turn 1, nothing is open: the open call is dropped.
            let forked = fork(&world, &source(), 1, id("before-1")).unwrap();
            assert_eq!(
                calls(&forked).last().map(|call| call.4),
                Some(true),
                "{forked:?}"
            );
        }
    }
}

#[test]
fn a_fork_point_the_run_does_not_reach_is_refused() {
    let world = finished(Shape::Section8, Mode::Unary);
    for turn in [0, 3, 9] {
        let forked = fork(&world, &source(), turn, fork_id());
        assert!(
            matches!(forked, Err(RunError::ForkPoint { turn: t }) if t == turn),
            "{forked:?}"
        );
    }
    assert!(matches!(
        fork(&world, &id("nothing"), 1, fork_id()),
        Err(RunError::NotFound)
    ));
    let source_rows = rows(&world, &source());

    // A fatal tool outcome ends a run before any later turn.
    let mut fatal = source_rows[..6].to_vec();
    let mut outcome = source_rows[6].clone();
    edit(&mut outcome, |body| {
        body["outcome"] = json!({
            "fatal": ErrorReport::new(ErrorKind::HandlerUnavailable, "gone")
        });
    });
    fatal.push(outcome);
    fatal.push(StoredEvent {
        seq: Seq::new(8),
        ..source_rows[9].clone()
    });
    write(&world.storage, &id("fatal"), &fatal);
    let forked = fork(&world, &id("fatal"), 2, fork_id());
    assert!(
        matches!(forked, Err(RunError::ForkPoint { turn: 2 })),
        "{forked:?}"
    );

    // A newer log format anywhere in the source.
    let mut newer = source_rows.clone();
    newer[9].format = LOG_FORMAT + 1;
    write(&world.storage, &id("newer"), &newer);
    assert!(matches!(
        fork(&world, &id("newer"), 2, fork_id()),
        Err(RunError::LogTooNew { seq, .. }) if seq.get() == 10
    ));

    // A prefix that does not replay: other arguments for `search_notes`.
    let mut forged = source_rows.clone();
    edit(&mut forged[3], |body| {
        body["args"] = json!(r#"{"query":"Paris"}"#);
    });
    write(&world.storage, &id("forged"), &forged);
    let forked = fork(&world, &id("forged"), 2, fork_id());
    assert!(
        matches!(forked, Err(RunError::Divergence { seq, .. }) if seq.get() == 4),
        "{forked:?}"
    );

    // Another model: this agent could not resume the fork.
    let other = AgentBuilder::named_model(
        "other",
        MockCompletionModel::from_turns([MockTurn::text(ANSWER)]),
    )
    .tool(SearchNotes(world.probe.clone()))
    .tool(AppendToNote(world.probe.clone()))
    .build();
    let agent = DurableAgent::new(other, world.storage.clone(), world.options.clone()).unwrap();
    assert!(matches!(
        block_on(agent.fork(&source(), 2, fork_id())),
        Err(RunError::ModelChanged { .. })
    ));
    assert!(untouched(&world, &fork_id()));
    assert_eq!(rows(&world, &source()), source_rows);
}

#[test]
fn the_rows_after_the_fork_point_need_not_decode() {
    // A later turn whose Rig types no longer decode in this build: a fork before it
    // does not read it.
    let mut world = finished(Shape::Section8, Mode::Unary);
    let mut later = rows(&world, &source());
    edit(&mut later[8], |body| {
        body["outcome"] = json!({"from_a_later_rig": 1})
    });
    write(&world.storage, &id("later"), &later);
    let forked = fork(&world, &id("later"), 2, fork_id()).unwrap();
    assert!(forked.dropped.is_empty());
    assert_eq!(drive(&mut world, fork_id(), Mode::Unary), ANSWER);

    // But the dropped calls are never silently short: a tool call after the fork point
    // whose own fields do not read is a decode error, and nothing is written.
    let world = finished(Shape::ThreeTurns, Mode::Unary);
    let mut broken = rows(&world, &source());
    let at = broken
        .iter()
        .position(|row| row.body.contains("append_to_note") && row.kind == kind::TOOL_CALL_STARTED)
        .unwrap();
    edit(&mut broken[at], |body| {
        body.as_object_mut().unwrap().remove("replay");
    });
    write(&world.storage, &id("broken"), &broken);
    let forked = fork(&world, &id("broken"), 2, fork_id());
    assert!(matches!(forked, Err(RunError::Decode(_))), "{forked:?}");
    assert!(untouched(&world, &fork_id()));
}

#[test]
fn a_new_call_in_a_fork_carries_the_forks_start() {
    for (shape, turn, tools) in [(Shape::Section8, 1, 2), (Shape::ThreeTurns, 2, 1)] {
        for mode in MODES {
            let mut world = finished(shape, mode);
            let theirs = started(&rows(&world, &source())[0]).start;
            let before = world.probe.seen().len();
            fork(&world, &source(), turn, fork_id()).unwrap();
            assert_eq!(drive(&mut world, fork_id(), mode), ANSWER);
            let log = rows(&world, &fork_id());
            let ours = started(&log[0]).start;
            let epochs: Vec<u64> = log
                .iter()
                .filter_map(|row| match row.decode().unwrap() {
                    Event::RunResumed(resumed) => Some(resumed.epoch),
                    _ => None,
                })
                .collect();
            assert_eq!(epochs.len(), 1);
            let seen = &world.probe.seen()[before..];
            assert_eq!(seen.len(), tools);
            for seen in seen {
                let key = seen.key.clone().unwrap();
                let token = seen.token.clone().unwrap();
                assert_eq!((key.run, key.start), (fork_id(), ours.clone()));
                assert!(key.turn >= turn);
                assert_eq!(
                    (token.run, token.start, token.epoch),
                    (fork_id(), ours.clone(), epochs[0])
                );
                assert_ne!(ours, theirs);
            }
        }
    }
}

#[test]
fn a_fork_of_a_fork() {
    for mode in MODES {
        let mut world = finished(Shape::Section8, mode);
        let tools = world.probe.seen().len();
        fork(&world, &source(), 2, fork_id()).unwrap();
        // Of the fork while it is still open, as `fork` left it.
        let forked = fork(&world, &fork_id(), 2, id("grandchild")).unwrap();
        assert!(forked.dropped.is_empty());
        let log = rows(&world, &id("grandchild"));
        let parent = started(&rows(&world, &fork_id())[0]);
        assert_eq!(
            started(&log[0]).fork,
            Some(ForkOrigin::new(fork_id(), parent.start, 2))
        );
        assert_eq!(
            log.iter().map(|row| row.kind.as_str()).collect::<Vec<_>>(),
            rows(&world, &fork_id())
                .iter()
                .map(|row| row.kind.as_str())
                .collect::<Vec<_>>()
        );
        assert_eq!(drive(&mut world, id("grandchild"), mode), ANSWER);
        // And of the fork once it finished: its `RunResumed` is not copied.
        assert_eq!(drive(&mut world, fork_id(), mode), ANSWER);
        fork(&world, &fork_id(), 2, id("later")).unwrap();
        assert_eq!(rows(&world, &id("later")).len(), 8);
        assert_eq!(drive(&mut world, id("later"), mode), ANSWER);
        assert_eq!(world.probe.seen().len(), tools, "a tool ran again");
    }
}

#[test]
fn a_retried_fork_finds_its_fork() {
    let mut world = finished(Shape::Section8, Mode::Unary);
    let first = fork(&world, &source(), 1, fork_id()).unwrap();
    let log = rows(&world, &fork_id());
    let appends = world.storage.appends();
    assert_eq!(fork(&world, &source(), 1, fork_id()).unwrap(), first);
    assert_eq!(rows(&world, &fork_id()), log);
    assert_eq!(world.storage.appends(), appends, "a retry wrote");

    // Not this fork: another turn, another source, a run that is not a fork, itself.
    let reused = |world: &World, from: &RunId, turn: u32, to: RunId| {
        let forked = fork(world, from, turn, to);
        assert!(matches!(forked, Err(RunError::RunIdReused)), "{forked:?}");
    };
    reused(&world, &source(), 2, fork_id());
    fork(&world, &source(), 2, id("other")).unwrap();
    reused(&world, &id("other"), 1, fork_id());
    reused(&world, &fork_id(), 1, source());
    reused(&world, &source(), 1, source());

    // The source deleted: `Ok`, with no dropped call to read.
    block_on(world.process().agent.delete(&source())).unwrap();
    assert_eq!(
        fork(&world, &source(), 1, fork_id()).unwrap().dropped,
        Vec::<DroppedCall>::new()
    );
    // And started again: another run with the same id.
    drive(&mut world, source(), Mode::Unary);
    reused(&world, &source(), 1, fork_id());
    assert_eq!(rows(&world, &fork_id()), log);
}

#[test]
fn a_fork_cut_by_a_fault_is_made_by_the_retry() {
    for fault in [AppendFault::BeforeCommit, AppendFault::AfterCommit] {
        for mode in MODES {
            let mut world = finished(Shape::Section8, mode);
            let tools = world.probe.seen().len();
            world
                .storage
                .fail_append(world.storage.appends() + 1, fault);
            let failed = fork(&world, &source(), 2, fork_id());
            assert!(matches!(failed, Err(RunError::Storage(_))), "{failed:?}");
            let committed = !rows(&world, &fork_id()).is_empty();
            assert_eq!(committed, fault == AppendFault::AfterCommit);
            // The retry waits out the dead process's lease when it must.
            fork(&world, &source(), 2, fork_id()).unwrap();
            assert_eq!(rows(&world, &fork_id()).len(), 8);
            assert_eq!(drive(&mut world, fork_id(), mode), ANSWER);
            assert_eq!(world.probe.seen().len(), tools);
        }
    }
}

#[test]
fn a_fork_dropped_at_any_poll_is_made_by_the_retry() {
    let mut polls = 0;
    loop {
        let mut world = finished(Shape::Section8, Mode::Unary);
        let tools = world.probe.seen().len();
        let done = {
            let process = world.process();
            let from = source();
            let mut future: Pin<Box<dyn Future<Output = _> + '_>> =
                Box::pin(process.agent.fork(&from, 2, fork_id()));
            let waker = noop_waker();
            let mut cx = Context::from_waker(&waker);
            (0..polls).any(|_| matches!(future.as_mut().poll(&mut cx), Poll::Ready(Ok(_))))
        };
        fork(&world, &source(), 2, fork_id()).unwrap();
        let log = rows(&world, &fork_id());
        assert_eq!(log.len(), 8, "after {polls} polls");
        assert_eq!(drive(&mut world, fork_id(), Mode::Unary), ANSWER);
        assert_eq!(world.probe.seen().len(), tools);
        if done {
            break;
        }
        polls += 1;
        assert!(polls < 100, "the fork does not end");
    }
    assert!(polls > 3, "{polls}");
}

#[test]
fn a_new_run_is_not_a_fork() {
    let world = finished(Shape::Section8, Mode::Unary);
    let first = &rows(&world, &source())[0];
    assert_eq!(first.format, LOG_FORMAT);
    let body: Value = serde_json::from_str(&first.body).unwrap();
    assert_eq!(body.get("fork"), Some(&Value::Null));
    assert_eq!(started(first).fork, None);
}
