//! The logs written by 0.1.0 still resume (design note, sections 13 and 30.7).
//!
//! `tests/fixtures/format-1` holds logs in log format 1, written by the 0.1.0 release
//! commit `993d13c` (tag `v0.1.0` once the owner makes it) with the generator kept
//! beside them. Each is a run of the kill world, finished or left open, unary or
//! streamed; two of them were cut many times and hold every kind of format 1 event.
//! Each is stored here as it was written and taken by this build. `tests/fixtures/format-2`
//! holds three logs in format 2, written by `038cfb2`, the last commit that wrote it
//! (design note, section 31.2): finished, open, and a fork left open.

mod common;

use common::ANSWER;
use common::world::*;
use futures::executor::block_on;
use rig_durable::{Acquired, Event, LOG_FORMAT, NewEvent, RunId, Seq, Storage, StoredEvent, kind};
use serde_json::Value;

const NAMES: [&str; 6] = [
    "finished-unary",
    "finished-streamed",
    "open-unary",
    "open-streamed",
    "eventful-finished",
    "eventful-open",
];

/// A fixture log, and a world whose run is it.
struct Fixture {
    file: Value,
    rows: Vec<StoredEvent>,
    world: World,
    mode: Mode,
}

impl Fixture {
    /// A format 1 log, written by 0.1.0.
    fn load(name: &'static str) -> Self {
        Self::load_format(1, name)
    }

    /// A log of `format`, written by the commit that wrote that format last.
    fn load_format(format: u16, name: &'static str) -> Self {
        let path = format!(
            "{}/tests/fixtures/format-{format}/{name}.json",
            env!("CARGO_MANIFEST_DIR")
        );
        let file: Value = serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
        let commit = match format {
            1 => "993d13c",
            _ => "038cfb2",
        };
        assert_eq!(file["commit"], commit);
        assert_eq!(file["rig_durable"], "0.1.0");
        let rows: Vec<StoredEvent> = file["rows"]
            .as_array()
            .unwrap()
            .iter()
            .map(|row| StoredEvent {
                seq: Seq::new(row["seq"].as_u64().unwrap()),
                format: u16::try_from(row["format"].as_u64().unwrap()).unwrap(),
                kind: row["kind"].as_str().unwrap().to_owned(),
                at_ms: row["at_ms"].as_u64().unwrap(),
                body: row["body"].as_str().unwrap().to_owned(),
            })
            .collect();
        let shape = match file["shape"].as_str().unwrap() {
            "Section8" => Shape::Section8,
            "ThreeTurns" => Shape::ThreeTurns,
            other => panic!("{other}"),
        };
        let mode = match file["mode"].as_str().unwrap() {
            "unary" => Mode::Unary,
            "streamed" => Mode::Streamed,
            other => panic!("{other}"),
        };
        let world = World::new(shape, file["flaky"].as_bool().unwrap(), 5);
        assert_eq!(file["run"], world.id.as_str());
        write(&world, &world.id, &rows);
        Self {
            file,
            rows,
            world,
            mode,
        }
    }

    fn stored(&self, run: &RunId) -> Vec<StoredEvent> {
        block_on(self.world.storage.load(run, Seq::ZERO)).unwrap()
    }
}

/// Stores `rows` as the log of `run`, as they were written.
fn write(world: &World, run: &RunId, rows: &[StoredEvent]) {
    block_on(async {
        let Acquired::Taken(lease) = world
            .storage
            .acquire(run, "fixture", 1, 0, true)
            .await
            .unwrap()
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
        world
            .storage
            .append(run, &lease.fence, Seq::ZERO, &rows)
            .await
            .unwrap();
        world.storage.release(&lease).await.unwrap();
    });
}

#[test]
fn every_row_of_the_fixtures_decodes() {
    let mut kinds = std::collections::BTreeSet::new();
    for name in NAMES {
        let fixture = Fixture::load(name);
        for row in &fixture.rows {
            assert_eq!(row.format, 1, "{name}");
            row.decode()
                .unwrap_or_else(|error| panic!("{name}: {error}"));
            kinds.insert(row.kind.clone());
        }
    }
    // Every kind of format 1 is read by some test.
    for kind in [
        kind::RUN_STARTED,
        kind::RUN_RESUMED,
        kind::RUN_SUSPENDED,
        kind::MODEL_CALL_STARTED,
        kind::MODEL_CALL_FINISHED,
        kind::MODEL_CALL_INTERRUPTED,
        kind::TOOL_CALL_STARTED,
        kind::TOOL_CALL_FINISHED,
        kind::TOOL_CALL_INTERRUPTED,
        kind::RUN_FINISHED,
    ] {
        assert!(kinds.contains(kind), "no fixture holds `{kind}`");
    }
    const { assert!(LOG_FORMAT > 1) };
}

/// The logs written in format 2 by `038cfb2` (design note, section 31.2).
const FORMAT_2: [&str; 3] = ["finished-unary", "open-unary", "fork-open"];

#[test]
fn every_row_of_the_format_2_fixtures_decodes() {
    for name in FORMAT_2 {
        let fixture = Fixture::load_format(2, name);
        for row in &fixture.rows {
            assert_eq!(row.format, 2, "{name}");
            row.decode()
                .unwrap_or_else(|error| panic!("{name}: {error}"));
        }
    }
    // The fork's `RunStarted` holds its source.
    let fork = Fixture::load_format(2, "fork-open");
    let Ok(Event::RunStarted(started)) = fork.rows[0].decode() else {
        panic!("fork-open")
    };
    assert!(started.fork.is_some());
    const { assert!(LOG_FORMAT > 2) };
}

#[test]
fn the_fixtures_resume() {
    let all = NAMES
        .iter()
        .map(|name| (1, *name))
        .chain(FORMAT_2.iter().map(|name| (2, *name)));
    for (format, name) in all {
        let fixture = Fixture::load_format(format, name);
        let world = &fixture.world;
        let finished = fixture.rows.last().unwrap().kind == kind::RUN_FINISHED;
        let ran = world.run(&Schedule::new(fixture.mode));
        let answer = ran
            .result
            .unwrap_or_else(|error| panic!("{name}: {error}"))
            .output();
        let stored = fixture.stored(&world.id);
        // The rows written by 0.1.0 are left as they were.
        assert_eq!(stored[..fixture.rows.len()], fixture.rows[..], "{name}");
        let tools: Vec<&str> = world.probe.seen().iter().map(|seen| seen.tool).collect();
        if finished {
            // The recorded outcome, with nothing run, sent or written.
            assert_eq!(stored.len(), fixture.rows.len(), "{name}");
            let Ok(Event::RunFinished(recorded)) = fixture.rows.last().unwrap().decode() else {
                panic!("{name}")
            };
            assert_eq!(answer, recorded.summary.text, "{name}");
            assert!(tools.is_empty(), "{name}: {tools:?}");
            assert!(world.responder.requests().is_empty(), "{name}");
        } else {
            // What 0.1.0 did when it went on with the run.
            let continued = &fixture.file["continued"];
            assert_eq!(answer, continued["answer"].as_str().unwrap(), "{name}");
            let expected: Vec<&str> = continued["tools"]
                .as_array()
                .unwrap()
                .iter()
                .map(|tool| tool.as_str().unwrap())
                .collect();
            assert_eq!(tools, expected, "{name}");
            // Every new event is in this build's format.
            for row in &stored[fixture.rows.len()..] {
                assert_eq!(row.format, LOG_FORMAT, "{name}");
            }
        }
    }
}

#[test]
fn a_fixture_forks() {
    // A fork of a log written by 0.1.0: its format 1 rows under a format 2
    // `RunStarted`.
    for (name, turn, answer, tools) in [
        ("finished-unary", 2, ANSWER, vec![]),
        (
            "finished-streamed",
            1,
            ANSWER,
            vec!["search_notes", "append_to_note"],
        ),
        // Turn 1's failed attempt and the `Safe` call run again are copied.
        ("eventful-finished", 2, ANSWER, vec!["append_to_note"]),
        // So is turn 2's `Unsafe` call answered "interrupted".
        ("eventful-finished", 3, NOT_CONFIRMED, vec![]),
        ("eventful-open", 3, NOT_CONFIRMED, vec![]),
    ] {
        let mut fixture = Fixture::load(name);
        let to = RunId::new("fork").unwrap();
        let forked = block_on(fixture.world.process().agent.fork(
            &fixture.world.id,
            turn,
            to.clone(),
        ))
        .unwrap_or_else(|error| panic!("{name}: {error}"));
        let log = fixture.stored(&to);
        assert_eq!(log[0].format, LOG_FORMAT);
        assert_eq!(
            log[1..].iter().any(|row| row.format == 1),
            turn > 1,
            "{name}"
        );
        let dropped: Vec<&str> = forked
            .dropped
            .iter()
            .map(|call| call.name.as_str())
            .collect();
        // The calls dropped are those the fork's own run then makes.
        assert_eq!(dropped, tools, "{name} before {turn}");
        fixture.world.id = to;
        let ran = fixture.world.run(&Schedule::new(fixture.mode));
        assert_eq!(ran.result.unwrap().output(), answer, "{name} before {turn}");
        let seen: Vec<&str> = fixture
            .world
            .probe
            .seen()
            .iter()
            .map(|seen| seen.tool)
            .collect();
        assert_eq!(seen, tools, "{name} before {turn}");
        assert_eq!(
            block_on(
                fixture
                    .world
                    .storage
                    .load(&RunId::new("kill").unwrap(), Seq::ZERO)
            )
            .unwrap(),
            fixture.rows,
            "{name}: the source changed"
        );
    }
}
