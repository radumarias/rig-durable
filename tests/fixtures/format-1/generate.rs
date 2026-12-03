//! Writes the format 1 fixture logs in this directory (design note, section 30.7).
//!
//! This file is not compiled in this tree: cargo builds only `tests/*.rs` and
//! `tests/*/main.rs`. It is run in a checkout of the 0.1.0 release commit `993d13c`
//! (tag `v0.1.0` once the owner makes it), so that the logs are written by 0.1.0's
//! driver:
//!
//! ```text
//! git worktree add --detach ../rig-durable-0.1.0 993d13c
//! cp tests/fixtures/format-1/generate.rs ../rig-durable-0.1.0/tests/generate_fixtures.rs
//! cd ../rig-durable-0.1.0
//! FIXTURES_OUT=<this directory> cargo test --test generate_fixtures -- --ignored
//! ```
//!
//! Each log is a run of the kill world (`tests/common/world.rs`, which is the same in
//! 0.1.0 and here), cut by the takes listed for it. Its file holds the stored rows, and,
//! for an open log, what 0.1.0 did when it went on with the run in the same world: the
//! answer, and the tools it ran.

mod common;

use common::world::*;
use rig_durable::{AppendFault, Event};
use serde_json::{Value, json};

/// The commit that writes the logs.
const COMMIT: &str = "993d13c";

struct Fixture {
    name: &'static str,
    shape: Shape,
    flaky: bool,
    mode: Mode,
    /// The takes, each cut; the run is left as the last one left it.
    cuts: Vec<Cut>,
    /// Whether the run is driven to its end after the cuts.
    finish: bool,
}

fn fixtures() -> Vec<Fixture> {
    use AppendFault::BeforeCommit;
    // Every row kind of format 1: a `Safe` call cut and run again, an `Unsafe` call
    // cut and answered "interrupted", a model call cut, failed model attempts (the
    // flaky model), a suspend, and the resumes after them.
    let eventful = vec![
        Cut::Fault(7, BeforeCommit), // `search_notes`'s outcome: open, `Safe`
        Cut::Fault(9, BeforeCommit), // `append_to_note`'s outcome: open, `Unsafe`
        Cut::Fault(4, BeforeCommit), // turn 3's first outcome: the model call open
        Cut::Suspend(14),
    ];
    let mut eventful_open = eventful.clone();
    eventful_open.push(Cut::Fault(3, BeforeCommit)); // a model call open
    vec![
        Fixture {
            name: "finished-unary",
            shape: Shape::Section8,
            flaky: false,
            mode: Mode::Unary,
            cuts: vec![],
            finish: true,
        },
        Fixture {
            name: "finished-streamed",
            shape: Shape::Section8,
            flaky: false,
            mode: Mode::Streamed,
            cuts: vec![],
            finish: true,
        },
        Fixture {
            name: "open-unary",
            shape: Shape::Section8,
            flaky: false,
            mode: Mode::Unary,
            // `append_to_note`'s outcome: its intent open.
            cuts: vec![Cut::Fault(7, BeforeCommit)],
            finish: false,
        },
        Fixture {
            name: "open-streamed",
            shape: Shape::Section8,
            flaky: false,
            mode: Mode::Streamed,
            // Turn 2's outcome: its model call open.
            cuts: vec![Cut::Fault(9, BeforeCommit)],
            finish: false,
        },
        Fixture {
            name: "eventful-finished",
            shape: Shape::ThreeTurns,
            flaky: true,
            mode: Mode::Unary,
            cuts: eventful,
            finish: true,
        },
        Fixture {
            name: "eventful-open",
            shape: Shape::ThreeTurns,
            flaky: true,
            mode: Mode::Unary,
            cuts: eventful_open,
            finish: false,
        },
    ]
}

fn mode(mode: Mode) -> &'static str {
    match mode {
        Mode::Unary => "unary",
        Mode::Streamed => "streamed",
    }
}

#[test]
#[ignore = "writes the fixture logs; run it in a checkout of 993d13c"]
fn generate() {
    let out = std::env::var("FIXTURES_OUT").expect("FIXTURES_OUT names the directory");
    for fixture in fixtures() {
        let world = World::new(fixture.shape, fixture.flaky, 5);
        for cut in &fixture.cuts {
            let take = world.process().take(fixture.mode, Entry::Auto, *cut);
            assert!(
                !matches!(take.ended, Some(Ok(_))),
                "{}: a cut take ended the run",
                fixture.name
            );
        }
        if fixture.finish {
            world.run(&Schedule::new(fixture.mode));
        }
        let stored = world.stored();
        let rows: Vec<Value> = stored
            .iter()
            .map(|row| {
                json!({
                    "seq": row.seq.get(),
                    "format": row.format,
                    "kind": row.kind,
                    "at_ms": row.at_ms,
                    "body": row.body,
                })
            })
            .collect();
        let finished = stored.last().is_some_and(|row| row.kind == "run_finished");
        assert_eq!(finished, fixture.finish, "{}", fixture.name);
        // An open log: what 0.1.0 does when it goes on with it.
        let continued = if finished {
            Value::Null
        } else {
            let before = world.probe.seen().len();
            let ran = world.run(&Schedule::new(fixture.mode));
            let response = ran.result.expect("the run ends with an answer");
            let tools: Vec<&str> = world.probe.seen()[before..]
                .iter()
                .map(|seen| seen.tool)
                .collect();
            json!({ "answer": response.output(), "tools": tools })
        };
        let kinds: Vec<&str> = stored.iter().map(|row| row.kind.as_str()).collect();
        eprintln!("{}: {kinds:?}", fixture.name);
        let file = json!({
            "commit": COMMIT,
            "rig_durable": env!("CARGO_PKG_VERSION"),
            "run": world.id.as_str(),
            "shape": format!("{:?}", fixture.shape),
            "flaky": fixture.flaky,
            "mode": mode(fixture.mode),
            "continued": continued,
            "rows": rows,
        });
        let path = format!("{out}/{}.json", fixture.name);
        std::fs::write(&path, serde_json::to_string_pretty(&file).unwrap() + "\n").unwrap();
        // Every row decodes in the build that wrote it.
        for row in &stored {
            let _: Event = row.decode().unwrap();
        }
    }
}
