//! Writes the format 2 fixture logs in this directory (design note, section 31.2).
//!
//! This file is not compiled in this tree: cargo builds only `tests/*.rs` and
//! `tests/*/main.rs`. It is run in a checkout of `038cfb2`, the last commit of main
//! that writes log format 2, so that the logs are written by that driver:
//!
//! ```text
//! git worktree add --detach ../rig-durable-format-2 038cfb2
//! cp tests/fixtures/format-2/generate.rs ../rig-durable-format-2/tests/generate_fixtures.rs
//! cd ../rig-durable-format-2
//! FIXTURES_OUT=<this directory> cargo test --test generate_fixtures -- --ignored
//! ```
//!
//! Each log is a run of the kill world, from that commit's own `tests/common/world.rs`.
//! Its file holds the stored rows, and, for an open log, what that build did when it
//! went on with the run in the same world: the answer, and the tools it ran.

mod common;

use common::world::*;
use rig_durable::{AppendFault, Event};
use serde_json::{Value, json};

/// The commit that writes the logs.
const COMMIT: &str = "038cfb2";

#[test]
#[ignore = "writes the fixture logs; run it in a checkout of 038cfb2"]
fn generate() {
    let out = std::env::var("FIXTURES_OUT").expect("FIXTURES_OUT names the directory");
    for name in ["finished-unary", "open-unary", "fork-open"] {
        let world = match name {
            "finished-unary" => {
                let world = World::new(Shape::Section8, false, 5);
                world.run(&Schedule::new(Mode::Unary)).result.unwrap();
                world
            }
            "open-unary" => {
                // `append_to_note`'s outcome: its intent open.
                let world = World::new(Shape::Section8, false, 5);
                let take = world.process().take(
                    Mode::Unary,
                    Entry::Auto,
                    Cut::Fault(7, AppendFault::BeforeCommit),
                );
                assert!(!matches!(take.ended, Some(Ok(_))));
                world
            }
            // A fork of the finished run before turn 2, as `fork` left it: a
            // `RunStarted` with `fork`, the copied rows, `RunSuspended`.
            _ => World::forked(Shape::Section8, false, 5, Mode::Unary, 2).0,
        };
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
        // An open log: what this build does when it goes on with it.
        let continued = if finished {
            Value::Null
        } else {
            let before = world.probe.seen().len();
            let ran = world.run(&Schedule::new(Mode::Unary));
            let response = ran.result.expect("the run ends with an answer");
            let tools: Vec<&str> = world.probe.seen()[before..]
                .iter()
                .map(|seen| seen.tool)
                .collect();
            json!({ "answer": response.output(), "tools": tools })
        };
        let kinds: Vec<&str> = stored.iter().map(|row| row.kind.as_str()).collect();
        eprintln!("{name}: {kinds:?}");
        let file = json!({
            "commit": COMMIT,
            "rig_durable": env!("CARGO_PKG_VERSION"),
            "run": world.id.as_str(),
            "shape": "Section8",
            "flaky": false,
            "mode": "unary",
            "continued": continued,
            "rows": rows,
        });
        let path = format!("{out}/{name}.json");
        std::fs::write(&path, serde_json::to_string_pretty(&file).unwrap() + "\n").unwrap();
        // Every row decodes in the build that wrote it.
        for row in &stored {
            let _: Event = row.decode().unwrap();
        }
    }
}
