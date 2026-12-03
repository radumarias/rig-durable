//! A run that is started, interrupted and resumed, on a SQLite file.
//!
//! ```text
//! cargo run --example resume --features sqlite
//! ```
//!
//! The model is a script, so nothing here needs a network or a key. The agent has two
//! tools: `search_notes`, which only reads, and `append_to_note`, which has a side effect
//! and must not run twice. In the first process the process "crashes" right after
//! `append_to_note` has done its work and before its result is written to the log: the
//! hardest moment, when the log cannot say whether the effect happened. Then the log is
//! opened again, as a restarted process would, and the run is resumed from it. The tool
//! is not run again: the model is told that the call was interrupted and may or may not
//! have taken effect.

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use common::{ANSWER, PROMPT, Transcript, agent, first_model, second_model};
use futures::executor::block_on;
use rig_core::tool::ToolContext;
use rig_durable::{
    AppendFault, DurableAgent, DurableOptions, RunError, RunId, RunInput, SqliteStorage,
};

fn options() -> DurableOptions {
    DurableOptions {
        // A stable owner id lets the restarted process take back its own lease at once.
        // Set it only when no other process uses the file under the same id.
        owner: Some("example-worker".into()),
        reclaim_own_leases: true,
        ..DurableOptions::default()
    }
}

fn main() {
    let say = Transcript::default();
    let dir = tempfile::tempdir().expect("a temporary directory");
    let path = dir.path().join("runs.db");
    let run = RunId::new("chat-1").unwrap();
    let appended = Arc::new(AtomicUsize::new(0));

    // First process: start the run. It stops when `append_to_note` has run and the log
    // refuses the write of its result.
    say.say("start");
    {
        let storage = SqliteStorage::open(&path).expect("open the log");
        let crash = {
            let storage = storage.clone();
            Arc::new(move || storage.fail_next_append(AppendFault::BeforeCommit))
        };
        let durable = DurableAgent::new(
            agent(first_model(), &appended, Some(crash), &say),
            storage,
            options(),
        )
        .expect("a durable agent");
        let stopped =
            block_on(durable.start(run.clone(), RunInput::new(PROMPT), ToolContext::new()));
        assert!(matches!(stopped, Err(RunError::Storage(_))), "{stopped:?}");
        say.say(format!("interrupted: {}", stopped.unwrap_err()));
    }

    // Second process: open the same file and continue.
    say.say("resume");
    let storage = SqliteStorage::open(&path).expect("reopen the log");
    let durable = DurableAgent::new(
        agent(second_model(), &appended, None, &say),
        storage,
        options(),
    )
    .expect("a durable agent");
    let open = block_on(durable.open_runs()).expect("list the open runs");
    say.say(format!("  open runs: {open:?}"));
    assert_eq!(open, std::slice::from_ref(&run));
    let response = block_on(durable.resume(&run, ToolContext::new())).expect("resume the run");
    say.say(format!("answer: {}", response.output()));

    let appended = appended.load(Ordering::SeqCst);
    say.say(format!("append_to_note ran {appended} time(s)"));
    assert_eq!(appended, 1, "a tool with a side effect must not run twice");
    assert_eq!(response.output(), ANSWER);
}
