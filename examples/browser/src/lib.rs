//! The browser example: a run that is started, interrupted and resumed, on a SQLite file
//! in the browser's Origin Private File System. The model is a script, so nothing here
//! needs a network or a key.
//!
//! The page loads `web/worker.js`, a dedicated worker, which calls [`run_example`]. OPFS
//! sync access handles exist only in a dedicated worker, which is why the page itself
//! does not.

#[path = "../../common/mod.rs"]
mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use common::{ANSWER, PROMPT, Transcript, agent, first_model, second_model};
use rig_core::tool::ToolContext;
use rig_durable::{
    AppendFault, DurableAgent, DurableOptions, OpfsStorage, RunError, RunId, RunInput,
};
use wasm_bindgen::prelude::*;

#[wasm_bindgen(start)]
fn start() {
    console_error_panic_hook::set_once();
}

fn options() -> DurableOptions {
    DurableOptions {
        // A stable owner id lets the next page load take back its own lease at once. Set
        // it only when no other worker uses the file under the same id.
        owner: Some("example-worker".into()),
        reclaim_own_leases: true,
        ..DurableOptions::default()
    }
}

fn fail(message: impl std::fmt::Display) -> JsValue {
    JsValue::from_str(&message.to_string())
}

/// Starts run `run`, stops it after its first tool call has done its work and before the
/// result is logged, then reopens the log and resumes the run. Returns the lines the
/// example says, one per line.
#[wasm_bindgen]
pub async fn run_example(db: String, run: String) -> Result<String, JsValue> {
    let say = Transcript::default();
    let run = RunId::new(run).map_err(fail)?;
    let appended = Arc::new(AtomicUsize::new(0));

    say.say("start");
    {
        let storage = OpfsStorage::open(&db).await.map_err(fail)?;
        // On wasm32 one thread: a storage is not `Send`, and nothing needs it to be.
        #[allow(clippy::arc_with_non_send_sync)]
        let crash = {
            let storage = storage.clone();
            Arc::new(move || storage.fail_next_append(AppendFault::BeforeCommit)) as common::Crash
        };
        let durable = DurableAgent::new(
            agent(first_model(), &appended, Some(crash), &say),
            storage,
            options(),
        )
        .map_err(fail)?;
        let stopped = durable
            .start(run.clone(), RunInput::new(PROMPT), ToolContext::new())
            .await;
        match stopped {
            Err(error @ RunError::Storage(_)) => say.say(format!("interrupted: {error}")),
            other => return Err(fail(format!("expected an interrupted run: {other:?}"))),
        }
    }

    say.say("resume");
    // Everything of the first process is dropped, so this opens the file again.
    let storage = OpfsStorage::open(&db).await.map_err(fail)?;
    let durable = DurableAgent::new(
        agent(second_model(), &appended, None, &say),
        storage,
        options(),
    )
    .map_err(fail)?;
    let open = durable.open_runs().await.map_err(fail)?;
    say.say(format!("  open runs: {open:?}"));
    if !open.contains(&run) {
        return Err(fail("the interrupted run is not open"));
    }
    let response = durable
        .resume(&run, ToolContext::new())
        .await
        .map_err(fail)?;
    say.say(format!("answer: {}", response.output()));

    let appended = appended.load(Ordering::SeqCst);
    say.say(format!("append_to_note ran {appended} time(s)"));
    if appended != 1 || response.output() != ANSWER {
        return Err(fail("the run did not end as expected"));
    }
    Ok(say.lines().join("\n"))
}
