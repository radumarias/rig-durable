//! The scripted agent shared by the native example (`resume.rs`) and the browser
//! example (`browser/`): two tools and a model that is a script. Nothing here needs a
//! network or a key.

#![allow(dead_code)]

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use futures::channel::oneshot;

use rig_agent::test_utils::{MockCompletionModel, MockTurn};
use rig_agent::{Agent, AgentBuilder};
use rig_core::completion::{AssistantContent, ToolAnnotations};
use rig_core::message::{ToolCall, ToolFunction, ToolName};
use rig_core::tool::{Tool, ToolContext, ToolExecutionError};
use rig_durable::IdempotencyKey;
use serde::Deserialize;
use serde_json::{Value, json};

/// The prompt of the run.
pub const PROMPT: &str = "Find my notes on Lisbon and add a link to them in Trip plan";

/// What the scripted model finally says.
pub const ANSWER: &str = "I added a link to your two Lisbon notes in Trip plan.";

/// What the example says, line by line. On native targets each line is also printed.
#[derive(Clone, Default)]
pub struct Transcript(Arc<Mutex<Vec<String>>>);

impl Transcript {
    /// Adds a line.
    pub fn say(&self, line: impl Into<String>) {
        let line = line.into();
        #[cfg(not(target_arch = "wasm32"))]
        println!("{line}");
        self.0.lock().unwrap().push(line);
    }

    /// Every line so far.
    pub fn lines(&self) -> Vec<String> {
        self.0.lock().unwrap().clone()
    }
}

/// How the first process "crashes": once `append_to_note` has done its work, the tool
/// tells the host and never returns, and the host drops the run's future. A dropped run
/// is a crash at that point: the call's result is never written to the log.
#[derive(Clone)]
pub struct Crash(Arc<Mutex<Option<oneshot::Sender<()>>>>);

impl Crash {
    /// A crash, and the future the host waits on for it.
    pub fn new() -> (Self, oneshot::Receiver<()>) {
        let (sender, receiver) = oneshot::channel();
        (Self(Arc::new(Mutex::new(Some(sender)))), receiver)
    }

    async fn now(&self) {
        if let Some(sender) = self.0.lock().unwrap().take() {
            let _ = sender.send(());
        }
        std::future::pending::<()>().await;
    }
}

/// An error and its sources, as one line: a `RunError` keeps the cause of a storage
/// failure as its `source()`.
pub fn chain(error: &dyn std::error::Error) -> String {
    let mut line = error.to_string();
    let mut source = error.source();
    while let Some(cause) = source {
        line.push_str(": ");
        line.push_str(&cause.to_string());
        source = cause.source();
    }
    line
}

/// Reads the notes. Marked read-only, so a resume may run it again.
pub struct SearchNotes(pub Transcript);

#[derive(Deserialize)]
pub struct SearchArgs {
    query: String,
}

impl Tool for SearchNotes {
    const NAME: &'static str = "search_notes";
    type Args = SearchArgs;
    type Output = Vec<String>;
    type Error = ToolExecutionError;

    fn description(&self) -> String {
        "Search the notes".into()
    }

    fn parameters(&self) -> Value {
        json!({"type": "object", "properties": {"query": {"type": "string"}}, "required": ["query"]})
    }

    fn annotations(&self) -> ToolAnnotations {
        ToolAnnotations::default().with_read_only(true)
    }

    async fn call(
        &self,
        _context: &mut ToolContext,
        args: SearchArgs,
    ) -> Result<Vec<String>, ToolExecutionError> {
        self.0
            .say(format!("  tool: search_notes({:?})", args.query));
        Ok(vec!["Lisbon trip".into(), "Lisbon food".into()])
    }
}

/// Changes a note. It has a side effect and no annotations, so it never runs twice.
pub struct AppendToNote {
    /// How many times the tool has done its work.
    pub runs: Arc<AtomicUsize>,
    /// Set in the first process only.
    pub crash: Option<Crash>,
    /// Where the tool reports.
    pub say: Transcript,
}

#[derive(Deserialize)]
pub struct AppendArgs {
    note: String,
    text: String,
}

impl Tool for AppendToNote {
    const NAME: &'static str = "append_to_note";
    type Args = AppendArgs;
    type Output = String;
    type Error = ToolExecutionError;

    fn description(&self) -> String {
        "Append text to a note".into()
    }

    fn parameters(&self) -> Value {
        json!({
            "type": "object",
            "properties": {"note": {"type": "string"}, "text": {"type": "string"}},
            "required": ["note", "text"]
        })
    }

    async fn call(
        &self,
        context: &mut ToolContext,
        args: AppendArgs,
    ) -> Result<String, ToolExecutionError> {
        // The key is the same on every attempt of this call: pass it to an external
        // service that deduplicates.
        let key = context.get::<IdempotencyKey>().ok().flatten();
        self.runs.fetch_add(1, Ordering::SeqCst);
        self.say.say(format!(
            "  tool: append_to_note({:?}, {:?}), key {}",
            args.note,
            args.text,
            key.map_or_else(|| "none".into(), |key| key.to_string())
        ));
        // The effect is done. The process dies before this call's result is stored.
        if let Some(crash) = &self.crash {
            crash.now().await;
        }
        Ok("ok".into())
    }
}

pub fn call(id: &str, name: &str, args: Value) -> AssistantContent {
    AssistantContent::ToolCall(ToolCall::from_wire(
        id,
        ToolFunction::new(ToolName::new(name).unwrap(), args),
    ))
}

/// An agent over `model`. Its tools are the same in every process.
pub fn agent(
    model: MockCompletionModel,
    appended: &Arc<AtomicUsize>,
    crash: Option<Crash>,
    say: &Transcript,
) -> Agent {
    AgentBuilder::new(model)
        .preamble("You keep the user's notes.")
        .tool(SearchNotes(say.clone()))
        .tool(AppendToNote {
            runs: appended.clone(),
            crash,
            say: say.clone(),
        })
        .default_max_turns(3)
        .build()
}

/// The scripted model of the first process: the first reply asks for both tools, the
/// second answers.
pub fn first_model() -> MockCompletionModel {
    MockCompletionModel::from_turns([
        MockTurn::from_contents([
            call("call-1", "search_notes", json!({"query": "Lisbon"})),
            call(
                "call-2",
                "append_to_note",
                json!({"note": "Trip plan", "text": "See [[Lisbon trip]] and [[Lisbon food]]."}),
            ),
        ]),
        MockTurn::text(ANSWER),
    ])
}

/// The scripted model of the restarted process. A resumed run feeds the replies already
/// in the log back without calling the model, so this one has only what is left.
pub fn second_model() -> MockCompletionModel {
    MockCompletionModel::from_turns([MockTurn::text(ANSWER)])
}
