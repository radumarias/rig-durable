//! Helpers shared by the integration tests: a test clock, the tools and model of the
//! design note's section 8, and a probe of what the tools saw.

#![allow(dead_code)]

pub mod world;

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

use rig_agent::test_utils::{MockCompletionModel, MockStreamEvent, MockTurn};
use rig_agent::{Agent, AgentBuilder};
use rig_core::completion::{AssistantContent, ToolAnnotations};
use rig_core::message::{ToolCall, ToolFunction, ToolName};
use rig_core::tool::{Tool, ToolContext, ToolExecutionError};
use rig_core::wasm_compat::WasmBoxedFuture;
use rig_durable::{Clock, Event, IdempotencyKey, MemoryStorage, Seq, Storage};
use serde::Deserialize;
use serde_json::{Value, json};

/// The prompt of section 8.
pub const PROMPT: &str = "Find my notes on Lisbon and add a link to them in Trip plan";
/// The final answer of section 8.
pub const ANSWER: &str = "I added a link to your two Lisbon notes in Trip plan.";

/// A clock that moves only when slept on: `sleep` advances it at once.
#[derive(Debug, Default)]
pub struct TestClock {
    now: AtomicU64,
    slept: Mutex<Vec<u64>>,
}

impl TestClock {
    /// A clock at `now` milliseconds.
    pub fn at(now: u64) -> Arc<Self> {
        Arc::new(Self {
            now: AtomicU64::new(now),
            slept: Mutex::new(Vec::new()),
        })
    }

    /// Every sleep so far, in milliseconds.
    pub fn slept(&self) -> Vec<u64> {
        self.slept.lock().unwrap().clone()
    }

    /// The time now.
    pub fn now(&self) -> u64 {
        self.now.load(Ordering::SeqCst)
    }
}

impl Clock for TestClock {
    fn now_ms(&self) -> u64 {
        self.now.load(Ordering::SeqCst)
    }

    fn sleep(&self, ms: u64) -> WasmBoxedFuture<'static, ()> {
        self.now.fetch_add(ms, Ordering::SeqCst);
        self.slept.lock().unwrap().push(ms);
        Box::pin(async {})
    }
}

/// One tool call, as the tool saw it.
#[derive(Clone, Debug)]
pub struct Seen {
    /// The tool's name.
    pub tool: &'static str,
    /// The arguments it was called with.
    pub args: Value,
    /// The idempotency key in its context.
    pub key: Option<IdempotencyKey>,
    /// With a storage to look in: the run's last stored event when the tool ran.
    pub last_event: Option<(Seq, Event)>,
}

/// A future that is pending once, waking itself, then ready: an await point where a
/// test can drop a run.
#[derive(Default)]
pub struct YieldNow(bool);

impl Future for YieldNow {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        if self.0 {
            return Poll::Ready(());
        }
        self.0 = true;
        cx.waker().wake_by_ref();
        Poll::Pending
    }
}

/// What the tools saw. Clones share it.
#[derive(Clone, Default)]
pub struct Probe {
    seen: Arc<Mutex<Vec<Seen>>>,
    storage: Option<MemoryStorage>,
    /// Whether a tool yields once after it recorded its call, its effect.
    yields: bool,
}

impl Probe {
    /// A probe whose tools also read the run's last stored event when called.
    pub fn looking_in(storage: &MemoryStorage) -> Self {
        Self {
            seen: Arc::default(),
            storage: Some(storage.clone()),
            yields: false,
        }
    }

    /// A probe whose tools yield once after their effect, so that a test can drop a
    /// run while a tool runs.
    pub fn yielding() -> Self {
        Self {
            yields: true,
            ..Self::default()
        }
    }

    /// Every call so far.
    pub fn seen(&self) -> Vec<Seen> {
        self.seen.lock().unwrap().clone()
    }

    /// The idempotency keys of every call so far, as text.
    pub fn keys(&self) -> Vec<String> {
        self.seen()
            .iter()
            .map(|seen| {
                seen.key
                    .as_ref()
                    .map(ToString::to_string)
                    .unwrap_or_default()
            })
            .collect()
    }

    async fn record(&self, tool: &'static str, args: Value, context: &ToolContext) {
        let key = context.get::<IdempotencyKey>().unwrap();
        let mut last_event = None;
        if let (Some(storage), Some(key)) = (&self.storage, &key) {
            let stored = storage.load(&key.run, Seq::ZERO).await.unwrap();
            last_event = stored
                .last()
                .map(|event| (event.seq, event.decode().unwrap()));
        }
        self.seen.lock().unwrap().push(Seen {
            tool,
            args,
            key,
            last_event,
        });
        if self.yields {
            YieldNow::default().await;
        }
    }
}

/// `search_notes(query)`, read-only.
#[derive(Clone)]
pub struct SearchNotes(pub Probe);

/// The arguments of [`SearchNotes`].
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
        context: &mut ToolContext,
        args: SearchArgs,
    ) -> Result<Vec<String>, ToolExecutionError> {
        self.0
            .record(Self::NAME, json!({"query": args.query}), context)
            .await;
        Ok(vec!["Lisbon trip".into(), "Lisbon food".into()])
    }
}

/// `append_to_note(note, text)`, with no annotations.
#[derive(Clone)]
pub struct AppendToNote(pub Probe);

/// The arguments of [`AppendToNote`].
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
        self.0
            .record(
                Self::NAME,
                json!({"note": args.note, "text": args.text}),
                context,
            )
            .await;
        Ok("ok".into())
    }
}

/// A tool that always fails with a tool error, which the model sees.
#[derive(Clone)]
pub struct Broken;

impl Tool for Broken {
    const NAME: &'static str = "broken";
    type Args = Value;
    type Output = String;
    type Error = ToolExecutionError;

    fn description(&self) -> String {
        "Always fails".into()
    }

    fn parameters(&self) -> Value {
        json!({"type": "object"})
    }

    async fn call(
        &self,
        _context: &mut ToolContext,
        _args: Value,
    ) -> Result<String, ToolExecutionError> {
        Err(ToolExecutionError::provider("the disk is full"))
    }
}

/// The arguments section 8's model gives `search_notes`.
pub fn search_args() -> Value {
    json!({"query": "Lisbon"})
}

/// The arguments section 8's model gives `append_to_note`.
pub fn append_args() -> Value {
    json!({"note": "Trip plan", "text": "See [[Lisbon trip]] and [[Lisbon food]]."})
}

/// A tool call content block.
pub fn call(id: &str, name: &str, args: Value) -> AssistantContent {
    AssistantContent::ToolCall(ToolCall::from_wire(
        id,
        ToolFunction::new(ToolName::new(name).unwrap(), args),
    ))
}

/// Section 8's model, unary: both calls in its first reply, text in its second.
pub fn section8_model() -> MockCompletionModel {
    MockCompletionModel::from_turns([
        MockTurn::from_contents([
            call("call-1", "search_notes", search_args()),
            call("call-2", "append_to_note", append_args()),
        ]),
        MockTurn::text(ANSWER),
    ])
}

/// Section 8's model, streamed.
pub fn section8_stream_model() -> MockCompletionModel {
    MockCompletionModel::from_stream_turns([
        vec![
            MockStreamEvent::text("Looking. "),
            MockStreamEvent::tool_call("call-1", "search_notes", search_args()),
            MockStreamEvent::tool_call("call-2", "append_to_note", append_args()),
            MockStreamEvent::final_response_with_default_usage(),
        ],
        vec![
            MockStreamEvent::text("I added a link "),
            MockStreamEvent::text("to your two Lisbon notes in Trip plan."),
            MockStreamEvent::final_response_with_default_usage(),
        ],
    ])
}

/// Section 8's agent over `model`, its tools reporting to `probe`.
pub fn section8_agent(model: MockCompletionModel, probe: &Probe) -> Agent {
    AgentBuilder::new(model)
        .preamble("You keep the user's notes.")
        .tool(SearchNotes(probe.clone()))
        .tool(AppendToNote(probe.clone()))
        .default_max_turns(3)
        .build()
}

/// The events of `run` in `storage`, decoded.
pub async fn events(storage: &MemoryStorage, run: &rig_durable::RunId) -> Vec<Event> {
    storage
        .load(run, Seq::ZERO)
        .await
        .unwrap()
        .iter()
        .map(|event| event.decode().unwrap())
        .collect()
}

/// The kinds of `events`.
pub fn kinds(events: &[Event]) -> Vec<&'static str> {
    events.iter().map(Event::kind).collect()
}
